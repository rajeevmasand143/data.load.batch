import asyncio
import logging
import ssl
from typing import Optional, List, Dict, Any
from pydantic import BaseModel, Field, ConfigDict
import aioboto3
from botocore.exceptions import ClientError, BotoCoreError, ConnectionError
from botocore.config import Config
from aiohttp import ClientSSLError, ServerTimeoutError
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
    before_sleep_log
)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class S3Settings(BaseModel):
    """
    Configuration settings for S3 connection.
    Compatible with both AWS S3 and S3-compatible services.
    """
    
    # Basic connection
    s3_endpoint: Optional[str] = Field(
        default=None, 
        description="S3 endpoint URL (None for default AWS S3)"
    )
    
    # AWS region and credentials
    s3_region: str = Field(
        default="us-east-1", 
        description="AWS region, e.g., us-east-1"
    )
    profile_name: Optional[str] = Field(
        default="Comm-Prop-Sandbox", 
        description="AWS CLI profile name"
    )
    
    # Explicit credentials (optional, uses profile/environment if not provided)
    aws_access_key_id: Optional[str] = Field(
        default=None, 
        description="AWS access key ID"
    )
    aws_secret_access_key: Optional[str] = Field(
        default=None, 
        description="AWS secret access key"
    )
    aws_session_token: Optional[str] = Field(
        default=None, 
        description="AWS session token for temporary credentials"
    )
    
    # Connection behavior
    verify_certs: bool = Field(default=True, description="Verify SSL certificates")
    timeout: int = Field(default=30, description="Connection timeout in seconds")
    max_retries: int = Field(default=3, description="Maximum retry attempts")
    retry_on_timeout: bool = Field(default=True, description="Retry on timeout")
    
    # S3-specific settings
    use_ssl: bool = Field(default=True, description="Use SSL/TLS for connections")
    addressing_style: str = Field(
        default="auto", 
        description="S3 addressing style: auto, path, or virtual"
    )
    signature_version: str = Field(
        default="s3v4", 
        description="S3 signature version"
    )
    
    # Performance settings
    max_pool_connections: int = Field(
        default=50, 
        description="Maximum connection pool size"
    )
    connect_timeout: int = Field(
        default=60, 
        description="Connection timeout in seconds"
    )
    read_timeout: int = Field(
        default=60, 
        description="Read timeout in seconds"
    )
    
    # SSL Certificate path (for corporate proxies)
    ca_bundle: Optional[str] = Field(
        default=None,
        description="Path to CA bundle file for SSL verification"
    )
    
    model_config = ConfigDict(extra="allow")


class AWSConnectionManager:
    """
    Manages AWS session and credential handling separately from S3 operations.
    """
    
    def __init__(self, settings: S3Settings):
        """
        Initialize AWS connection manager.
        
        Args:
            settings: S3Settings configuration object
        """
        self.settings = settings
        self.session = None
        self._is_initialized = False
        logger.info("AWS Connection Manager initialized")
    
    async def establish_aws_connection(self) -> aioboto3.Session:
        """
        Establish AWS session with proper credential handling.
        
        Returns:
            Configured aioboto3.Session
            
        Raises:
            ConnectionError: If AWS connection cannot be established
        """
        try:
            logger.info("Establishing AWS session...")
            
            # Prepare session kwargs
            session_kwargs = {
                'region_name': self.settings.s3_region
            }
            
            # Use profile if provided
            if self.settings.profile_name:
                session_kwargs['profile_name'] = self.settings.profile_name
                logger.info(f"Using AWS profile: {self.settings.profile_name}")
            
            # Use explicit credentials if provided (overrides profile)
            if self.settings.aws_access_key_id and self.settings.aws_secret_access_key:
                session_kwargs['aws_access_key_id'] = self.settings.aws_access_key_id
                session_kwargs['aws_secret_access_key'] = self.settings.aws_secret_access_key
                if self.settings.aws_session_token:
                    session_kwargs['aws_session_token'] = self.settings.aws_session_token
                logger.info("Using explicit AWS credentials")
            
            # Create session
            self.session = aioboto3.Session(**session_kwargs)
            self._is_initialized = True
            
            logger.info("AWS session established successfully")
            return self.session
            
        except Exception as e:
            logger.error(f"Failed to establish AWS session: {e}")
            self._is_initialized = False
            raise ConnectionError(f"AWS session creation failed: {str(e)}") from e
    
    async def validate_credentials(self) -> bool:
        """
        Validate AWS credentials by making a simple API call.
        
        Returns:
            True if credentials are valid
            
        Raises:
            ConnectionError: If credentials are invalid
        """
        if not self._is_initialized or self.session is None:
            raise ConnectionError("AWS session not initialized. Call establish_aws_connection() first.")
        
        try:
            logger.info("Validating AWS credentials...")
            
            # Create a temporary STS client to validate credentials
            async with self.session.client('sts', region_name=self.settings.s3_region) as sts:
                response = await sts.get_caller_identity()
                account_id = response.get('Account', 'Unknown')
                user_arn = response.get('Arn', 'Unknown')
                logger.info(f"Credentials valid - Account: {account_id}, User: {user_arn}")
                return True
                
        except ClientError as e:
            error_code = e.response['Error']['Code']
            logger.error(f"Credential validation failed - {error_code}: {e}")
            raise ConnectionError(f"Invalid AWS credentials: {error_code}") from e
        except Exception as e:
            logger.error(f"Unexpected error validating credentials: {e}")
            raise ConnectionError(f"Credential validation failed: {str(e)}") from e
    
    def get_session(self) -> aioboto3.Session:
        """
        Get the established AWS session.
        
        Returns:
            aioboto3.Session instance
            
        Raises:
            ConnectionError: If session not initialized
        """
        if not self._is_initialized or self.session is None:
            raise ConnectionError("AWS session not initialized. Call establish_aws_connection() first.")
        return self.session
    
    async def close(self) -> None:
        """Close AWS connection and cleanup."""
        try:
            logger.info("Closing AWS connection...")
            self._is_initialized = False
            self.session = None
            logger.info("AWS connection closed successfully")
        except Exception as e:
            logger.error(f"Error closing AWS connection: {e}")


class S3Adapter:
    """
    Async S3 adapter using aioboto3 with connection management, 
    retry logic, and error handling.
    """
    
    def __init__(self, settings: S3Settings):
        """
        Initialize S3 adapter with settings.
        
        Args:
            settings: S3Settings configuration object
        """
        self.settings = settings
        self.aws_connection = AWSConnectionManager(settings)
        self._is_connected = False
        
        logger.info(f"S3Adapter initialized with settings: region={settings.s3_region}")
    
    def _get_boto_config(self) -> Config:
        """
        Create boto configuration object.
        
        Returns:
            Configured Config object
        """
        return Config(
            region_name=self.settings.s3_region,
            retries={
                'max_attempts': self.settings.max_retries,
                'mode': 'adaptive'
            },
            connect_timeout=self.settings.connect_timeout,
            read_timeout=self.settings.read_timeout,
            max_pool_connections=self.settings.max_pool_connections,
            signature_version=self.settings.signature_version,
            s3={
                'addressing_style': self.settings.addressing_style
            }
        )
    
    def _get_ssl_context(self):
        """
        Create SSL context with proper certificate handling.
        
        Returns:
            SSL context configuration for boto3
        """
        if self.settings.ca_bundle:
            # Use custom CA bundle
            return self.settings.ca_bundle
        elif not self.settings.verify_certs:
            # Disable SSL verification (not recommended for production)
            logger.warning("SSL certificate verification is DISABLED")
            return False
        else:
            # Use default SSL verification
            return True
    
    async def connect(self) -> None:
        """
        Establish connection to S3.
        Creates AWS session, validates credentials, and tests S3 access.
        """
        try:
            logger.info("Establishing S3 connection...")
            
            # Step 1: Establish AWS connection
            await self.aws_connection.establish_aws_connection()
            
            # Step 2: Validate AWS credentials
            await self.aws_connection.validate_credentials()
            
            # Step 3: Test S3 access by listing buckets
            boto_config = self._get_boto_config()
            ssl_context = self._get_ssl_context()
            
            async with self.aws_connection.get_session().client(
                's3',
                endpoint_url=self.settings.s3_endpoint,
                config=boto_config,
                verify=ssl_context,
                use_ssl=self.settings.use_ssl
            ) as s3:
                response = await s3.list_buckets()
                bucket_count = len(response.get('Buckets', []))
                logger.info(f"Successfully connected to S3. Found {bucket_count} buckets.")
            
            self._is_connected = True
            logger.info("S3 connection established successfully")
            
        except ConnectionError as e:
            logger.error(f"Connection error: {e}")
            self._is_connected = False
            raise
        except ClientError as e:
            error_code = e.response['Error']['Code']
            logger.error(f"Failed to connect to S3 - ClientError: {error_code} - {e}")
            self._is_connected = False
            raise ConnectionError(f"S3 connection failed: {error_code}") from e
        except Exception as e:
            logger.error(f"Failed to connect to S3: {e}")
            self._is_connected = False
            raise ConnectionError(f"S3 connection failed: {str(e)}") from e
    
    async def disconnect(self) -> None:
        """Close S3 connection and cleanup resources."""
        try:
            logger.info("Disconnecting from S3...")
            self._is_connected = False
            await self.aws_connection.close()
            logger.info("S3 connection closed successfully")
        except Exception as e:
            logger.error(f"Error during S3 disconnect: {e}")
    
    def _ensure_connected(self) -> None:
        """Ensure connection is established before operations."""
        if not self._is_connected:
            raise ConnectionError("S3 connection not established. Call connect() first.")
    
    async def _get_client(self):
        """Get S3 client with proper configuration."""
        self._ensure_connected()
        
        boto_config = self._get_boto_config()
        ssl_context = self._get_ssl_context()
        
        return self.aws_connection.get_session().client(
            's3',
            endpoint_url=self.settings.s3_endpoint,
            config=boto_config,
            verify=ssl_context,
            use_ssl=self.settings.use_ssl
        )
    
    @staticmethod
    def parse_s3_path(s3_path: str) -> tuple[str, str]:
        """
        Parse S3 path into bucket and key.
        
        Args:
            s3_path: S3 path (e.g., 's3://bucket-name/path/to/file.txt')
            
        Returns:
            Tuple of (bucket_name, object_key)
        """
        if not s3_path.startswith('s3://'):
            raise ValueError(f"Invalid S3 path format: {s3_path}. Must start with 's3://'")
        
        path_without_protocol = s3_path[5:]
        parts = path_without_protocol.split('/', 1)
        
        if len(parts) < 2:
            raise ValueError(f"Invalid S3 path format: {s3_path}. Must include bucket and key")
        
        bucket_name, object_key = parts
        return bucket_name, object_key
    
    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=10),
        retry=retry_if_exception_type((
            ClientError, 
            BotoCoreError, 
            asyncio.TimeoutError,
            ClientSSLError,
            ServerTimeoutError,
            ssl.SSLError
        )),
        before_sleep=before_sleep_log(logger, logging.WARNING)
    )
    async def read_object(self, s3_path: str, encoding: str = 'utf-8') -> str:
        """
        Read object from S3.
        
        Args:
            s3_path: S3 path (e.g., 's3://bucket-name/path/to/file.txt')
            encoding: Text encoding (default: 'utf-8')
            
        Returns:
            Content of the S3 object as string
        """
        try:
            bucket_name, object_key = self.parse_s3_path(s3_path)
            logger.info(f"Reading object: {s3_path}")
            
            async with await self._get_client() as s3:
                response = await s3.get_object(Bucket=bucket_name, Key=object_key)
                async with response['Body'] as stream:
                    content = await stream.read()
                    
            logger.info(f"Successfully read {len(content)} bytes from {s3_path}")
            return content.decode(encoding)
            
        except ClientError as e:
            error_code = e.response['Error']['Code']
            logger.error(f"ClientError reading {s3_path}: {error_code} - {e}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error reading {s3_path}: {e}")
            raise
    
    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=10),
        retry=retry_if_exception_type((
            ClientError, 
            BotoCoreError, 
            asyncio.TimeoutError,
            ClientSSLError,
            ServerTimeoutError,
            ssl.SSLError
        )),
        before_sleep=before_sleep_log(logger, logging.WARNING)
    )
    async def read_bytes(self, s3_path: str) -> bytes:
        """
        Read object from S3 as bytes.
        
        Args:
            s3_path: S3 path (e.g., 's3://bucket-name/path/to/file.bin')
            
        Returns:
            Content of the S3 object as bytes
        """
        try:
            bucket_name, object_key = self.parse_s3_path(s3_path)
            logger.info(f"Reading bytes from: {s3_path}")
            
            async with await self._get_client() as s3:
                response = await s3.get_object(Bucket=bucket_name, Key=object_key)
                async with response['Body'] as stream:
                    content = await stream.read()
                    
            logger.info(f"Successfully read {len(content)} bytes from {s3_path}")
            return content
            
        except ClientError as e:
            error_code = e.response['Error']['Code']
            logger.error(f"ClientError reading bytes from {s3_path}: {error_code} - {e}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error reading bytes from {s3_path}: {e}")
            raise
    
    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=10),
        retry=retry_if_exception_type((
            ClientError, 
            BotoCoreError, 
            asyncio.TimeoutError,
            ClientSSLError,
            ServerTimeoutError,
            ssl.SSLError
        )),
        before_sleep=before_sleep_log(logger, logging.WARNING)
    )
    async def write_object(self, s3_path: str, content: str, encoding: str = 'utf-8', 
                          metadata: Optional[Dict[str, str]] = None) -> None:
        """
        Write content to S3.
        
        Args:
            s3_path: S3 path (e.g., 's3://bucket-name/path/to/file.txt')
            content: Content to write
            encoding: Text encoding (default: 'utf-8')
            metadata: Optional metadata dict
        """
        try:
            bucket_name, object_key = self.parse_s3_path(s3_path)
            logger.info(f"Writing object to: {s3_path}")
            
            put_kwargs = {
                'Bucket': bucket_name,
                'Key': object_key,
                'Body': content.encode(encoding)
            }
            
            if metadata:
                put_kwargs['Metadata'] = metadata
            
            async with await self._get_client() as s3:
                await s3.put_object(**put_kwargs)
                
            logger.info(f"Successfully wrote {len(content)} characters to {s3_path}")
            
        except ClientError as e:
            error_code = e.response['Error']['Code']
            logger.error(f"ClientError writing to {s3_path}: {error_code} - {e}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error writing to {s3_path}: {e}")
            raise
    
    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=10),
        retry=retry_if_exception_type((
            ClientError, 
            BotoCoreError, 
            asyncio.TimeoutError,
            ClientSSLError,
            ServerTimeoutError,
            ssl.SSLError
        )),
        before_sleep=before_sleep_log(logger, logging.WARNING)
    )
    async def write_bytes(self, s3_path: str, content: bytes,
                         metadata: Optional[Dict[str, str]] = None, **kwargs) -> None:
        """
        Write bytes to S3.
        
        Args:
            s3_path: S3 path (e.g., 's3://bucket-name/path/to/file.bin')
            content: Bytes content to write
            metadata: Optional metadata dict
        """
        try:
            bucket_name, object_key = self.parse_s3_path(s3_path)
            logger.info(f"Writing bytes to: {s3_path}")
            
            put_kwargs = {
                'Bucket': bucket_name,
                'Key': object_key,
                'Body': content
            }
            
            if metadata:
                put_kwargs['Metadata'] = metadata
            
            async with await self._get_client() as s3:
                await s3.put_object(**put_kwargs)
                
            logger.info(f"Successfully wrote {len(content)} bytes to {s3_path}")
            
        except ClientError as e:
            error_code = e.response['Error']['Code']
            logger.error(f"ClientError writing bytes to {s3_path}: {error_code} - {e}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error writing bytes to {s3_path}: {e}")
            raise
    
    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=10),
        retry=retry_if_exception_type((
            ClientError, 
            BotoCoreError, 
            asyncio.TimeoutError,
            ClientSSLError,
            ServerTimeoutError,
            ssl.SSLError
        )),
        before_sleep=before_sleep_log(logger, logging.WARNING)
    )
    async def list_objects(self, s3_path: str, max_keys: int = 1000) -> List[Dict[str, Any]]:
        """
        List objects in S3 bucket with prefix.
        
        Args:
            s3_path: S3 path prefix (e.g., 's3://bucket-name/folder/')
            max_keys: Maximum number of keys to return
            
        Returns:
            List of object metadata dicts
        """
        try:
            bucket_name, prefix = self.parse_s3_path(s3_path)
            logger.info(f"Listing objects in: {s3_path}")
            
            objects = []
            async with await self._get_client() as s3:
                paginator = s3.get_paginator('list_objects_v2')
                async for page in paginator.paginate(
                    Bucket=bucket_name,
                    Prefix=prefix,
                    PaginationConfig={'MaxItems': max_keys}
                ):
                    if 'Contents' in page:
                        for obj in page['Contents']:
                            objects.append({
                                'Key': obj['Key'],
                                'Size': obj['Size'],
                                'LastModified': obj['LastModified'],
                                'ETag': obj.get('ETag', '')
                            })
            
            logger.info(f"Found {len(objects)} objects in {s3_path}")
            return objects
            
        except ClientError as e:
            error_code = e.response['Error']['Code']
            logger.error(f"ClientError listing objects in {s3_path}: {error_code} - {e}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error listing objects in {s3_path}: {e}")
            raise
    
    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=10),
        retry=retry_if_exception_type((
            ClientError, 
            BotoCoreError, 
            asyncio.TimeoutError,
            ClientSSLError,
            ServerTimeoutError,
            ssl.SSLError
        )),
        before_sleep=before_sleep_log(logger, logging.WARNING)
    )
    async def delete_object(self, s3_path: str) -> None:
        """
        Delete object from S3.
        
        Args:
            s3_path: S3 path (e.g., 's3://bucket-name/path/to/file.txt')
        """
        try:
            bucket_name, object_key = self.parse_s3_path(s3_path)
            logger.info(f"Deleting object: {s3_path}")
            
            async with await self._get_client() as s3:
                await s3.delete_object(Bucket=bucket_name, Key=object_key)
                
            logger.info(f"Successfully deleted {s3_path}")
            
        except ClientError as e:
            error_code = e.response['Error']['Code']
            logger.error(f"ClientError deleting {s3_path}: {error_code} - {e}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error deleting {s3_path}: {e}")
            raise
    
    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=10),
        retry=retry_if_exception_type((
            ClientError, 
            BotoCoreError, 
            asyncio.TimeoutError,
            ClientSSLError,
            ServerTimeoutError,
            ssl.SSLError
        )),
        before_sleep=before_sleep_log(logger, logging.WARNING)
    )
    async def object_exists(self, s3_path: str) -> bool:
        """
        Check if object exists in S3.
        
        Args:
            s3_path: S3 path (e.g., 's3://bucket-name/path/to/file.txt')
            
        Returns:
            True if object exists, False otherwise
        """
        try:
            bucket_name, object_key = self.parse_s3_path(s3_path)
            logger.info(f"Checking existence of: {s3_path}")
            
            async with await self._get_client() as s3:
                await s3.head_object(Bucket=bucket_name, Key=object_key)
                
            logger.info(f"Object exists: {s3_path}")
            return True
            
        except ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == '404':
                logger.info(f"Object does not exist: {s3_path}")
                return False
            logger.error(f"ClientError checking existence of {s3_path}: {error_code} - {e}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error checking existence of {s3_path}: {e}")
            raise
    
    async def get_bucket_location(self, bucket_name: str) -> str:
        """
        Get the region of an S3 bucket.
        
        Args:
            bucket_name: Name of the S3 bucket
            
        Returns:
            AWS region name
        """
        try:
            async with await self._get_client() as s3:
                response = await s3.get_bucket_location(Bucket=bucket_name)
                location = response.get('LocationConstraint', 'us-east-1')
                # LocationConstraint is None for us-east-1
                return location if location else 'us-east-1'
        except ClientError as e:
            logger.error(f"Error getting bucket location: {e}")
            raise


# Example usage
async def main():
    """Example usage of S3Adapter with connection management."""
    
    # Initialize settings
    settings = S3Settings(
        s3_region="us-east-1",
        profile_name="Comm-Prop-Sandbox",
        verify_certs=False,
        max_retries=3,
        timeout=30,
        # Uncomment if you have SSL issues and have a custom CA bundle
        # ca_bundle="/path/to/ca-bundle.crt"
        # Or disable SSL verification for testing (NOT RECOMMENDED for production)
        # verify_certs=False
    )
    
    # Create adapter
    s3_adapter = S3Adapter(settings)
    
    try:
        # Establish connection
        await s3_adapter.connect()
        
        s3_path = 's3://ei-proquest-bucket/mappings.txt'
        
        # Check if object exists
        exists = await s3_adapter.object_exists(s3_path)
        print(f"Object exists: {exists}")
        
        if exists:
            # Read object
            content = await s3_adapter.read_object(s3_path)
            print(f"Content length: {len(content)} characters")
            print(f"First 100 chars: {content[:100]}...")
        
        # Write object (fixed typo from 'ss3://' to 's3://')
        await s3_adapter.write_object(
            's3://ei-proquest-bucket/new-file.txt',
            'Hello, S3!',
            metadata={'author': 'system', 'version': '1.0'}
        )
        
        # List objects (fixed typo from 'ss3://' to 's3://')
        objects = await s3_adapter.list_objects('s3://ei-proquest-bucket/')
        print(f"Found {len(objects)} objects")
        for obj in objects[:5]:
            print(f"  - {obj['Key']} ({obj['Size']} bytes)")
        
    except ConnectionError as e:
        print(f"Connection error: {e}")
    except ClientError as e:
        print(f"AWS error: {e}")
    except Exception as e:
        print(f"Error: {e}")
    finally:
        # Always disconnect
        await s3_adapter.disconnect()


if __name__ == '__main__':
    asyncio.run(main())