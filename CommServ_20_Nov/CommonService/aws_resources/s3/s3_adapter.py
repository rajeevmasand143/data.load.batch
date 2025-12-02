
import asyncio
import logging
import ssl
from functools import wraps
from typing import Dict, List, Optional, Any
from botocore.exceptions import ClientError, BotoCoreError
from aiohttp import ClientSSLError, ServerTimeoutError

from CommonService.async_commonsession.commonsession import CommonSession  
# from CommonService.config.config_manager import config
from CommonService.errors.error_messages import (
    ConnectionErrorMessage,
    S3OperationErrorMessage,
    ValidationErrorMessage,
    LogMessage
)

logger = logging.getLogger(__name__)


def async_retry(retries: int = 3, delay: int = 2):
    """Retry decorator for async functions with delay between retries."""
    def decorator(func):
        @wraps(func)
        async def wrapper(*args, **kwargs):
            last_exception = None
            for attempt in range(retries):
                try:
                    return await func(*args, **kwargs)
                except Exception as e:
                    last_exception = e
                    if not _is_retryable_error(e):
                        raise
                    if attempt < retries - 1:
                        logger.warning(LogMessage.RETRY_ATTEMPT.value.format(
                            attempt=attempt + 1,
                            operation=func.__name__
                        ))
                        await asyncio.sleep(delay)
                    else:
                        logger.error(LogMessage.RETRY_EXHAUSTED.value.format(
                            operation=func.__name__
                        ))
                        raise
            if last_exception:
                raise last_exception
        return wrapper
    return decorator


def _is_retryable_error(exception) -> bool:
    """Determine if exception is retryable."""
    if isinstance(exception, (asyncio.TimeoutError, ServerTimeoutError, ClientSSLError, ssl.SSLError, BotoCoreError)):
        return True
    if isinstance(exception, ClientError):
        code = exception.response.get("Error", {}).get("Code", "")
        return code in {"RequestTimeout", "ServiceUnavailable", "SlowDown", "Throttling", "InternalError"}
    return False


class S3Adapter:
    """Async S3 adapter using CommonSession with auto-connect."""

    def __init__(self, region: str, profile_name: Optional[str] = None):
        if not region:
            raise ValueError(ValidationErrorMessage.INVALID_REGION.value.format(region=region))
        
        self.region = region
        self.profile = profile_name
        self._is_connected = False
        self._connect_lock = asyncio.Lock()
        
        logger.info(LogMessage.INITIALIZING_CONNECTION.value)
        if profile_name:
            logger.info(LogMessage.USING_PROFILE.value.format(profile=profile_name))

    async def _ensure_connected(self):
        """Ensure connection is established, connecting if necessary."""
        if self._is_connected:
            return
        
        async with self._connect_lock:
            if self._is_connected:
                return
            
            logger.info(LogMessage.CONNECTING_S3.value)
            try:
                async with CommonSession(client_name="s3", region=self.region, profile_name=self.profile) as s3:
                    response = await s3.list_buckets()
                    bucket_count = len(response.get('Buckets', []))
                    
                self._is_connected = True
                logger.info(LogMessage.S3_CONNECTED.value.format(count=bucket_count))
            except ClientError as e:
                self._is_connected = False
                error_code = e.response.get("Error", {}).get("Code", "")
                if error_code == "AccessDenied":
                    error_msg = ConnectionErrorMessage.S3_ACCESS_DENIED.value.format(error=str(e))
                    logger.error(error_msg)
                    raise ConnectionError(error_msg) from e
                else:
                    error_msg = ConnectionErrorMessage.S3_CONNECTION_FAILED.value.format(error=str(e))
                    logger.error(error_msg)
                    raise ConnectionError(error_msg) from e
            except (asyncio.TimeoutError, ServerTimeoutError) as e:
                self._is_connected = False
                error_msg = ConnectionErrorMessage.NETWORK_TIMEOUT.value.format(error=str(e))
                logger.error(error_msg)
                raise TimeoutError(error_msg) from e
            except (ClientSSLError, ssl.SSLError) as e:
                self._is_connected = False
                error_msg = ConnectionErrorMessage.SSL_ERROR.value.format(error=str(e))
                logger.error(error_msg)
                raise ConnectionError(error_msg) from e
            except Exception as e:
                self._is_connected = False
                error_msg = ConnectionErrorMessage.SESSION_CREATION_FAILED.value.format(error=str(e))
                logger.error(error_msg)
                raise ConnectionError(error_msg) from e

    async def connect(self):
        """Explicitly connect to S3 (optional - auto-connects on first use)."""
        await self._ensure_connected()

    @async_retry()
    async def list_objects(self, bucket: str, prefix: str = "", max_keys: int = 100, 
                          sort_by_modified: bool = True, reverse: bool = True) -> List[Dict[str, Any]]:
        """
        List objects in a bucket.
        
        Args:
            bucket: S3 bucket name
            prefix: Filter objects by prefix
            max_keys: Maximum number of objects to return (after sorting)
            sort_by_modified: If True, sort results by LastModified date
            reverse: If True, newest first (descending); If False, oldest first (ascending)
        
        Returns:
            List of objects sorted by LastModified (newest first by default)
        """
        if not bucket:
            raise ValueError(ValidationErrorMessage.MISSING_BUCKET_NAME.value)
        
        if max_keys <= 0:
            raise ValueError(ValidationErrorMessage.INVALID_MAX_KEYS.value.format(max_keys=max_keys))
        
        s3_path = f"s3://{bucket}/{prefix}" if prefix else f"s3://{bucket}/"
        logger.info(LogMessage.LISTING_OBJECTS.value.format(path=s3_path))
        
        await self._ensure_connected()
        
        try:
            async with CommonSession(client_name="s3", region=self.region, profile_name=self.profile) as s3:
                paginator = s3.get_paginator("list_objects_v2")
                results = []
                
                # Fetch all objects (or up to a reasonable limit for sorting)
                async for page in paginator.paginate(Bucket=bucket, Prefix=prefix, PaginationConfig={'PageSize': 1000}):
                    for obj in page.get("Contents", []):
                        results.append({
                            "Key": obj["Key"],
                            "Size": obj["Size"],
                            "LastModified": obj["LastModified"]
                        })
                
                # Sort by LastModified if requested
                if sort_by_modified and results:
                    results.sort(key=lambda x: x["LastModified"], reverse=reverse)
                
                # Return only the requested number
                final_results = results[:max_keys]
                logger.info(LogMessage.OBJECTS_LIST_SUCCESS.value.format(
                    count=len(final_results),
                    path=s3_path
                ))
                return final_results
                
        except ClientError as e:
            error_code = e.response.get("Error", {}).get("Code", "")
            if error_code == "NoSuchBucket":
                error_msg = S3OperationErrorMessage.BUCKET_NOT_FOUND.value.format(bucket=bucket)
                logger.error(error_msg)
                raise FileNotFoundError(error_msg) from e
            elif error_code == "AccessDenied":
                error_msg = S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path)
                logger.error(error_msg)
                raise PermissionError(error_msg) from e
            else:
                error_msg = S3OperationErrorMessage.LIST_FAILED.value.format(path=s3_path, error=str(e))
                logger.error(error_msg)
                raise RuntimeError(error_msg) from e
        except (asyncio.TimeoutError, ServerTimeoutError) as e:
            error_msg = S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(path=s3_path, error=str(e))
            logger.error(error_msg)
            raise TimeoutError(error_msg) from e
        
    @async_retry()
    async def list_objects_for_day(self, bucket: str, target_date: str, base_prefix: str = "") -> List[str]:
        """
        List objects in a bucket for a specific date.
        
        Args:
            bucket: S3 bucket name
            base_prefix: Base prefix path (e.g., "data")
            target_date: Target date in format YYYY-MM-DD (e.g., "2025-10-29")
        
        Returns:
            List of object keys for the specified date
        """
        if not bucket:
            raise ValueError(ValidationErrorMessage.MISSING_BUCKET_NAME.value)
        
        if not target_date:
            raise ValueError("target_date is required")
        
        # Build the prefix for the specific day
        prefix = f"{base_prefix}/{target_date}/" if base_prefix else f"{target_date}/"
        s3_path = f"s3://{bucket}/{prefix}"
        
        logger.info(LogMessage.LISTING_OBJECTS.value.format(path=s3_path))
        
        await self._ensure_connected()
        
        try:
            async with CommonSession(client_name="s3", region=self.region, profile_name=self.profile) as s3:
                response = await s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
                object_keys = [obj["Key"] for obj in response.get("Contents", [])]
                
                logger.info(LogMessage.OBJECTS_LIST_SUCCESS.value.format(
                    count=len(object_keys),
                    path=s3_path
                ))
                return object_keys
                
        except ClientError as e:
            error_code = e.response.get("Error", {}).get("Code", "")
            if error_code == "NoSuchBucket":
                error_msg = S3OperationErrorMessage.BUCKET_NOT_FOUND.value.format(bucket=bucket)
                logger.error(error_msg)
                raise FileNotFoundError(error_msg) from e
            elif error_code == "AccessDenied":
                error_msg = S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path)
                logger.error(error_msg)
                raise PermissionError(error_msg) from e
            else:
                error_msg = S3OperationErrorMessage.LIST_FAILED.value.format(path=s3_path, error=str(e))
                logger.error(error_msg)
                raise RuntimeError(error_msg) from e
        except (asyncio.TimeoutError, ServerTimeoutError) as e:
            error_msg = S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(path=s3_path, error=str(e))
            logger.error(error_msg)
            raise TimeoutError(error_msg) from e

    @async_retry()
    async def read_object(self, bucket: str, key: str, encoding: str = "utf-8") -> str:
        """Read S3 object as text."""
        if not bucket:
            raise ValueError(ValidationErrorMessage.MISSING_BUCKET_NAME.value)
        if not key:
            raise ValueError(ValidationErrorMessage.MISSING_OBJECT_KEY.value)
        
        s3_path = f"s3://{bucket}/{key}"
        logger.info(LogMessage.READING_OBJECT.value.format(path=s3_path))
        
        await self._ensure_connected()
        
        try:
            async with CommonSession(client_name="s3", region=self.region, profile_name=self.profile) as s3:
                response = await s3.get_object(Bucket=bucket, Key=key)
                async with response["Body"] as stream:
                    data = await stream.read()
            
            content = data.decode(encoding)
            logger.info(LogMessage.OBJECT_READ_SUCCESS.value.format(size=len(data), path=s3_path))
            return content
            
        except ClientError as e:
            error_code = e.response.get("Error", {}).get("Code", "")
            if error_code in ("NoSuchKey", "404"):
                error_msg = S3OperationErrorMessage.OBJECT_NOT_FOUND.value.format(path=s3_path)
                logger.error(error_msg)
                raise FileNotFoundError(error_msg) from e
            elif error_code == "AccessDenied":
                error_msg = S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path)
                logger.error(error_msg)
                raise PermissionError(error_msg) from e
            else:
                error_msg = S3OperationErrorMessage.READ_FAILED.value.format(path=s3_path, error=str(e))
                logger.error(error_msg)
                raise RuntimeError(error_msg) from e
        except UnicodeDecodeError as e:
            error_msg = S3OperationErrorMessage.INVALID_ENCODING.value.format(encoding=encoding, path=s3_path)
            logger.error(error_msg)
            raise ValueError(error_msg) from e
        except (asyncio.TimeoutError, ServerTimeoutError) as e:
            error_msg = S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(path=s3_path, error=str(e))
            logger.error(error_msg)
            raise TimeoutError(error_msg) from e

    @async_retry()
    async def read_bytes(self, bucket: str, key: str) -> bytes:
        """Read S3 object as bytes."""
        if not bucket:
            raise ValueError(ValidationErrorMessage.MISSING_BUCKET_NAME.value)
        if not key:
            raise ValueError(ValidationErrorMessage.MISSING_OBJECT_KEY.value)
        
        s3_path = f"s3://{bucket}/{key}"
        logger.info(LogMessage.READING_OBJECT.value.format(path=s3_path))
        
        await self._ensure_connected()
        
        try:
            async with CommonSession(client_name="s3", region=self.region, profile_name=self.profile) as s3:
                response = await s3.get_object(Bucket=bucket, Key=key)
                async with response["Body"] as stream:
                    data = await stream.read()
            
            logger.info(LogMessage.OBJECT_READ_SUCCESS.value.format(size=len(data), path=s3_path))
            return data
            
        except ClientError as e:
            error_code = e.response.get("Error", {}).get("Code", "")
            if error_code in ("NoSuchKey", "404"):
                error_msg = S3OperationErrorMessage.OBJECT_NOT_FOUND.value.format(path=s3_path)
                logger.error(error_msg)
                raise FileNotFoundError(error_msg) from e
            elif error_code == "AccessDenied":
                error_msg = S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path)
                logger.error(error_msg)
                raise PermissionError(error_msg) from e
            else:
                error_msg = S3OperationErrorMessage.READ_FAILED.value.format(path=s3_path, error=str(e))
                logger.error(error_msg)
                raise RuntimeError(error_msg) from e
        except (asyncio.TimeoutError, ServerTimeoutError) as e:
            error_msg = S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(path=s3_path, error=str(e))
            logger.error(error_msg)
            raise TimeoutError(error_msg) from e

    @async_retry()
    async def write_object(self, bucket: str, key: str, content: str, encoding: str = "utf-8") -> None:
        """Write text object to S3."""
        if not bucket:
            raise ValueError(ValidationErrorMessage.MISSING_BUCKET_NAME.value)
        if not key:
            raise ValueError(ValidationErrorMessage.MISSING_OBJECT_KEY.value)
        if not content:
            s3_path = f"s3://{bucket}/{key}"
            raise ValueError(S3OperationErrorMessage.EMPTY_CONTENT.value.format(path=s3_path))
        
        s3_path = f"s3://{bucket}/{key}"
        logger.info(LogMessage.WRITING_OBJECT.value.format(path=s3_path))
        
        await self._ensure_connected()
        
        try:
            body = content.encode(encoding)
            async with CommonSession(client_name="s3", region=self.region, profile_name=self.profile) as s3:
                await s3.put_object(Bucket=bucket, Key=key, Body=body)
            
            logger.info(LogMessage.OBJECT_WRITE_SUCCESS.value.format(size=len(body), path=s3_path))
            
        except ClientError as e:
            error_code = e.response.get("Error", {}).get("Code", "")
            if error_code == "AccessDenied":
                error_msg = S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path)
                logger.error(error_msg)
                raise PermissionError(error_msg) from e
            else:
                error_msg = S3OperationErrorMessage.WRITE_FAILED.value.format(path=s3_path, error=str(e))
                logger.error(error_msg)
                raise RuntimeError(error_msg) from e
        except (asyncio.TimeoutError, ServerTimeoutError) as e:
            error_msg = S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(path=s3_path, error=str(e))
            logger.error(error_msg)
            raise TimeoutError(error_msg) from e

    @async_retry()
    async def write_bytes(self, bucket: str, key: str, content: bytes) -> None:
        """Write binary object to S3."""
        if not bucket:
            raise ValueError(ValidationErrorMessage.MISSING_BUCKET_NAME.value)
        if not key:
            raise ValueError(ValidationErrorMessage.MISSING_OBJECT_KEY.value)
        if not content:
            s3_path = f"s3://{bucket}/{key}"
            raise ValueError(S3OperationErrorMessage.EMPTY_CONTENT.value.format(path=s3_path))
        
        s3_path = f"s3://{bucket}/{key}"
        logger.info(LogMessage.WRITING_OBJECT.value.format(path=s3_path))
        
        await self._ensure_connected()
        
        try:
            async with CommonSession(client_name="s3", region=self.region, profile_name=self.profile) as s3:
                await s3.put_object(Bucket=bucket, Key=key, Body=content)
            
            logger.info(LogMessage.OBJECT_WRITE_SUCCESS.value.format(size=len(content), path=s3_path))
            
        except ClientError as e:
            error_code = e.response.get("Error", {}).get("Code", "")
            if error_code == "AccessDenied":
                error_msg = S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path)
                logger.error(error_msg)
                raise PermissionError(error_msg) from e
            else:
                error_msg = S3OperationErrorMessage.WRITE_FAILED.value.format(path=s3_path, error=str(e))
                logger.error(error_msg)
                raise RuntimeError(error_msg) from e
        except (asyncio.TimeoutError, ServerTimeoutError) as e:
            error_msg = S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(path=s3_path, error=str(e))
            logger.error(error_msg)
            raise TimeoutError(error_msg) from e

    @async_retry()
    async def delete_object(self, bucket: str, key: str) -> None:
        """Delete object from S3."""
        if not bucket:
            raise ValueError(ValidationErrorMessage.MISSING_BUCKET_NAME.value)
        if not key:
            raise ValueError(ValidationErrorMessage.MISSING_OBJECT_KEY.value)
        
        s3_path = f"s3://{bucket}/{key}"
        logger.info(LogMessage.DELETING_OBJECT.value.format(path=s3_path))
        
        await self._ensure_connected()
        
        try:
            async with CommonSession(client_name="s3", region=self.region, profile_name=self.profile) as s3:
                await s3.delete_object(Bucket=bucket, Key=key)
            
            logger.info(LogMessage.OBJECT_DELETE_SUCCESS.value.format(path=s3_path))
            
        except ClientError as e:
            error_code = e.response.get("Error", {}).get("Code", "")
            if error_code == "AccessDenied":
                error_msg = S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path)
                logger.error(error_msg)
                raise PermissionError(error_msg) from e
            else:
                error_msg = S3OperationErrorMessage.DELETE_FAILED.value.format(path=s3_path, error=str(e))
                logger.error(error_msg)
                raise RuntimeError(error_msg) from e
        except (asyncio.TimeoutError, ServerTimeoutError) as e:
            error_msg = S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(path=s3_path, error=str(e))
            logger.error(error_msg)
            raise TimeoutError(error_msg) from e

    @async_retry()
    async def object_exists(self, bucket: str, key: str) -> bool:
        """Check if object exists."""
        if not bucket:
            raise ValueError(ValidationErrorMessage.MISSING_BUCKET_NAME.value)
        if not key:
            raise ValueError(ValidationErrorMessage.MISSING_OBJECT_KEY.value)
        
        s3_path = f"s3://{bucket}/{key}"
        logger.info(LogMessage.CHECKING_EXISTENCE.value.format(path=s3_path))
        
        await self._ensure_connected()
        
        try:
            async with CommonSession(client_name="s3", region=self.region, profile_name=self.profile) as s3:
                await s3.head_object(Bucket=bucket, Key=key)
            
            logger.info(LogMessage.OBJECT_EXISTS.value.format(path=s3_path))
            return True
            
        except ClientError as e:
            error_code = e.response.get("Error", {}).get("Code", "")
            if error_code in ("404", "NoSuchKey"):
                logger.info(LogMessage.OBJECT_NOT_EXISTS.value.format(path=s3_path))
                return False
            elif error_code == "AccessDenied":
                error_msg = S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path)
                logger.error(error_msg)
                raise PermissionError(error_msg) from e
            else:
                error_msg = S3OperationErrorMessage.HEAD_FAILED.value.format(path=s3_path, error=str(e))
                logger.error(error_msg)
                raise RuntimeError(error_msg) from e
        except (asyncio.TimeoutError, ServerTimeoutError) as e:
            error_msg = S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(path=s3_path, error=str(e))
            logger.error(error_msg)
            raise TimeoutError(error_msg) from e

    async def disconnect(self):
        """Mark as disconnected."""
        self._is_connected = False
        logger.info(LogMessage.CONNECTION_CLOSED.value)




























# import asyncio
# import logging
# import ssl
# from functools import wraps
# from typing import Dict, List, Optional, Any
# from botocore.exceptions import ClientError, BotoCoreError
# from aiohttp import ClientSSLError, ServerTimeoutError

# from CommonService.async_commonsession.commonsession import CommonSession  
# from CommonService.config.config_manager import config
# from CommonService.errors.error_messages import (
#     ConnectionErrorMessage,
#     S3OperationErrorMessage,
#     ValidationErrorMessage,
#     LogMessage
# )

# logger = logging.getLogger(__name__)


# def async_retry(retries: int = config.s3_max_retries, delay: int = 2):
#     """Retry decorator for async functions with delay between retries."""
#     def decorator(func):
#         @wraps(func)
#         async def wrapper(*args, **kwargs):
#             last_exception = None
#             for attempt in range(retries):
#                 try:
#                     return await func(*args, **kwargs)
#                 except Exception as e:
#                     last_exception = e
#                     if not _is_retryable_error(e):
#                         raise
#                     if attempt < retries - 1:
#                         logger.warning(LogMessage.RETRY_ATTEMPT.value.format(
#                             attempt=attempt + 1,
#                             operation=func.__name__
#                         ))
#                         await asyncio.sleep(delay)
#                     else:
#                         logger.error(LogMessage.RETRY_EXHAUSTED.value.format(
#                             operation=func.__name__
#                         ))
#                         raise
#             if last_exception:
#                 raise last_exception
#         return wrapper
#     return decorator


# def _is_retryable_error(exception) -> bool:
#     """Determine if exception is retryable."""
#     if isinstance(exception, (asyncio.TimeoutError, ServerTimeoutError, ClientSSLError, ssl.SSLError, BotoCoreError)):
#         return True
#     if isinstance(exception, ClientError):
#         code = exception.response.get("Error", {}).get("Code", "")
#         return code in {"RequestTimeout", "ServiceUnavailable", "SlowDown", "Throttling", "InternalError"}
#     return False


# class S3Adapter:
#     """Async S3 adapter using CommonSession with auto-connect."""

#     def __init__(self, region: str, profile_name: Optional[str] = None):
#         if not region:
#             raise ValueError(ValidationErrorMessage.INVALID_REGION.value.format(region=region))
        
#         self.region = region
#         self.profile = profile_name
#         self._session = None  # This will hold the actual S3 client
#         self._session_manager = None  # This will hold the CommonSession context manager
#         self._is_connected = False
#         self._connect_lock = asyncio.Lock()
        
#         logger.info(LogMessage.INITIALIZING_CONNECTION.value)
#         if profile_name:
#             logger.info(LogMessage.USING_PROFILE.value.format(profile=profile_name))

#     async def _ensure_connected(self):
#         """Ensure connection is established, connecting if necessary."""
#         if self._is_connected and self._session:
#             return
        
#         async with self._connect_lock:
#             if self._is_connected and self._session:
#                 return
            
#             logger.info(LogMessage.CONNECTING_S3.value)
#             try:
#                 # Create the session once and enter context manager
#                 session_manager = CommonSession(
#                     client_name="s3", 
#                     region=self.region, 
#                     profile_name=self.profile
#                 )
                
#                 # Enter the context manager and get the client
#                 self._session = await session_manager.__aenter__()
#                 self._session_manager = session_manager  # Keep reference for cleanup
                
#                 # Test the connection
#                 response = await self._session.list_buckets()
#                 bucket_count = len(response.get('Buckets', []))
                
#                 self._is_connected = True
#                 logger.info(LogMessage.S3_CONNECTED.value.format(count=bucket_count))
                
#             except ClientError as e:
#                 self._is_connected = False
#                 error_code = e.response.get("Error", {}).get("Code", "")
#                 if error_code == "AccessDenied":
#                     error_msg = ConnectionErrorMessage.S3_ACCESS_DENIED.value.format(error=str(e))
#                     logger.error(error_msg)
#                     raise ConnectionError(error_msg) from e
#                 else:
#                     error_msg = ConnectionErrorMessage.S3_CONNECTION_FAILED.value.format(error=str(e))
#                     logger.error(error_msg)
#                     raise ConnectionError(error_msg) from e
#             except (asyncio.TimeoutError, ServerTimeoutError) as e:
#                 self._is_connected = False
#                 error_msg = ConnectionErrorMessage.NETWORK_TIMEOUT.value.format(error=str(e))
#                 logger.error(error_msg)
#                 raise TimeoutError(error_msg) from e
#             except (ClientSSLError, ssl.SSLError) as e:
#                 self._is_connected = False
#                 error_msg = ConnectionErrorMessage.SSL_ERROR.value.format(error=str(e))
#                 logger.error(error_msg)
#                 raise ConnectionError(error_msg) from e
#             except Exception as e:
#                 self._is_connected = False
#                 error_msg = ConnectionErrorMessage.SESSION_CREATION_FAILED.value.format(error=str(e))
#                 logger.error(error_msg)
#                 raise ConnectionError(error_msg) from e

#     async def connect(self):
#         """Explicitly connect to S3 (optional - auto-connects on first use)."""
#         await self._ensure_connected()

#     @async_retry()
#     async def list_objects(self, bucket: str, prefix: str = "", max_keys: int = 100, 
#                           sort_by_modified: bool = True, reverse: bool = True) -> List[Dict[str, Any]]:
#         """
#         List objects in a bucket.
        
#         Args:
#             bucket: S3 bucket name
#             prefix: Filter objects by prefix
#             max_keys: Maximum number of objects to return (after sorting)
#             sort_by_modified: If True, sort results by LastModified date
#             reverse: If True, newest first (descending); If False, oldest first (ascending)
        
#         Returns:
#             List of objects sorted by LastModified (newest first by default)
#         """
#         if not bucket:
#             raise ValueError(ValidationErrorMessage.MISSING_BUCKET_NAME.value)
        
#         if max_keys <= 0:
#             raise ValueError(ValidationErrorMessage.INVALID_MAX_KEYS.value.format(max_keys=max_keys))
        
#         s3_path = f"s3://{bucket}/{prefix}" if prefix else f"s3://{bucket}/"
#         logger.info(LogMessage.LISTING_OBJECTS.value.format(path=s3_path))
        
#         await self._ensure_connected()
        
#         try:
#             paginator = self._session.get_paginator("list_objects_v2")
#             results = []
            
#             # Fetch all objects (or up to a reasonable limit for sorting)
#             async for page in paginator.paginate(Bucket=bucket, Prefix=prefix, PaginationConfig={'PageSize': 1000}):
#                 for obj in page.get("Contents", []):
#                     results.append({
#                         "Key": obj["Key"],
#                         "Size": obj["Size"],
#                         "LastModified": obj["LastModified"]
#                     })
            
#             # Sort by LastModified if requested
#             if sort_by_modified and results:
#                 results.sort(key=lambda x: x["LastModified"], reverse=reverse)
            
#             # Return only the requested number
#             final_results = results[:max_keys]
#             logger.info(LogMessage.OBJECTS_LIST_SUCCESS.value.format(
#                 count=len(final_results),
#                 path=s3_path
#             ))
#             return final_results
                
#         except ClientError as e:
#             error_code = e.response.get("Error", {}).get("Code", "")
#             if error_code == "NoSuchBucket":
#                 error_msg = S3OperationErrorMessage.BUCKET_NOT_FOUND.value.format(bucket=bucket)
#                 logger.error(error_msg)
#                 raise FileNotFoundError(error_msg) from e
#             elif error_code == "AccessDenied":
#                 error_msg = S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path)
#                 logger.error(error_msg)
#                 raise PermissionError(error_msg) from e
#             else:
#                 error_msg = S3OperationErrorMessage.LIST_FAILED.value.format(path=s3_path, error=str(e))
#                 logger.error(error_msg)
#                 raise RuntimeError(error_msg) from e
#         except (asyncio.TimeoutError, ServerTimeoutError) as e:
#             error_msg = S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(path=s3_path, error=str(e))
#             logger.error(error_msg)
#             raise TimeoutError(error_msg) from e

#     @async_retry()
#     async def read_object(self, bucket: str, key: str, encoding: str = "utf-8") -> str:
#         """Read S3 object as text."""
#         if not bucket:
#             raise ValueError(ValidationErrorMessage.MISSING_BUCKET_NAME.value)
#         if not key:
#             raise ValueError(ValidationErrorMessage.MISSING_OBJECT_KEY.value)
        
#         s3_path = f"s3://{bucket}/{key}"
#         logger.info(LogMessage.READING_OBJECT.value.format(path=s3_path))
        
#         await self._ensure_connected()
        
#         try:
#             response = await self._session.get_object(Bucket=bucket, Key=key)
#             async with response["Body"] as stream:
#                 data = await stream.read()
            
#             content = data.decode(encoding)
#             logger.info(LogMessage.OBJECT_READ_SUCCESS.value.format(size=len(data), path=s3_path))
#             return content
            
#         except ClientError as e:
#             error_code = e.response.get("Error", {}).get("Code", "")
#             if error_code in ("NoSuchKey", "404"):
#                 error_msg = S3OperationErrorMessage.OBJECT_NOT_FOUND.value.format(path=s3_path)
#                 logger.error(error_msg)
#                 raise FileNotFoundError(error_msg) from e
#             elif error_code == "AccessDenied":
#                 error_msg = S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path)
#                 logger.error(error_msg)
#                 raise PermissionError(error_msg) from e
#             else:
#                 error_msg = S3OperationErrorMessage.READ_FAILED.value.format(path=s3_path, error=str(e))
#                 logger.error(error_msg)
#                 raise RuntimeError(error_msg) from e
#         except UnicodeDecodeError as e:
#             error_msg = S3OperationErrorMessage.INVALID_ENCODING.value.format(encoding=encoding, path=s3_path)
#             logger.error(error_msg)
#             raise ValueError(error_msg) from e
#         except (asyncio.TimeoutError, ServerTimeoutError) as e:
#             error_msg = S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(path=s3_path, error=str(e))
#             logger.error(error_msg)
#             raise TimeoutError(error_msg) from e

#     @async_retry()
#     async def read_bytes(self, bucket: str, key: str) -> bytes:
#         """Read S3 object as bytes."""
#         if not bucket:
#             raise ValueError(ValidationErrorMessage.MISSING_BUCKET_NAME.value)
#         if not key:
#             raise ValueError(ValidationErrorMessage.MISSING_OBJECT_KEY.value)
        
#         s3_path = f"s3://{bucket}/{key}"
#         logger.info(LogMessage.READING_OBJECT.value.format(path=s3_path))
        
#         await self._ensure_connected()
        
#         try:
#             response = await self._session.get_object(Bucket=bucket, Key=key)
#             async with response["Body"] as stream:
#                 data = await stream.read()
            
#             logger.info(LogMessage.OBJECT_READ_SUCCESS.value.format(size=len(data), path=s3_path))
#             return data
            
#         except ClientError as e:
#             error_code = e.response.get("Error", {}).get("Code", "")
#             if error_code in ("NoSuchKey", "404"):
#                 error_msg = S3OperationErrorMessage.OBJECT_NOT_FOUND.value.format(path=s3_path)
#                 logger.error(error_msg)
#                 raise FileNotFoundError(error_msg) from e
#             elif error_code == "AccessDenied":
#                 error_msg = S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path)
#                 logger.error(error_msg)
#                 raise PermissionError(error_msg) from e
#             else:
#                 error_msg = S3OperationErrorMessage.READ_FAILED.value.format(path=s3_path, error=str(e))
#                 logger.error(error_msg)
#                 raise RuntimeError(error_msg) from e
#         except (asyncio.TimeoutError, ServerTimeoutError) as e:
#             error_msg = S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(path=s3_path, error=str(e))
#             logger.error(error_msg)
#             raise TimeoutError(error_msg) from e

#     @async_retry()
#     async def write_object(self, bucket: str, key: str, content: str, encoding: str = "utf-8") -> None:
#         """Write text object to S3."""
#         if not bucket:
#             raise ValueError(ValidationErrorMessage.MISSING_BUCKET_NAME.value)
#         if not key:
#             raise ValueError(ValidationErrorMessage.MISSING_OBJECT_KEY.value)
#         if not content:
#             s3_path = f"s3://{bucket}/{key}"
#             raise ValueError(S3OperationErrorMessage.EMPTY_CONTENT.value.format(path=s3_path))
        
#         s3_path = f"s3://{bucket}/{key}"
#         logger.info(LogMessage.WRITING_OBJECT.value.format(path=s3_path))
        
#         await self._ensure_connected()
        
#         try:
#             body = content.encode(encoding)
#             await self._session.put_object(Bucket=bucket, Key=key, Body=body)
            
#             logger.info(LogMessage.OBJECT_WRITE_SUCCESS.value.format(size=len(body), path=s3_path))
            
#         except ClientError as e:
#             error_code = e.response.get("Error", {}).get("Code", "")
#             if error_code == "AccessDenied":
#                 error_msg = S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path)
#                 logger.error(error_msg)
#                 raise PermissionError(error_msg) from e
#             else:
#                 error_msg = S3OperationErrorMessage.WRITE_FAILED.value.format(path=s3_path, error=str(e))
#                 logger.error(error_msg)
#                 raise RuntimeError(error_msg) from e
#         except (asyncio.TimeoutError, ServerTimeoutError) as e:
#             error_msg = S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(path=s3_path, error=str(e))
#             logger.error(error_msg)
#             raise TimeoutError(error_msg) from e

#     @async_retry()
#     async def write_bytes(self, bucket: str, key: str, content: bytes) -> None:
#         """Write binary object to S3."""
#         if not bucket:
#             raise ValueError(ValidationErrorMessage.MISSING_BUCKET_NAME.value)
#         if not key:
#             raise ValueError(ValidationErrorMessage.MISSING_OBJECT_KEY.value)
#         if not content:
#             s3_path = f"s3://{bucket}/{key}"
#             raise ValueError(S3OperationErrorMessage.EMPTY_CONTENT.value.format(path=s3_path))
        
#         s3_path = f"s3://{bucket}/{key}"
#         logger.info(LogMessage.WRITING_OBJECT.value.format(path=s3_path))
        
#         await self._ensure_connected()
        
#         try:
#             await self._session.put_object(Bucket=bucket, Key=key, Body=content)
            
#             logger.info(LogMessage.OBJECT_WRITE_SUCCESS.value.format(size=len(content), path=s3_path))
            
#         except ClientError as e:
#             error_code = e.response.get("Error", {}).get("Code", "")
#             if error_code == "AccessDenied":
#                 error_msg = S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path)
#                 logger.error(error_msg)
#                 raise PermissionError(error_msg) from e
#             else:
#                 error_msg = S3OperationErrorMessage.WRITE_FAILED.value.format(path=s3_path, error=str(e))
#                 logger.error(error_msg)
#                 raise RuntimeError(error_msg) from e
#         except (asyncio.TimeoutError, ServerTimeoutError) as e:
#             error_msg = S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(path=s3_path, error=str(e))
#             logger.error(error_msg)
#             raise TimeoutError(error_msg) from e

#     @async_retry()
#     async def delete_object(self, bucket: str, key: str) -> None:
#         """Delete object from S3."""
#         if not bucket:
#             raise ValueError(ValidationErrorMessage.MISSING_BUCKET_NAME.value)
#         if not key:
#             raise ValueError(ValidationErrorMessage.MISSING_OBJECT_KEY.value)
        
#         s3_path = f"s3://{bucket}/{key}"
#         logger.info(LogMessage.DELETING_OBJECT.value.format(path=s3_path))
        
#         await self._ensure_connected()
        
#         try:
#             await self._session.delete_object(Bucket=bucket, Key=key)
            
#             logger.info(LogMessage.OBJECT_DELETE_SUCCESS.value.format(path=s3_path))
            
#         except ClientError as e:
#             error_code = e.response.get("Error", {}).get("Code", "")
#             if error_code == "AccessDenied":
#                 error_msg = S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path)
#                 logger.error(error_msg)
#                 raise PermissionError(error_msg) from e
#             else:
#                 error_msg = S3OperationErrorMessage.DELETE_FAILED.value.format(path=s3_path, error=str(e))
#                 logger.error(error_msg)
#                 raise RuntimeError(error_msg) from e
#         except (asyncio.TimeoutError, ServerTimeoutError) as e:
#             error_msg = S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(path=s3_path, error=str(e))
#             logger.error(error_msg)
#             raise TimeoutError(error_msg) from e

#     @async_retry()
#     async def object_exists(self, bucket: str, key: str) -> bool:
#         """Check if object exists."""
#         if not bucket:
#             raise ValueError(ValidationErrorMessage.MISSING_BUCKET_NAME.value)
#         if not key:
#             raise ValueError(ValidationErrorMessage.MISSING_OBJECT_KEY.value)
        
#         s3_path = f"s3://{bucket}/{key}"
#         logger.info(LogMessage.CHECKING_EXISTENCE.value.format(path=s3_path))
        
#         await self._ensure_connected()
        
#         try:
#             await self._session.head_object(Bucket=bucket, Key=key)
            
#             logger.info(LogMessage.OBJECT_EXISTS.value.format(path=s3_path))
#             return True
            
#         except ClientError as e:
#             error_code = e.response.get("Error", {}).get("Code", "")
#             if error_code in ("404", "NoSuchKey"):
#                 logger.info(LogMessage.OBJECT_NOT_EXISTS.value.format(path=s3_path))
#                 return False
#             elif error_code == "AccessDenied":
#                 error_msg = S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path)
#                 logger.error(error_msg)
#                 raise PermissionError(error_msg) from e
#             else:
#                 error_msg = S3OperationErrorMessage.HEAD_FAILED.value.format(path=s3_path, error=str(e))
#                 logger.error(error_msg)
#                 raise RuntimeError(error_msg) from e
#         except (asyncio.TimeoutError, ServerTimeoutError) as e:
#             error_msg = S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(path=s3_path, error=str(e))
#             logger.error(error_msg)
#             raise TimeoutError(error_msg) from e

#     async def disconnect(self):
#         """Close the session and mark as disconnected."""
#         if self._session_manager:
#             try:
#                 await self._session_manager.__aexit__(None, None, None)
#             except Exception as e:
#                 logger.warning(f"Error closing session: {e}")
#             finally:
#                 self._session = None
#                 self._session_manager = None
#                 self._is_connected = False
#                 logger.info(LogMessage.CONNECTION_CLOSED.value)

#     async def __aenter__(self):
#         """Async context manager entry."""
#         await self.connect()
#         return self

#     async def __aexit__(self, exc_type, exc_val, exc_tb):
#         """Async context manager exit."""
#         await self.disconnect()

