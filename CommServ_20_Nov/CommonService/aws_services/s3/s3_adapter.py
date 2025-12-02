# """
# S3 adapter implementing BaseAWSAdapter.
# Provides async S3 operations with retry logic and comprehensive error handling.
# """
# import asyncio
# import logging
# import ssl
# from typing import Dict, List, Optional, Any
# from botocore.config import Config
# from botocore.exceptions import ClientError, BotoCoreError
# from aiohttp import ClientSSLError, ServerTimeoutError
# from tenacity import (
#     retry,
#     stop_after_attempt,
#     wait_exponential,
#     retry_if_exception_type,
#     before_sleep_log,
#     retry_if_exception
# )

# from CommonService.aws_services.s3.base_connection import BaseAWSAdapter, BaseAWSConnection
# from CommonService.aws_services.s3.s3_connection import S3ConnectionManager
# from CommonService.aws_services.s3.s3_config import S3Config
# from CommonService.aws_services.s3.s3_utils import S3PathParser, S3Validator
# from CommonService.aws_services.errors.error_messages import (
#     ConnectionErrorMessage,
#     S3OperationErrorMessage,
#     ValidationErrorMessage,
#     LogMessage
# )
# from CommonService.config.config_manager import config
# from CommonService.aws_services import CommonSession

# logger = logging.getLogger(__name__)


# def _is_retryable_error(exception) -> bool:
#     """
#     Determine if an exception should be retried.
    
#     Permanent errors (NoSuchBucket, NoSuchKey, AccessDenied, InvalidPath, etc.)
#     should NOT be retried. Only transient errors should trigger retries.
    
#     Args:
#         exception: The exception to check
        
#     Returns:
#         True if the error is transient and should be retried, False otherwise
#     """
#     # Always retry network and timeout errors
#     if isinstance(exception, (
#         asyncio.TimeoutError,
#         ServerTimeoutError,
#         ClientSSLError,
#         ssl.SSLError,
#         BotoCoreError
#     )):
#         return True
    
#     # For ClientError, check the error code
#     if isinstance(exception, ClientError):
#         error_code = exception.response.get('Error', {}).get('Code', '')
        
#         # Permanent errors - DO NOT RETRY
#         permanent_errors = {
#             'NoSuchBucket',
#             'NoSuchKey', 
#             'AccessDenied',
#             'InvalidBucketName',
#             'InvalidRequest',
#             'MethodNotAllowed',
#             'MalformedXML',
#             'InvalidArgument',
#             'EntityTooLarge',
#             'InvalidAccessKeyId',
#             'SignatureDoesNotMatch',
#             'InvalidToken'
#         }
        
#         if error_code in permanent_errors:
#             return False
        
#         # Transient errors - SHOULD RETRY
#         transient_errors = {
#             'RequestTimeout',
#             'ServiceUnavailable',
#             'SlowDown',
#             'RequestTimeTooSkewed',
#             'InternalError',
#             'OperationAborted',
#             'TokenRefreshRequired',
#             '503'  # Service Unavailable
#         }
        
#         if error_code in transient_errors:
#             return True
        
#         # Throttling errors - SHOULD RETRY
#         if 'Throttling' in error_code or 'TooManyRequests' in error_code:
#             return True
        
#         # For unknown errors, don't retry to be safe
#         return False
    
#     # For unknown exception types, don't retry
#     return False


# class S3Adapter(BaseAWSAdapter):
#     """
#     Async S3 adapter implementing BaseAWSAdapter.
#     Provides comprehensive S3 operations with connection management,
#     retry logic, and standardized error handling.
#     """
    
#     def __init__(self, **kwargs):
#         """
#         Initialize and connect automatically to S3.
        
#         Raises:
#             ConnectionError: If connection fails during initialization
#             ValueError: If config validation fails
#         """
#         super().__init__()
#         print(kwargs)
#         self.config = S3Config(**kwargs)
#         self.s3 = CommonSession(**kwargs)

#         self.connection_manager = S3ConnectionManager(self.config)
#         self._is_connected = False

#         logger.info(
#             f"S3Adapter initialized - Region: {self.config.region_name}, "
#             f"Endpoint: {self.config.endpoint_url or 'AWS S3'}"
#         )

#         if not self.config.verify_ssl:
#             logger.warning(LogMessage.SSL_VERIFICATION_DISABLED.value)

#         # Automatically establish connection on creation
#         try:
#             asyncio.run(self.connect())
#         except ConnectionError as e:
#             logger.error(f"Failed to establish S3 connection during initialization: {e}")
#             # raise
#         except Exception as e:
#             logger.error(f"Unexpected error during S3 adapter initialization: {e}")
#             # raise ConnectionError(
#             #     ConnectionErrorMessage.S3_CONNECTION_FAILED.value.format(error=str(e))
#             # ) from e

#     def __del__(self):
#         """
#         Destructor to automatically disconnect from S3 on cleanup.
#         """
#         try:
#             if self._is_connected:
#                 asyncio.run(self.disconnect())
#                 logger.info("S3Adapter disconnected successfully during cleanup.")
#         except RuntimeError as e:
#             # Event loop might be closed
#             logger.warning(f"Could not disconnect during cleanup (event loop closed): {e}")
#         except Exception as e:
#             logger.warning(f"Error during S3 cleanup: {e}")

    
#     def _get_boto_config(self) -> Config:
#         """
#         Create boto3 configuration object following AWS best practices.
        
#         Returns:
#             Configured Config object
            
#         Raises:
#             ValueError: If configuration parameters are invalid
#         """
#         try:
#             return Config(
#                 region_name=self.config.region_name,
#                 retries={
#                     'max_attempts': self.config.max_retry_attempts,
#                     'mode': self.config.retry_mode
#                 },
#                 connect_timeout=self.config.connect_timeout,
#                 read_timeout=self.config.read_timeout,
#                 max_pool_connections=self.config.max_pool_connections,
#                 signature_version=self.config.signature_version,
#                 s3={'addressing_style': self.config.addressing_style}
#             )
#         except Exception as e:
#             logger.error(f"Failed to create boto config: {e}")
#             # raise ValueError(f"Invalid boto configuration: {e}") from e
    
    
#     async def _get_client(self):
#         """
#         Get S3 client with proper configuration.
        
#         Returns:
#             Configured S3 client context manager
            
#         Raises:
#             ConnectionError: If not connected to S3
#             RuntimeError: If client creation fails
#         """
#         self._ensure_connected()
        
#         try:
#             boto_config = self._get_boto_config()
#             ssl_context = self.config.get_ssl_context()
            
#             return self.connection_manager.get_session().client(
#                 's3',
#                 endpoint_url=self.config.endpoint_url,
#                 config=boto_config,
#                 verify=ssl_context,
#                 use_ssl=self.config.use_ssl
#             )
#         except ConnectionError:
#             raise
#         except Exception as e:
#             logger.error(f"Failed to create S3 client: {e}")
#             # raise RuntimeError(f"S3 client creation failed: {e}") from e
    

#     async def connect(self) -> None:
#         """
#         Establish connection to S3.
#         Validates credentials and tests S3 access.
        
#         Raises:
#             ConnectionError: If connection fails
#             ValueError: If credentials are invalid
#         """
#         try:
#             logger.info(LogMessage.CONNECTING_S3.value)
            
#             # Establish AWS session
#             try:
#                 await self.connection_manager.connect()
#             except ConnectionError as e:
#                 logger.error(ConnectionErrorMessage.SESSION_CREATION_FAILED.value.format(error=str(e)))
#                 # raise
#             except Exception as e:
#                 logger.error(ConnectionErrorMessage.SESSION_CREATION_FAILED.value.format(error=str(e)))
#                 # raise ConnectionError(
#                 #     ConnectionErrorMessage.SESSION_CREATION_FAILED.value.format(error=str(e))
#                 # ) from e
            
#             # Validate credentials
#             try:
#                 await self.connection_manager.validate_connection()
#             except ConnectionError as e:
#                 logger.error(ConnectionErrorMessage.CREDENTIAL_VALIDATION_FAILED.value.format(error=str(e)))
#                 # raise
#             except Exception as e:
#                 logger.error(ConnectionErrorMessage.CREDENTIAL_VALIDATION_FAILED.value.format(error=str(e)))
#                 # raise ConnectionError(
#                 #     ConnectionErrorMessage.CREDENTIAL_VALIDATION_FAILED.value.format(error=str(e))
#                 # ) from e
            
#             # Set connected flag BEFORE attempting to use the client
#             self._is_connected = True
            
#             # Test S3 access by listing buckets
#             try:
#                 async with await self._get_client() as s3_client:
#                     response = await s3_client.list_buckets()
#                     bucket_count = len(response.get('Buckets', []))
#                     logger.info(
#                         LogMessage.S3_CONNECTED.value.format(count=bucket_count)
#                     )
#             except ClientError as e:
#                 self._is_connected = False
#                 error_code = e.response['Error']['Code']
#                 if error_code == 'AccessDenied':
#                     logger.error(ConnectionErrorMessage.S3_ACCESS_DENIED.value.format(error=error_code))
#                     # raise ConnectionError(
#                     #     ConnectionErrorMessage.S3_ACCESS_DENIED.value.format(error=error_code)
#                     # ) from e
#                 else:
#                     logger.error(ConnectionErrorMessage.S3_CONNECTION_FAILED.value.format(error=error_code))
#                     # raise ConnectionError(
#                     #     ConnectionErrorMessage.S3_CONNECTION_FAILED.value.format(error=error_code)
#                     # ) from e
#             except (asyncio.TimeoutError, ServerTimeoutError) as e:
#                 self._is_connected = False
#                 logger.error(ConnectionErrorMessage.NETWORK_TIMEOUT.value.format(error=str(e)))
#                 # raise ConnectionError(
#                 #     ConnectionErrorMessage.NETWORK_TIMEOUT.value.format(error=str(e))
#                 # ) from e
#             except (ssl.SSLError, ClientSSLError) as e:
#                 self._is_connected = False
#                 logger.error(ConnectionErrorMessage.SSL_ERROR.value.format(error=str(e)))
#                 # raise ConnectionError(
#                 #     ConnectionErrorMessage.SSL_ERROR.value.format(error=str(e))
#                 # ) from e
#             except Exception as e:
#                 self._is_connected = False
#                 logger.error(f"Unexpected error during S3 access test: {e}")
#                 # raise ConnectionError(f"Failed to access S3: {e}") from e
            
#             logger.info("S3 connection established successfully")
            
#         except ConnectionError:
#             self._is_connected = False
#             # raise
#         except Exception as e:
#             self._is_connected = False
#             logger.error(f"Unexpected error during S3 connection: {e}")
#             # raise ConnectionError(f"Failed to connect to S3: {e}") from e

    
#     @retry(
#         stop=stop_after_attempt(config.s3_max_retries),
#         wait=wait_exponential(multiplier=1, min=2, max=10),
#         retry=retry_if_exception(_is_retryable_error),
#         before_sleep=before_sleep_log(logger, logging.WARNING)
#     )
#     async def list_objects(
#         self,
#         s3_path: str,
#         max_keys: Optional[int] = None,
#         recursive: bool = True
#     ) -> List[Dict[str, Any]]:
#         """
#         List objects in S3 bucket with prefix.
        
#         Args:
#             s3_path: S3 URI prefix (e.g., 's3://bucket-name/folder/')
#             max_keys: Maximum number of keys to return (default: from config)
#             recursive: If True, list all objects; if False, use delimiter '/'
            
#         Returns:
#             List of object metadata dictionaries
            
#         Raises:
#             ConnectionError: If not connected to S3
#             ValueError: If path format or max_keys is invalid
#             ClientError: If S3 operation fails
#         """
#         self._ensure_connected()
        
#         max_keys = max_keys or self.config.max_list_objects
        
#         try:
#             S3Validator.validate_max_keys(max_keys)
#         except ValueError as e:
#             logger.error(ValidationErrorMessage.INVALID_MAX_KEYS.value.format(max_keys=max_keys))
#             # raise ValueError(
#             #     ValidationErrorMessage.INVALID_MAX_KEYS.value.format(max_keys=max_keys)
#             # ) from e
        
#         try:
#             bucket_name, prefix = S3PathParser.parse(s3_path)
#         except ValueError as e:
#             logger.error(S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path))
#             # raise ValueError(
#             #     S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path)
#             # ) from e
        
#         try:
#             logger.info(LogMessage.LISTING_OBJECTS.value.format(path=s3_path))
            
#             objects = []
            
#             list_kwargs = {
#                 'Bucket': bucket_name,
#                 'Prefix': prefix
#             }
            
#             if not recursive:
#                 list_kwargs['Delimiter'] = '/'
            
#             async with await self._get_client() as s3_client:
#                 paginator = s3_client.get_paginator('list_objects_v2')
                
#                 async for page in paginator.paginate(**list_kwargs):
#                     if 'Contents' in page:
#                         for obj in page['Contents']:
#                             objects.append({
#                                 'Key': obj['Key'],
#                                 'Size': obj['Size'],
#                                 'LastModified': obj['LastModified'],
#                                 'ETag': obj.get('ETag', '').strip('"'),
#                                 'StorageClass': obj.get('StorageClass', 'STANDARD')
#                             })
            
#             objects.sort(key=lambda x: x['LastModified'], reverse=True)

#             if max_keys:
#                 objects = objects[:max_keys]

#             logger.info(
#                 LogMessage.OBJECTS_LIST_SUCCESS.value.format(
#                     count=len(objects),
#                     path=s3_path
#                 )
#             )
#             return objects
            
#         except ClientError as e:
#             error_code = e.response['Error']['Code']
#             if error_code == 'NoSuchBucket':
#                 logger.error(S3OperationErrorMessage.BUCKET_NOT_FOUND.value.format(bucket=bucket_name))
#                 # Re-raise without wrapping to avoid retry
#                 # raise
#             elif error_code == 'AccessDenied':
#                 logger.error(S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path))
#                 # raise
#             else:
#                 logger.error(
#                     S3OperationErrorMessage.LIST_FAILED.value.format(
#                         path=s3_path,
#                         error=error_code
#                     )
#                 )
#                 # raise
#         except (asyncio.TimeoutError, ServerTimeoutError) as e:
#             logger.error(
#                 S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(
#                     path=s3_path,
#                     error=str(e)
#                 )
#             )
#             # raise
#         except Exception as e:
#             logger.error(
#                 S3OperationErrorMessage.LIST_FAILED.value.format(
#                     path=s3_path,
#                     error=str(e)
#                 )
#             )
#             # raise

#     @retry(
#         stop=stop_after_attempt(config.s3_max_retries),
#         wait=wait_exponential(multiplier=1, min=2, max=10),
#         retry=retry_if_exception(_is_retryable_error),
#         before_sleep=before_sleep_log(logger, logging.WARNING)
#     )
#     async def delete_object(self, s3_path: str) -> None:
#         """
#         Delete object from S3.
        
#         Args:
#             s3_path: S3 URI (e.g., 's3://bucket-name/path/to/file.txt')
            
#         Raises:
#             ConnectionError: If not connected to S3
#             ValueError: If path format is invalid
#             ClientError: If S3 operation fails
#         """
#         self._ensure_connected()
        
#         try:
#             bucket_name, object_key = S3PathParser.parse(s3_path)
#         except ValueError as e:
#             logger.error(S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path))
#             # raise ValueError(
#             #     S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path)
#             # ) from e
        
#         try:
#             logger.info(LogMessage.DELETING_OBJECT.value.format(path=s3_path))
            
#             async with await self._get_client() as s3_client:
#                 await s3_client.delete_object(
#                     Bucket=bucket_name,
#                     Key=object_key
#                 )
            
#             logger.info(LogMessage.OBJECT_DELETE_SUCCESS.value.format(path=s3_path))
            
#         except ClientError as e:
#             error_code = e.response['Error']['Code']
#             if error_code == 'NoSuchBucket':
#                 logger.error(S3OperationErrorMessage.BUCKET_NOT_FOUND.value.format(bucket=bucket_name))
#                 # raise
#             elif error_code == 'AccessDenied':
#                 logger.error(S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path))
#                 # raise
#             else:
#                 logger.error(
#                     S3OperationErrorMessage.DELETE_FAILED.value.format(
#                         path=s3_path,
#                         error=error_code
#                     )
#                 )
#                 # raise
#         except (asyncio.TimeoutError, ServerTimeoutError) as e:
#             logger.error(
#                 S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(
#                     path=s3_path,
#                     error=str(e)
#                 )
#             )
#             # raise
#         except Exception as e:
#             logger.error(
#                 S3OperationErrorMessage.DELETE_FAILED.value.format(
#                     path=s3_path,
#                     error=str(e)
#                 )
#             )
#             # raise
    
#     @retry(
#         stop=stop_after_attempt(config.s3_max_retries),
#         wait=wait_exponential(multiplier=1, min=2, max=10),
#         retry=retry_if_exception(_is_retryable_error),
#         before_sleep=before_sleep_log(logger, logging.WARNING)
#     )
#     async def object_exists(self, s3_path: str) -> bool:
#         """
#         Check if object exists in S3.
        
#         Args:
#             s3_path: S3 URI (e.g., 's3://bucket-name/path/to/file.txt')
            
#         Returns:
#             True if object exists, False otherwise
            
#         Raises:
#             ConnectionError: If not connected to S3
#             ValueError: If path format is invalid
#             ClientError: If S3 operation fails (except 404)
#         """
#         self._ensure_connected()
        
#         try:
#             bucket_name, object_key = S3PathParser.parse(s3_path)
#         except ValueError as e:
#             logger.error(S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path))
#             # raise ValueError(
#             #     S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path)
#             # ) from e
        
#         try:
#             logger.info(LogMessage.CHECKING_EXISTENCE.value.format(path=s3_path))
            
#             async with await self._get_client() as s3_client:
#                 await s3_client.head_object(
#                     Bucket=bucket_name,
#                     Key=object_key
#                 )
            
#             logger.info(LogMessage.OBJECT_EXISTS.value.format(path=s3_path))
#             return True
            
#         except ClientError as e:
#             error_code = e.response['Error']['Code']
#             if error_code in ('404', 'NoSuchKey'):
#                 logger.info(LogMessage.OBJECT_NOT_EXISTS.value.format(path=s3_path))
#                 return False
#             elif error_code == 'NoSuchBucket':
#                 logger.error(S3OperationErrorMessage.BUCKET_NOT_FOUND.value.format(bucket=bucket_name))
#                 # raise
#             elif error_code == 'AccessDenied':
#                 logger.error(S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path))
#                 # raise
#             else:
#                 logger.error(
#                     S3OperationErrorMessage.HEAD_FAILED.value.format(
#                         path=s3_path,
#                         error=error_code
#                     )
#                 )
#                 # raise
#         except (asyncio.TimeoutError, ServerTimeoutError) as e:
#             logger.error(
#                 S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(
#                     path=s3_path,
#                     error=str(e)
#                 )
#             )
#             # raise
#         except Exception as e:
#             logger.error(
#                 S3OperationErrorMessage.HEAD_FAILED.value.format(
#                     path=s3_path,
#                     error=str(e)
#                 )
#             )
#             # raise
    
#     @retry(
#         stop=stop_after_attempt(config.s3_max_retries),
#         wait=wait_exponential(multiplier=1, min=2, max=10),
#         retry=retry_if_exception(_is_retryable_error),
#         before_sleep=before_sleep_log(logger, logging.WARNING)
#     )
#     async def get_object_metadata(self, s3_path: str) -> Dict[str, Any]:
#         """
#         Get object metadata from S3.
        
#         Args:
#             s3_path: S3 URI (e.g., 's3://bucket-name/path/to/file.txt')
            
#         Returns:
#             Dictionary containing object metadata
            
#         Raises:
#             ConnectionError: If not connected to S3
#             ValueError: If path format is invalid
#             ClientError: If S3 operation fails
#         """
#         self._ensure_connected()
        
#         try:
#             bucket_name, object_key = S3PathParser.parse(s3_path)
#         except ValueError as e:
#             logger.error(S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path))
#             # raise ValueError(
#             #     S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path)
#             # ) from e
        
#         try:
#             logger.info(f"Getting metadata for: {s3_path}")
            
#             async with await self._get_client() as s3_client:
#                 response = await s3_client.head_object(
#                     Bucket=bucket_name,
#                     Key=object_key
#                 )
            
#             metadata = {
#                 'ContentLength': response.get('ContentLength'),
#                 'ContentType': response.get('ContentType'),
#                 'ETag': response.get('ETag', '').strip('"'),
#                 'LastModified': response.get('LastModified'),
#                 'Metadata': response.get('Metadata', {}),
#                 'StorageClass': response.get('StorageClass', 'STANDARD'),
#                 'VersionId': response.get('VersionId')
#             }
            
#             logger.info(f"Retrieved metadata for: {s3_path}")
#             return metadata
            
#         except ClientError as e:
#             error_code = e.response['Error']['Code']
#             if error_code == 'NoSuchKey':
#                 logger.error(S3OperationErrorMessage.OBJECT_NOT_FOUND.value.format(path=s3_path))
#                 # raise
#             elif error_code == 'NoSuchBucket':
#                 logger.error(S3OperationErrorMessage.BUCKET_NOT_FOUND.value.format(bucket=bucket_name))
#                 # raise
#             elif error_code == 'AccessDenied':
#                 logger.error(S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path))
#                 # raise
#             else:
#                 logger.error(
#                     S3OperationErrorMessage.HEAD_FAILED.value.format(
#                         path=s3_path,
#                         error=error_code
#                     )
#                 )
#                 # raise
#         except (asyncio.TimeoutError, ServerTimeoutError) as e:
#             logger.error(
#                 S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(
#                     path=s3_path,
#                     error=str(e)
#                 )
#             )
#             # raise
#         except Exception as e:
#             logger.error(
#                 S3OperationErrorMessage.HEAD_FAILED.value.format(
#                     path=s3_path,
#                     error=str(e)
#                 )
#             )
#             # raise
    
#     @retry(
#         stop=stop_after_attempt(config.s3_max_retries),
#         wait=wait_exponential(multiplier=1, min=2, max=10),
#         retry=retry_if_exception(_is_retryable_error),
#         before_sleep=before_sleep_log(logger, logging.WARNING)
#     )
#     async def copy_object(
#         self,
#         source_path: str,
#         destination_path: str,
#         metadata: Optional[Dict[str, str]] = None
#     ) -> None:
#         """
#         Copy object within S3.
        
#         Args:
#             source_path: Source S3 URI
#             destination_path: Destination S3 URI
#             metadata: Optional new metadata
            
#         Raises:
#             ConnectionError: If not connected to S3
#             ValueError: If path format is invalid
#             ClientError: If S3 operation fails
#         """
#         self._ensure_connected()
        
#         try:
#             source_bucket, source_key = S3PathParser.parse(source_path)
#         except ValueError as e:
#             logger.error(S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=source_path))
#             # raise ValueError(
#             #     S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=source_path)
#             # ) from e
        
#         try:
#             dest_bucket, dest_key = S3PathParser.parse(destination_path)
#         except ValueError as e:
#             logger.error(S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=destination_path))
#             # raise ValueError(
#             #     S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=destination_path)
#             # ) from e
        
#         try:
#             logger.info(f"Copying from {source_path} to {destination_path}")
            
#             copy_source = {'Bucket': source_bucket, 'Key': source_key}
            
#             copy_kwargs = {
#                 'CopySource': copy_source,
#                 'Bucket': dest_bucket,
#                 'Key': dest_key
#             }
            
#             if metadata:
#                 copy_kwargs['Metadata'] = metadata
#                 copy_kwargs['MetadataDirective'] = 'REPLACE'
            
#             async with await self._get_client() as s3_client:
#                 await s3_client.copy_object(**copy_kwargs)
            
#             logger.info(f"Successfully copied to {destination_path}")
            
#         except ClientError as e:
#             error_code = e.response['Error']['Code']
#             if error_code == 'NoSuchKey':
#                 logger.error(S3OperationErrorMessage.OBJECT_NOT_FOUND.value.format(path=source_path))
#                 # raise
#             elif error_code == 'NoSuchBucket':
#                 logger.error(f"Bucket not found in copy operation")
#                 # raise
#             elif error_code == 'AccessDenied':
#                 logger.error(f"Access denied during copy operation")
#                 # raise
#             else:
#                 logger.error(f"Copy failed: {error_code}")
#                 # raise
#         except (asyncio.TimeoutError, ServerTimeoutError) as e:
#             logger.error(f"Copy operation timed out: {str(e)}")
#             # raise
#         except Exception as e:
#             logger.error(f"Copy failed: {str(e)}")
#             # raise
    
#     @retry(
#         stop=stop_after_attempt(config.s3_max_retries),
#         wait=wait_exponential(multiplier=1, min=2, max=10),
#         retry=retry_if_exception(_is_retryable_error),
#         before_sleep=before_sleep_log(logger, logging.WARNING)
#     )
#     async def get_bucket_location(self, bucket_name: str) -> str:
#         """
#         Get the AWS region of an S3 bucket.
        
#         Args:
#             bucket_name: Name of the S3 bucket
            
#         Returns:
#             AWS region name
            
#         Raises:
#             ConnectionError: If not connected to S3
#             ValueError: If bucket name is invalid
#             ClientError: If operation fails
#         """
#         self._ensure_connected()
        
#         try:
#             S3PathParser.validate_bucket_name(bucket_name)
#         except ValueError as e:
#             logger.error(f"Invalid bucket name: {bucket_name}")
#             # raise
        
#         try:
#             async with await self._get_client() as s3_client:
#                 response = await s3_client.get_bucket_location(
#                     Bucket=bucket_name
#                 )
#                 location = response.get('LocationConstraint')
#                 # LocationConstraint is None for us-east-1
#                 return location if location else 'us-east-1'
                
#         except ClientError as e:
#             error_code = e.response['Error']['Code']
#             if error_code == 'NoSuchBucket':
#                 logger.error(S3OperationErrorMessage.BUCKET_NOT_FOUND.value.format(bucket=bucket_name))
#                 # raise
#             elif error_code == 'AccessDenied':
#                 logger.error(f"Access denied to bucket: {bucket_name}")
#                 # raise
#             else:
#                 logger.error(
#                     ConnectionErrorMessage.S3_CONNECTION_FAILED.value.format(
#                         error=error_code
#                     )
#                 )
#                 # raise
#         except (asyncio.TimeoutError, ServerTimeoutError) as e:
#             logger.error(f"Timeout getting bucket location: {str(e)}")
#             # raise
#         except Exception as e:
#             logger.error(f"Failed to get bucket location: {e}")
#             # raise
    
#     async def disconnect(self) -> None:
#         """
#         Close S3 connection and cleanup resources.
        
#         Raises:
#             Exception: If disconnect fails
#         """
#         try:
#             logger.info("Disconnecting from S3...")
#             self._is_connected = False
#             await self.connection_manager.close()
#             logger.info(LogMessage.CONNECTION_CLOSED.value)
#         except Exception as e:
#             logger.error(f"Error during S3 disconnect: {e}")
#             # raise
    
#     @retry(
#         stop=stop_after_attempt(config.s3_max_retries),
#         wait=wait_exponential(multiplier=1, min=2, max=10),
#         retry=retry_if_exception(_is_retryable_error),
#         before_sleep=before_sleep_log(logger, logging.WARNING)
#     )
#     async def read_object(
#         self,
#         s3_path: str,
#         encoding: Optional[str] = None
#     ) -> str:
#         """
#         Read object from S3 as text.
        
#         Args:
#             s3_path: S3 URI (e.g., 's3://bucket-name/path/to/file.txt')
#             encoding: Text encoding (default: from config)
            
#         Returns:
#             Content of the S3 object as string
            
#         Raises:
#             ConnectionError: If not connected to S3
#             ValueError: If path format or encoding is invalid
#             ClientError: If S3 operation fails
#         """
#         self._ensure_connected()
        
#         encoding = encoding or self.config.default_encoding
        
#         try:
#             S3Validator.validate_encoding(encoding)
#         except ValueError as e:
#             logger.error(S3OperationErrorMessage.INVALID_ENCODING.value.format(encoding=encoding, path=s3_path))
#             # raise ValueError(
#             #     S3OperationErrorMessage.INVALID_ENCODING.value.format(encoding=encoding, path=s3_path)
#             # ) from e
        
#         try:
#             bucket_name, object_key = S3PathParser.parse(s3_path)
#         except ValueError as e:
#             logger.error(S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path))
#             # raise ValueError(
#             #     S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path)
#             # ) from e
        
#         try:
#             logger.info(LogMessage.READING_OBJECT.value.format(path=s3_path))
            
#             async with await self._get_client() as s3_client:
#                 response = await s3_client.get_object(
#                     Bucket=bucket_name,
#                     Key=object_key
#                 )
#                 async with response['Body'] as stream:
#                     content = await stream.read()
            
#             decoded_content = content.decode(encoding)
#             logger.info(
#                 LogMessage.OBJECT_READ_SUCCESS.value.format(
#                     size=len(content),
#                     path=s3_path
#                 )
#             )
#             return decoded_content
            
#         except ClientError as e:
#             error_code = e.response['Error']['Code']
#             if error_code == 'NoSuchKey':
#                 logger.error(
#                     S3OperationErrorMessage.OBJECT_NOT_FOUND.value.format(
#                         path=s3_path
#                     )
#                 )
#                 # raise
#             elif error_code == 'NoSuchBucket':
#                 logger.error(S3OperationErrorMessage.BUCKET_NOT_FOUND.value.format(bucket=bucket_name))
#                 # raise
#             elif error_code == 'AccessDenied':
#                 logger.error(
#                     S3OperationErrorMessage.ACCESS_DENIED.value.format(
#                         path=s3_path
#                     )
#                 )
#                 # raise
#             else:
#                 logger.error(
#                     S3OperationErrorMessage.READ_FAILED.value.format(
#                         path=s3_path,
#                         error=error_code
#                     )
#                 )
#                 # raise
#         except UnicodeDecodeError as e:
#             logger.error(
#                 S3OperationErrorMessage.INVALID_ENCODING.value.format(
#                     encoding=encoding,
#                     path=s3_path
#                 )
#             )
#             # raise ValueError(
#             #     S3OperationErrorMessage.INVALID_ENCODING.value.format(
#             #         encoding=encoding,
#             #         path=s3_path
#             #     )
#             # ) from e
#         except (asyncio.TimeoutError, ServerTimeoutError) as e:
#             logger.error(
#                 S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(
#                     path=s3_path,
#                     error=str(e)
#                 )
#             )
#             # raise
#         except Exception as e:
#             logger.error(
#                 S3OperationErrorMessage.READ_FAILED.value.format(
#                     path=s3_path,
#                     error=str(e)
#                 )
#             )
#             # raise
    
#     @retry(
#         stop=stop_after_attempt(config.s3_max_retries),
#         wait=wait_exponential(multiplier=1, min=2, max=10),
#         retry=retry_if_exception(_is_retryable_error),
#         before_sleep=before_sleep_log(logger, logging.WARNING)
#     )
#     async def read_bytes(self, s3_path: str) -> bytes:
#         """
#         Read object from S3 as bytes.
        
#         Args:
#             s3_path: S3 URI (e.g., 's3://bucket-name/path/to/file.bin')
            
#         Returns:
#             Content of the S3 object as bytes
            
#         Raises:
#             ConnectionError: If not connected to S3
#             ValueError: If path format is invalid
#             ClientError: If S3 operation fails
#         """
#         self._ensure_connected()
        
#         try:
#             bucket_name, object_key = S3PathParser.parse(s3_path)
#         except ValueError as e:
#             logger.error(S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path))
#             # raise ValueError(
#             #     S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path)
#             # ) from e
        
#         try:
#             logger.info(LogMessage.READING_OBJECT.value.format(path=s3_path))
            
#             async with await self._get_client() as s3_client:
#                 response = await s3_client.get_object(
#                     Bucket=bucket_name,
#                     Key=object_key
#                 )
#                 async with response['Body'] as stream:
#                     content = await stream.read()
            
#             logger.info(
#                 LogMessage.OBJECT_READ_SUCCESS.value.format(
#                     size=len(content),
#                     path=s3_path
#                 )
#             )
#             return content
            
#         except ClientError as e:
#             error_code = e.response['Error']['Code']
#             if error_code == 'NoSuchKey':
#                 logger.error(S3OperationErrorMessage.OBJECT_NOT_FOUND.value.format(path=s3_path))
#                 # raise
#             elif error_code == 'NoSuchBucket':
#                 logger.error(S3OperationErrorMessage.BUCKET_NOT_FOUND.value.format(bucket=bucket_name))
#                 # raise
#             elif error_code == 'AccessDenied':
#                 logger.error(S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path))
#                 # raise
#             else:
#                 logger.error(
#                     S3OperationErrorMessage.READ_FAILED.value.format(
#                         path=s3_path,
#                         error=error_code
#                     )
#                 )
#                 # raise
#         except (asyncio.TimeoutError, ServerTimeoutError) as e:
#             logger.error(
#                 S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(
#                     path=s3_path,
#                     error=str(e)
#                 )
#             )
#             # raise
#         except Exception as e:
#             logger.error(
#                 S3OperationErrorMessage.READ_FAILED.value.format(
#                     path=s3_path,
#                     error=str(e)
#                 )
#             )
#             # raise
    
#     @retry(
#         stop=stop_after_attempt(config.s3_max_retries),
#         wait=wait_exponential(multiplier=1, min=2, max=10),
#         retry=retry_if_exception(_is_retryable_error),
#         before_sleep=before_sleep_log(logger, logging.WARNING)
#     )
#     async def write_object(
#         self,
#         s3_path: str,
#         content: str,
#         encoding: Optional[str] = None,
#         metadata: Optional[Dict[str, str]] = None,
#         content_type: Optional[str] = None
#     ) -> None:
#         """
#         Write text content to S3.
        
#         Args:
#             s3_path: S3 URI (e.g., 's3://bucket-name/path/to/file.txt')
#             content: Text content to write
#             encoding: Text encoding (default: from config)
#             metadata: Optional metadata dictionary
#             content_type: Optional content type (e.g., 'text/plain')
            
#         Raises:
#             ConnectionError: If not connected to S3
#             ValueError: If path format, encoding, or content is invalid
#             ClientError: If S3 operation fails
#         """
#         self._ensure_connected()
        
#         encoding = encoding or self.config.default_encoding
        
#         try:
#             S3Validator.validate_encoding(encoding)
#         except ValueError as e:
#             logger.error(S3OperationErrorMessage.INVALID_ENCODING.value.format(encoding=encoding, path=s3_path))
#             # raise ValueError(
#             #     S3OperationErrorMessage.INVALID_ENCODING.value.format(encoding=encoding, path=s3_path)
#             # ) from e
        
#         if not content:
#             logger.error(S3OperationErrorMessage.EMPTY_CONTENT.value.format(path=s3_path))
#             raise ValueError(S3OperationErrorMessage.EMPTY_CONTENT.value.format(path=s3_path))
        
#         try:
#             bucket_name, object_key = S3PathParser.parse(s3_path)
#         except ValueError as e:
#             logger.error(S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path))
#             # raise ValueError(
#             #     S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path)
#             # ) from e
        
#         try:
#             logger.info(LogMessage.WRITING_OBJECT.value.format(path=s3_path))
            
#             put_kwargs = {
#                 'Bucket': bucket_name,
#                 'Key': object_key,
#                 'Body': content.encode(encoding)
#             }
            
#             if metadata:
#                 put_kwargs['Metadata'] = metadata
            
#             if content_type:
#                 put_kwargs['ContentType'] = content_type
            
#             async with await self._get_client() as s3_client:
#                 await s3_client.put_object(**put_kwargs)
            
#             logger.info(
#                 LogMessage.OBJECT_WRITE_SUCCESS.value.format(
#                     size=len(content),
#                     path=s3_path
#                 )
#             )
            
#         except ClientError as e:
#             error_code = e.response['Error']['Code']
#             if error_code == 'NoSuchBucket':
#                 logger.error(S3OperationErrorMessage.BUCKET_NOT_FOUND.value.format(bucket=bucket_name))
#                 # raise
#             elif error_code == 'AccessDenied':
#                 logger.error(S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path))
#                 # raise
#             else:
#                 logger.error(
#                     S3OperationErrorMessage.WRITE_FAILED.value.format(
#                         path=s3_path,
#                         error=error_code
#                     )
#                 )
#                 # raise
#         except UnicodeEncodeError as e:
#             logger.error(
#                 S3OperationErrorMessage.INVALID_ENCODING.value.format(
#                     encoding=encoding,
#                     path=s3_path
#                 )
#             )
#             # raise ValueError(
#             #     S3OperationErrorMessage.INVALID_ENCODING.value.format(
#             #         encoding=encoding,
#             #         path=s3_path
#             #     )
#             # ) from e
#         except (asyncio.TimeoutError, ServerTimeoutError) as e:
#             logger.error(
#                 S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(
#                     path=s3_path,
#                     error=str(e)
#                 )
#             )
#             # raise
#         except Exception as e:
#             logger.error(
#                 S3OperationErrorMessage.WRITE_FAILED.value.format(
#                     path=s3_path,
#                     error=str(e)
#                 )
#             )
#             # raise
    
#     @retry(
#         stop=stop_after_attempt(config.s3_max_retries),
#         wait=wait_exponential(multiplier=1, min=2, max=10),
#         retry=retry_if_exception(_is_retryable_error),
#         before_sleep=before_sleep_log(logger, logging.WARNING)
#     )
#     async def write_bytes(
#         self,
#         s3_path: str,
#         content: bytes,
#         metadata: Optional[Dict[str, str]] = None,
#         content_type: Optional[str] = None
#     ) -> None:
#         """
#         Write binary content to S3.
        
#         Args:
#             s3_path: S3 URI (e.g., 's3://bucket-name/path/to/file.bin')
#             content: Binary content to write
#             metadata: Optional metadata dictionary
#             content_type: Optional content type (e.g., 'application/octet-stream')
            
#         Raises:
#             ConnectionError: If not connected to S3
#             ValueError: If path format or content is invalid
#             ClientError: If S3 operation fails
#         """
#         self._ensure_connected()
        
#         try:
#             S3Validator.validate_content(content)
#         except ValueError as e:
#             logger.error(S3OperationErrorMessage.EMPTY_CONTENT.value.format(path=s3_path))
#             # raise ValueError(S3OperationErrorMessage.EMPTY_CONTENT.value.format(path=s3_path)) from e
        
#         try:
#             bucket_name, object_key = S3PathParser.parse(s3_path)
#         except ValueError as e:
#             logger.error(S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path))
#             # raise ValueError(
#             #     S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path)
#             # ) from e
        
#         try:
#             logger.info(LogMessage.WRITING_OBJECT.value.format(path=s3_path))
            
#             put_kwargs = {
#                 'Bucket': bucket_name,
#                 'Key': object_key,
#                 'Body': content
#             }
            
#             if metadata:
#                 put_kwargs['Metadata'] = metadata
            
#             if content_type:
#                 put_kwargs['ContentType'] = content_type
            
#             async with await self._get_client() as s3_client:
#                 await s3_client.put_object(**put_kwargs)
            
#             logger.info(
#                 LogMessage.OBJECT_WRITE_SUCCESS.value.format(
#                     size=len(content),
#                     path=s3_path
#                 )
#             )
            
#         except ClientError as e:
#             error_code = e.response['Error']['Code']
#             if error_code == 'NoSuchBucket':
#                 logger.error(S3OperationErrorMessage.BUCKET_NOT_FOUND.value.format(bucket=bucket_name))
#                 # raise
#             elif error_code == 'AccessDenied':
#                 logger.error(S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path))
#                 # raise
#             else:
#                 logger.error(
#                     S3OperationErrorMessage.WRITE_FAILED.value.format(
#                         path=s3_path,
#                         error=error_code
#                     )
#                 )
#                 # raise
#         except (asyncio.TimeoutError, ServerTimeoutError) as e:
#             logger.error(
#                 S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(
#                     path=s3_path,
#                     error=str(e)
#                 )
#             )
#             # raise
#         except Exception as e:
#             logger.error(
#                 S3OperationErrorMessage.WRITE_FAILED.value.format(
#                     path=s3_path,
#                     error=str(e)
#                 )
#             )
#             # raise































# # """
# # S3 adapter implementing BaseAWSAdapter.
# # Provides async S3 operations with retry logic and comprehensive error handling.
# # """
# # import asyncio
# # import logging
# # import ssl
# # from typing import Dict, List, Optional, Any
# # from botocore.config import Config
# # from botocore.exceptions import ClientError, BotoCoreError
# # from aiohttp import ClientSSLError, ServerTimeoutError
# # from tenacity import (
# #     retry,
# #     stop_after_attempt,
# #     wait_exponential,
# #     retry_if_exception_type,
# #     before_sleep_log
# # )

# # from .base_connection import BaseAWSAdapter, BaseAWSConnection
# # from .s3_connection import S3ConnectionManager
# # from .s3_config import S3Config
# # from .s3_utils import S3PathParser, S3Validator
# # from errors.error_messages import (
# #     ConnectionErrorMessage,
# #     S3OperationErrorMessage,
# #     ValidationErrorMessage,
# #     LogMessage
# # )

# # logger = logging.getLogger(__name__)


# # class S3Adapter(BaseAWSAdapter):
# #     """
# #     Async S3 adapter implementing BaseAWSAdapter.
# #     Provides comprehensive S3 operations with connection management,
# #     retry logic, and standardized error handling.
# #     """
    
# #     def __init__(self, config: S3Config):
# #         """
# #         Initialize and connect automatically to S3.
        
# #         Raises:
# #             ConnectionError: If connection fails during initialization
# #             ValueError: If config validation fails
# #         """
# #         super().__init__()
# #         self.config = config
# #         self.connection_manager = S3ConnectionManager(config)
# #         self._is_connected = False

# #         logger.info(
# #             f"S3Adapter initialized - Region: {config.region_name}, "
# #             f"Endpoint: {config.endpoint_url or 'AWS S3'}"
# #         )

# #         if not config.verify_ssl:
# #             logger.warning(LogMessage.SSL_VERIFICATION_DISABLED.value)

# #         # Automatically establish connection on creation
# #         try:
# #             asyncio.run(self.connect())
# #         except ConnectionError as e:
# #             logger.error(f"Failed to establish S3 connection during initialization: {e}")
# #             raise
# #         except Exception as e:
# #             logger.error(f"Unexpected error during S3 adapter initialization: {e}")
# #             raise ConnectionError(
# #                 ConnectionErrorMessage.S3_CONNECTION_FAILED.value.format(error=str(e))
# #             ) from e

# #     def __del__(self):
# #         """
# #         Destructor to automatically disconnect from S3 on cleanup.
# #         """
# #         try:
# #             if self._is_connected:
# #                 asyncio.run(self.disconnect())
# #                 logger.info("S3Adapter disconnected successfully during cleanup.")
# #         except RuntimeError as e:
# #             # Event loop might be closed
# #             logger.warning(f"Could not disconnect during cleanup (event loop closed): {e}")
# #         except Exception as e:
# #             logger.warning(f"Error during S3 cleanup: {e}")

    
# #     def _get_boto_config(self) -> Config:
# #         """
# #         Create boto3 configuration object following AWS best practices.
        
# #         Returns:
# #             Configured Config object
            
# #         Raises:
# #             ValueError: If configuration parameters are invalid
# #         """
# #         try:
# #             return Config(
# #                 region_name=self.config.region_name,
# #                 retries={
# #                     'max_attempts': self.config.max_retry_attempts,
# #                     'mode': self.config.retry_mode
# #                 },
# #                 connect_timeout=self.config.connect_timeout,
# #                 read_timeout=self.config.read_timeout,
# #                 max_pool_connections=self.config.max_pool_connections,
# #                 signature_version=self.config.signature_version,
# #                 s3={'addressing_style': self.config.addressing_style}
# #             )
# #         except Exception as e:
# #             logger.error(f"Failed to create boto config: {e}")
# #             raise ValueError(f"Invalid boto configuration: {e}") from e
    
    
# #     async def _get_client(self):
# #         """
# #         Get S3 client with proper configuration.
        
# #         Returns:
# #             Configured S3 client context manager
            
# #         Raises:
# #             ConnectionError: If not connected to S3
# #             RuntimeError: If client creation fails
# #         """
# #         self._ensure_connected()
        
# #         try:
# #             boto_config = self._get_boto_config()
# #             ssl_context = self.config.get_ssl_context()
            
# #             return self.connection_manager.get_session().client(
# #                 's3',
# #                 endpoint_url=self.config.endpoint_url,
# #                 config=boto_config,
# #                 verify=ssl_context,
# #                 use_ssl=self.config.use_ssl
# #             )
# #         except ConnectionError:
# #             raise
# #         except Exception as e:
# #             logger.error(f"Failed to create S3 client: {e}")
# #             raise RuntimeError(f"S3 client creation failed: {e}") from e
    

# #     async def connect(self) -> None:
# #         """
# #         Establish connection to S3.
# #         Validates credentials and tests S3 access.
        
# #         Raises:
# #             ConnectionError: If connection fails
# #             ValueError: If credentials are invalid
# #         """
# #         try:
# #             logger.info(LogMessage.CONNECTING_S3.value)
            
# #             # Establish AWS session
# #             try:
# #                 await self.connection_manager.connect()
# #             except ConnectionError as e:
# #                 logger.error(ConnectionErrorMessage.SESSION_CREATION_FAILED.value.format(error=str(e)))
# #                 raise
# #             except Exception as e:
# #                 logger.error(ConnectionErrorMessage.SESSION_CREATION_FAILED.value.format(error=str(e)))
# #                 raise ConnectionError(
# #                     ConnectionErrorMessage.SESSION_CREATION_FAILED.value.format(error=str(e))
# #                 ) from e
            
# #             # Validate credentials
# #             try:
# #                 await self.connection_manager.validate_connection()
# #             except ConnectionError as e:
# #                 logger.error(ConnectionErrorMessage.CREDENTIAL_VALIDATION_FAILED.value.format(error=str(e)))
# #                 raise
# #             except Exception as e:
# #                 logger.error(ConnectionErrorMessage.CREDENTIAL_VALIDATION_FAILED.value.format(error=str(e)))
# #                 raise ConnectionError(
# #                     ConnectionErrorMessage.CREDENTIAL_VALIDATION_FAILED.value.format(error=str(e))
# #                 ) from e
            
# #             # Set connected flag BEFORE attempting to use the client
# #             self._is_connected = True
            
# #             # Test S3 access by listing buckets
# #             try:
# #                 async with await self._get_client() as s3_client:
# #                     response = await s3_client.list_buckets()
# #                     bucket_count = len(response.get('Buckets', []))
# #                     logger.info(
# #                         LogMessage.S3_CONNECTED.value.format(count=bucket_count)
# #                     )
# #             except ClientError as e:
# #                 self._is_connected = False
# #                 error_code = e.response['Error']['Code']
# #                 if error_code == 'AccessDenied':
# #                     logger.error(ConnectionErrorMessage.S3_ACCESS_DENIED.value.format(error=error_code))
# #                     raise ConnectionError(
# #                         ConnectionErrorMessage.S3_ACCESS_DENIED.value.format(error=error_code)
# #                     ) from e
# #                 else:
# #                     logger.error(ConnectionErrorMessage.S3_CONNECTION_FAILED.value.format(error=error_code))
# #                     raise ConnectionError(
# #                         ConnectionErrorMessage.S3_CONNECTION_FAILED.value.format(error=error_code)
# #                     ) from e
# #             except (asyncio.TimeoutError, ServerTimeoutError) as e:
# #                 self._is_connected = False
# #                 logger.error(ConnectionErrorMessage.NETWORK_TIMEOUT.value.format(error=str(e)))
# #                 raise ConnectionError(
# #                     ConnectionErrorMessage.NETWORK_TIMEOUT.value.format(error=str(e))
# #                 ) from e
# #             except (ssl.SSLError, ClientSSLError) as e:
# #                 self._is_connected = False
# #                 logger.error(ConnectionErrorMessage.SSL_ERROR.value.format(error=str(e)))
# #                 raise ConnectionError(
# #                     ConnectionErrorMessage.SSL_ERROR.value.format(error=str(e))
# #                 ) from e
# #             except Exception as e:
# #                 self._is_connected = False
# #                 logger.error(f"Unexpected error during S3 access test: {e}")
# #                 raise ConnectionError(f"Failed to access S3: {e}") from e
            
# #             logger.info("S3 connection established successfully")
            
# #         except ConnectionError:
# #             self._is_connected = False
# #             raise
# #         except Exception as e:
# #             self._is_connected = False
# #             logger.error(f"Unexpected error during S3 connection: {e}")
# #             raise ConnectionError(f"Failed to connect to S3: {e}") from e

    
# #     @retry(
# #         stop=stop_after_attempt(3),
# #         wait=wait_exponential(multiplier=1, min=2, max=10),
# #         retry=retry_if_exception_type((
# #             ClientError,
# #             BotoCoreError,
# #             asyncio.TimeoutError,
# #             ClientSSLError,
# #             ServerTimeoutError,
# #             ssl.SSLError
# #         )),
# #         before_sleep=before_sleep_log(logger, logging.WARNING)
# #     )
# #     async def list_objects(
# #         self,
# #         s3_path: str,
# #         max_keys: Optional[int] = None,
# #         recursive: bool = True
# #     ) -> List[Dict[str, Any]]:
# #         """
# #         List objects in S3 bucket with prefix.
        
# #         Args:
# #             s3_path: S3 URI prefix (e.g., 's3://bucket-name/folder/')
# #             max_keys: Maximum number of keys to return (default: from config)
# #             recursive: If True, list all objects; if False, use delimiter '/'
            
# #         Returns:
# #             List of object metadata dictionaries
            
# #         Raises:
# #             ConnectionError: If not connected to S3
# #             ValueError: If path format or max_keys is invalid
# #             ClientError: If S3 operation fails
# #         """
# #         self._ensure_connected()
        
# #         max_keys = max_keys or self.config.max_list_objects
        
# #         try:
# #             S3Validator.validate_max_keys(max_keys)
# #         except ValueError as e:
# #             logger.error(ValidationErrorMessage.INVALID_MAX_KEYS.value.format(max_keys=max_keys))
# #             raise ValueError(
# #                 ValidationErrorMessage.INVALID_MAX_KEYS.value.format(max_keys=max_keys)
# #             ) from e
        
# #         try:
# #             bucket_name, prefix = S3PathParser.parse(s3_path)
# #         except ValueError as e:
# #             logger.error(S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path))
# #             raise ValueError(
# #                 S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path)
# #             ) from e
        
# #         try:
# #             logger.info(LogMessage.LISTING_OBJECTS.value.format(path=s3_path))
            
# #             objects = []
            
# #             list_kwargs = {
# #                 'Bucket': bucket_name,
# #                 'Prefix': prefix
# #             }
            
# #             if not recursive:
# #                 list_kwargs['Delimiter'] = '/'
            
# #             async with await self._get_client() as s3_client:
# #                 paginator = s3_client.get_paginator('list_objects_v2')
                
# #                 async for page in paginator.paginate(**list_kwargs):
# #                     if 'Contents' in page:
# #                         for obj in page['Contents']:
# #                             objects.append({
# #                                 'Key': obj['Key'],
# #                                 'Size': obj['Size'],
# #                                 'LastModified': obj['LastModified'],
# #                                 'ETag': obj.get('ETag', '').strip('"'),
# #                                 'StorageClass': obj.get('StorageClass', 'STANDARD')
# #                             })
            
# #             objects.sort(key=lambda x: x['LastModified'], reverse=True)

# #             if max_keys:
# #                 objects = objects[:max_keys]

# #             logger.info(
# #                 LogMessage.OBJECTS_LIST_SUCCESS.value.format(
# #                     count=len(objects),
# #                     path=s3_path
# #                 )
# #             )
# #             return objects
            
# #         except ClientError as e:
# #             error_code = e.response['Error']['Code']
# #             if error_code == 'NoSuchBucket':
# #                 logger.error(S3OperationErrorMessage.BUCKET_NOT_FOUND.value.format(bucket=bucket_name))
# #                 raise ClientError(
# #                     {'Error': {'Code': error_code, 'Message': S3OperationErrorMessage.BUCKET_NOT_FOUND.value.format(bucket=bucket_name)}},
# #                     'list_objects_v2'
# #                 ) from e
# #             elif error_code == 'AccessDenied':
# #                 logger.error(S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path))
# #                 raise
# #             else:
# #                 logger.error(
# #                     S3OperationErrorMessage.LIST_FAILED.value.format(
# #                         path=s3_path,
# #                         error=error_code
# #                     )
# #                 )
# #                 raise
# #         except (asyncio.TimeoutError, ServerTimeoutError) as e:
# #             logger.error(
# #                 S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise
# #         except Exception as e:
# #             logger.error(
# #                 S3OperationErrorMessage.LIST_FAILED.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise

# #     @retry(
# #         stop=stop_after_attempt(3),
# #         wait=wait_exponential(multiplier=1, min=2, max=10),
# #         retry=retry_if_exception_type((
# #             ClientError,
# #             BotoCoreError,
# #             asyncio.TimeoutError,
# #             ClientSSLError,
# #             ServerTimeoutError,
# #             ssl.SSLError
# #         )),
# #         before_sleep=before_sleep_log(logger, logging.WARNING)
# #     )
# #     async def delete_object(self, s3_path: str) -> None:
# #         """
# #         Delete object from S3.
        
# #         Args:
# #             s3_path: S3 URI (e.g., 's3://bucket-name/path/to/file.txt')
            
# #         Raises:
# #             ConnectionError: If not connected to S3
# #             ValueError: If path format is invalid
# #             ClientError: If S3 operation fails
# #         """
# #         self._ensure_connected()
        
# #         try:
# #             bucket_name, object_key = S3PathParser.parse(s3_path)
# #         except ValueError as e:
# #             logger.error(S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path))
# #             raise ValueError(
# #                 S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path)
# #             ) from e
        
# #         try:
# #             logger.info(LogMessage.DELETING_OBJECT.value.format(path=s3_path))
            
# #             async with await self._get_client() as s3_client:
# #                 await s3_client.delete_object(
# #                     Bucket=bucket_name,
# #                     Key=object_key
# #                 )
            
# #             logger.info(LogMessage.OBJECT_DELETE_SUCCESS.value.format(path=s3_path))
            
# #         except ClientError as e:
# #             error_code = e.response['Error']['Code']
# #             if error_code == 'NoSuchBucket':
# #                 logger.error(S3OperationErrorMessage.BUCKET_NOT_FOUND.value.format(bucket=bucket_name))
# #                 raise
# #             elif error_code == 'AccessDenied':
# #                 logger.error(S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path))
# #                 raise
# #             else:
# #                 logger.error(
# #                     S3OperationErrorMessage.DELETE_FAILED.value.format(
# #                         path=s3_path,
# #                         error=error_code
# #                     )
# #                 )
# #                 raise
# #         except (asyncio.TimeoutError, ServerTimeoutError) as e:
# #             logger.error(
# #                 S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise
# #         except Exception as e:
# #             logger.error(
# #                 S3OperationErrorMessage.DELETE_FAILED.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise
    
# #     @retry(
# #         stop=stop_after_attempt(3),
# #         wait=wait_exponential(multiplier=1, min=2, max=10),
# #         retry=retry_if_exception_type((
# #             ClientError,
# #             BotoCoreError,
# #             asyncio.TimeoutError,
# #             ClientSSLError,
# #             ServerTimeoutError,
# #             ssl.SSLError
# #         )),
# #         before_sleep=before_sleep_log(logger, logging.WARNING)
# #     )
# #     async def object_exists(self, s3_path: str) -> bool:
# #         """
# #         Check if object exists in S3.
        
# #         Args:
# #             s3_path: S3 URI (e.g., 's3://bucket-name/path/to/file.txt')
            
# #         Returns:
# #             True if object exists, False otherwise
            
# #         Raises:
# #             ConnectionError: If not connected to S3
# #             ValueError: If path format is invalid
# #             ClientError: If S3 operation fails (except 404)
# #         """
# #         self._ensure_connected()
        
# #         try:
# #             bucket_name, object_key = S3PathParser.parse(s3_path)
# #         except ValueError as e:
# #             logger.error(S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path))
# #             raise ValueError(
# #                 S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path)
# #             ) from e
        
# #         try:
# #             logger.info(LogMessage.CHECKING_EXISTENCE.value.format(path=s3_path))
            
# #             async with await self._get_client() as s3_client:
# #                 await s3_client.head_object(
# #                     Bucket=bucket_name,
# #                     Key=object_key
# #                 )
            
# #             logger.info(LogMessage.OBJECT_EXISTS.value.format(path=s3_path))
# #             return True
            
# #         except ClientError as e:
# #             error_code = e.response['Error']['Code']
# #             if error_code in ('404', 'NoSuchKey'):
# #                 logger.info(LogMessage.OBJECT_NOT_EXISTS.value.format(path=s3_path))
# #                 return False
# #             elif error_code == 'NoSuchBucket':
# #                 logger.error(S3OperationErrorMessage.BUCKET_NOT_FOUND.value.format(bucket=bucket_name))
# #                 raise
# #             elif error_code == 'AccessDenied':
# #                 logger.error(S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path))
# #                 raise
# #             else:
# #                 logger.error(
# #                     S3OperationErrorMessage.HEAD_FAILED.value.format(
# #                         path=s3_path,
# #                         error=error_code
# #                     )
# #                 )
# #                 raise
# #         except (asyncio.TimeoutError, ServerTimeoutError) as e:
# #             logger.error(
# #                 S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise
# #         except Exception as e:
# #             logger.error(
# #                 S3OperationErrorMessage.HEAD_FAILED.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise
    
# #     @retry(
# #         stop=stop_after_attempt(3),
# #         wait=wait_exponential(multiplier=1, min=2, max=10),
# #         retry=retry_if_exception_type((
# #             ClientError,
# #             BotoCoreError,
# #             asyncio.TimeoutError,
# #             ClientSSLError,
# #             ServerTimeoutError,
# #             ssl.SSLError
# #         )),
# #         before_sleep=before_sleep_log(logger, logging.WARNING)
# #     )
# #     async def get_object_metadata(self, s3_path: str) -> Dict[str, Any]:
# #         """
# #         Get object metadata from S3.
        
# #         Args:
# #             s3_path: S3 URI (e.g., 's3://bucket-name/path/to/file.txt')
            
# #         Returns:
# #             Dictionary containing object metadata
            
# #         Raises:
# #             ConnectionError: If not connected to S3
# #             ValueError: If path format is invalid
# #             ClientError: If S3 operation fails
# #         """
# #         self._ensure_connected()
        
# #         try:
# #             bucket_name, object_key = S3PathParser.parse(s3_path)
# #         except ValueError as e:
# #             logger.error(S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path))
# #             raise ValueError(
# #                 S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path)
# #             ) from e
        
# #         try:
# #             logger.info(f"Getting metadata for: {s3_path}")
            
# #             async with await self._get_client() as s3_client:
# #                 response = await s3_client.head_object(
# #                     Bucket=bucket_name,
# #                     Key=object_key
# #                 )
            
# #             metadata = {
# #                 'ContentLength': response.get('ContentLength'),
# #                 'ContentType': response.get('ContentType'),
# #                 'ETag': response.get('ETag', '').strip('"'),
# #                 'LastModified': response.get('LastModified'),
# #                 'Metadata': response.get('Metadata', {}),
# #                 'StorageClass': response.get('StorageClass', 'STANDARD'),
# #                 'VersionId': response.get('VersionId')
# #             }
            
# #             logger.info(f"Retrieved metadata for: {s3_path}")
# #             return metadata
            
# #         except ClientError as e:
# #             error_code = e.response['Error']['Code']
# #             if error_code == 'NoSuchKey':
# #                 logger.error(S3OperationErrorMessage.OBJECT_NOT_FOUND.value.format(path=s3_path))
# #                 raise
# #             elif error_code == 'NoSuchBucket':
# #                 logger.error(S3OperationErrorMessage.BUCKET_NOT_FOUND.value.format(bucket=bucket_name))
# #                 raise
# #             elif error_code == 'AccessDenied':
# #                 logger.error(S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path))
# #                 raise
# #             else:
# #                 logger.error(
# #                     S3OperationErrorMessage.HEAD_FAILED.value.format(
# #                         path=s3_path,
# #                         error=error_code
# #                     )
# #                 )
# #                 raise
# #         except (asyncio.TimeoutError, ServerTimeoutError) as e:
# #             logger.error(
# #                 S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise
# #         except Exception as e:
# #             logger.error(
# #                 S3OperationErrorMessage.HEAD_FAILED.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise
    
# #     @retry(
# #         stop=stop_after_attempt(3),
# #         wait=wait_exponential(multiplier=1, min=2, max=10),
# #         retry=retry_if_exception_type((
# #             ClientError,
# #             BotoCoreError,
# #             asyncio.TimeoutError,
# #             ClientSSLError,
# #             ServerTimeoutError,
# #             ssl.SSLError
# #         )),
# #         before_sleep=before_sleep_log(logger, logging.WARNING)
# #     )
# #     async def copy_object(
# #         self,
# #         source_path: str,
# #         destination_path: str,
# #         metadata: Optional[Dict[str, str]] = None
# #     ) -> None:
# #         """
# #         Copy object within S3.
        
# #         Args:
# #             source_path: Source S3 URI
# #             destination_path: Destination S3 URI
# #             metadata: Optional new metadata
            
# #         Raises:
# #             ConnectionError: If not connected to S3
# #             ValueError: If path format is invalid
# #             ClientError: If S3 operation fails
# #         """
# #         self._ensure_connected()
        
# #         try:
# #             source_bucket, source_key = S3PathParser.parse(source_path)
# #         except ValueError as e:
# #             logger.error(S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=source_path))
# #             raise ValueError(
# #                 S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=source_path)
# #             ) from e
        
# #         try:
# #             dest_bucket, dest_key = S3PathParser.parse(destination_path)
# #         except ValueError as e:
# #             logger.error(S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=destination_path))
# #             raise ValueError(
# #                 S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=destination_path)
# #             ) from e
        
# #         try:
# #             logger.info(f"Copying from {source_path} to {destination_path}")
            
# #             copy_source = {'Bucket': source_bucket, 'Key': source_key}
            
# #             copy_kwargs = {
# #                 'CopySource': copy_source,
# #                 'Bucket': dest_bucket,
# #                 'Key': dest_key
# #             }
            
# #             if metadata:
# #                 copy_kwargs['Metadata'] = metadata
# #                 copy_kwargs['MetadataDirective'] = 'REPLACE'
            
# #             async with await self._get_client() as s3_client:
# #                 await s3_client.copy_object(**copy_kwargs)
            
# #             logger.info(f"Successfully copied to {destination_path}")
            
# #         except ClientError as e:
# #             error_code = e.response['Error']['Code']
# #             if error_code == 'NoSuchKey':
# #                 logger.error(S3OperationErrorMessage.OBJECT_NOT_FOUND.value.format(path=source_path))
# #                 raise
# #             elif error_code == 'NoSuchBucket':
# #                 logger.error(f"Bucket not found in copy operation")
# #                 raise
# #             elif error_code == 'AccessDenied':
# #                 logger.error(f"Access denied during copy operation")
# #                 raise
# #             else:
# #                 logger.error(f"Copy failed: {error_code}")
# #                 raise
# #         except (asyncio.TimeoutError, ServerTimeoutError) as e:
# #             logger.error(f"Copy operation timed out: {str(e)}")
# #             raise
# #         except Exception as e:
# #             logger.error(f"Copy failed: {str(e)}")
# #             raise
    
# #     @retry(
# #         stop=stop_after_attempt(3),
# #         wait=wait_exponential(multiplier=1, min=2, max=10),
# #         retry=retry_if_exception_type((
# #             ClientError,
# #             BotoCoreError,
# #             asyncio.TimeoutError,
# #             ClientSSLError,
# #             ServerTimeoutError,
# #             ssl.SSLError
# #         )),
# #         before_sleep=before_sleep_log(logger, logging.WARNING)
# #     )
# #     async def get_bucket_location(self, bucket_name: str) -> str:
# #         """
# #         Get the AWS region of an S3 bucket.
        
# #         Args:
# #             bucket_name: Name of the S3 bucket
            
# #         Returns:
# #             AWS region name
            
# #         Raises:
# #             ConnectionError: If not connected to S3
# #             ValueError: If bucket name is invalid
# #             ClientError: If operation fails
# #         """
# #         self._ensure_connected()
        
# #         try:
# #             S3PathParser.validate_bucket_name(bucket_name)
# #         except ValueError as e:
# #             logger.error(f"Invalid bucket name: {bucket_name}")
# #             raise
        
# #         try:
# #             async with await self._get_client() as s3_client:
# #                 response = await s3_client.get_bucket_location(
# #                     Bucket=bucket_name
# #                 )
# #                 location = response.get('LocationConstraint')
# #                 # LocationConstraint is None for us-east-1
# #                 return location if location else 'us-east-1'
                
# #         except ClientError as e:
# #             error_code = e.response['Error']['Code']
# #             if error_code == 'NoSuchBucket':
# #                 logger.error(S3OperationErrorMessage.BUCKET_NOT_FOUND.value.format(bucket=bucket_name))
# #                 raise
# #             elif error_code == 'AccessDenied':
# #                 logger.error(f"Access denied to bucket: {bucket_name}")
# #                 raise
# #             else:
# #                 logger.error(
# #                     ConnectionErrorMessage.S3_CONNECTION_FAILED.value.format(
# #                         error=error_code
# #                     )
# #                 )
# #                 raise
# #         except (asyncio.TimeoutError, ServerTimeoutError) as e:
# #             logger.error(f"Timeout getting bucket location: {str(e)}")
# #             raise
# #         except Exception as e:
# #             logger.error(f"Failed to get bucket location: {e}")
# #             raise
    
# #     async def disconnect(self) -> None:
# #         """
# #         Close S3 connection and cleanup resources.
        
# #         Raises:
# #             Exception: If disconnect fails
# #         """
# #         try:
# #             logger.info("Disconnecting from S3...")
# #             self._is_connected = False
# #             await self.connection_manager.close()
# #             logger.info(LogMessage.CONNECTION_CLOSED.value)
# #         except Exception as e:
# #             logger.error(f"Error during S3 disconnect: {e}")
# #             raise
    
# #     @retry(
# #         stop=stop_after_attempt(3),
# #         wait=wait_exponential(multiplier=1, min=2, max=10),
# #         retry=retry_if_exception_type((
# #             ClientError,
# #             BotoCoreError,
# #             asyncio.TimeoutError,
# #             ClientSSLError,
# #             ServerTimeoutError,
# #             ssl.SSLError
# #         )),
# #         before_sleep=before_sleep_log(logger, logging.WARNING)
# #     )
# #     async def read_object(
# #         self,
# #         s3_path: str,
# #         encoding: Optional[str] = None
# #     ) -> str:
# #         """
# #         Read object from S3 as text.
        
# #         Args:
# #             s3_path: S3 URI (e.g., 's3://bucket-name/path/to/file.txt')
# #             encoding: Text encoding (default: from config)
            
# #         Returns:
# #             Content of the S3 object as string
            
# #         Raises:
# #             ConnectionError: If not connected to S3
# #             ValueError: If path format or encoding is invalid
# #             ClientError: If S3 operation fails
# #         """
# #         self._ensure_connected()
        
# #         encoding = encoding or self.config.default_encoding
        
# #         try:
# #             S3Validator.validate_encoding(encoding)
# #         except ValueError as e:
# #             logger.error(S3OperationErrorMessage.INVALID_ENCODING.value.format(encoding=encoding, path=s3_path))
# #             raise ValueError(
# #                 S3OperationErrorMessage.INVALID_ENCODING.value.format(encoding=encoding, path=s3_path)
# #             ) from e
        
# #         try:
# #             bucket_name, object_key = S3PathParser.parse(s3_path)
# #         except ValueError as e:
# #             logger.error(S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path))
# #             raise ValueError(
# #                 S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path)
# #             ) from e
        
# #         try:
# #             logger.info(LogMessage.READING_OBJECT.value.format(path=s3_path))
            
# #             async with await self._get_client() as s3_client:
# #                 response = await s3_client.get_object(
# #                     Bucket=bucket_name,
# #                     Key=object_key
# #                 )
# #                 async with response['Body'] as stream:
# #                     content = await stream.read()
            
# #             decoded_content = content.decode(encoding)
# #             logger.info(
# #                 LogMessage.OBJECT_READ_SUCCESS.value.format(
# #                     size=len(content),
# #                     path=s3_path
# #                 )
# #             )
# #             return decoded_content
            
# #         except ClientError as e:
# #             error_code = e.response['Error']['Code']
# #             if error_code == 'NoSuchKey':
# #                 logger.error(
# #                     S3OperationErrorMessage.OBJECT_NOT_FOUND.value.format(
# #                         path=s3_path
# #                     )
# #                 )
# #                 raise
# #             elif error_code == 'NoSuchBucket':
# #                 logger.error(S3OperationErrorMessage.BUCKET_NOT_FOUND.value.format(bucket=bucket_name))
# #                 raise
# #             elif error_code == 'AccessDenied':
# #                 logger.error(
# #                     S3OperationErrorMessage.ACCESS_DENIED.value.format(
# #                         path=s3_path
# #                     )
# #                 )
# #                 raise
# #             else:
# #                 logger.error(
# #                     S3OperationErrorMessage.READ_FAILED.value.format(
# #                         path=s3_path,
# #                         error=error_code
# #                     )
# #                 )
# #                 raise
# #         except UnicodeDecodeError as e:
# #             logger.error(
# #                 S3OperationErrorMessage.INVALID_ENCODING.value.format(
# #                     encoding=encoding,
# #                     path=s3_path
# #                 )
# #             )
# #             raise ValueError(
# #                 S3OperationErrorMessage.INVALID_ENCODING.value.format(
# #                     encoding=encoding,
# #                     path=s3_path
# #                 )
# #             ) from e
# #         except (asyncio.TimeoutError, ServerTimeoutError) as e:
# #             logger.error(
# #                 S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise
# #         except Exception as e:
# #             logger.error(
# #                 S3OperationErrorMessage.READ_FAILED.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise
    
# #     @retry(
# #         stop=stop_after_attempt(3),
# #         wait=wait_exponential(multiplier=1, min=2, max=10),
# #         retry=retry_if_exception_type((
# #             ClientError,
# #             BotoCoreError,
# #             asyncio.TimeoutError,
# #             ClientSSLError,
# #             ServerTimeoutError,
# #             ssl.SSLError
# #         )),
# #         before_sleep=before_sleep_log(logger, logging.WARNING)
# #     )
# #     async def read_bytes(self, s3_path: str) -> bytes:
# #         """
# #         Read object from S3 as bytes.
        
# #         Args:
# #             s3_path: S3 URI (e.g., 's3://bucket-name/path/to/file.bin')
            
# #         Returns:
# #             Content of the S3 object as bytes
            
# #         Raises:
# #             ConnectionError: If not connected to S3
# #             ValueError: If path format is invalid
# #             ClientError: If S3 operation fails
# #         """
# #         self._ensure_connected()
        
# #         try:
# #             bucket_name, object_key = S3PathParser.parse(s3_path)
# #         except ValueError as e:
# #             logger.error(S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path))
# #             raise ValueError(
# #                 S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path)
# #             ) from e
        
# #         try:
# #             logger.info(LogMessage.READING_OBJECT.value.format(path=s3_path))
            
# #             async with await self._get_client() as s3_client:
# #                 response = await s3_client.get_object(
# #                     Bucket=bucket_name,
# #                     Key=object_key
# #                 )
# #                 async with response['Body'] as stream:
# #                     content = await stream.read()
            
# #             logger.info(
# #                 LogMessage.OBJECT_READ_SUCCESS.value.format(
# #                     size=len(content),
# #                     path=s3_path
# #                 )
# #             )
# #             return content
            
# #         except ClientError as e:
# #             error_code = e.response['Error']['Code']
# #             if error_code == 'NoSuchKey':
# #                 logger.error(S3OperationErrorMessage.OBJECT_NOT_FOUND.value.format(path=s3_path))
# #                 raise
# #             elif error_code == 'NoSuchBucket':
# #                 logger.error(S3OperationErrorMessage.BUCKET_NOT_FOUND.value.format(bucket=bucket_name))
# #                 raise
# #             elif error_code == 'AccessDenied':
# #                 logger.error(S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path))
# #                 raise
# #             else:
# #                 logger.error(
# #                     S3OperationErrorMessage.READ_FAILED.value.format(
# #                         path=s3_path,
# #                         error=error_code
# #                     )
# #                 )
# #                 raise
# #         except (asyncio.TimeoutError, ServerTimeoutError) as e:
# #             logger.error(
# #                 S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise
# #         except Exception as e:
# #             logger.error(
# #                 S3OperationErrorMessage.READ_FAILED.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise
    
# #     @retry(
# #         stop=stop_after_attempt(3),
# #         wait=wait_exponential(multiplier=1, min=2, max=10),
# #         retry=retry_if_exception_type((
# #             ClientError,
# #             BotoCoreError,
# #             asyncio.TimeoutError,
# #             ClientSSLError,
# #             ServerTimeoutError,
# #             ssl.SSLError
# #         )),
# #         before_sleep=before_sleep_log(logger, logging.WARNING)
# #     )
# #     async def write_object(
# #         self,
# #         s3_path: str,
# #         content: str,
# #         encoding: Optional[str] = None,
# #         metadata: Optional[Dict[str, str]] = None,
# #         content_type: Optional[str] = None
# #     ) -> None:
# #         """
# #         Write text content to S3.
        
# #         Args:
# #             s3_path: S3 URI (e.g., 's3://bucket-name/path/to/file.txt')
# #             content: Text content to write
# #             encoding: Text encoding (default: from config)
# #             metadata: Optional metadata dictionary
# #             content_type: Optional content type (e.g., 'text/plain')
            
# #         Raises:
# #             ConnectionError: If not connected to S3
# #             ValueError: If path format, encoding, or content is invalid
# #             ClientError: If S3 operation fails
# #         """
# #         self._ensure_connected()
        
# #         encoding = encoding or self.config.default_encoding
        
# #         try:
# #             S3Validator.validate_encoding(encoding)
# #         except ValueError as e:
# #             logger.error(S3OperationErrorMessage.INVALID_ENCODING.value.format(encoding=encoding, path=s3_path))
# #             raise ValueError(
# #                 S3OperationErrorMessage.INVALID_ENCODING.value.format(encoding=encoding, path=s3_path)
# #             ) from e
        
# #         if not content:
# #             logger.error(S3OperationErrorMessage.EMPTY_CONTENT.value.format(path=s3_path))
# #             raise ValueError(S3OperationErrorMessage.EMPTY_CONTENT.value.format(path=s3_path))
        
# #         try:
# #             bucket_name, object_key = S3PathParser.parse(s3_path)
# #         except ValueError as e:
# #             logger.error(S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path))
# #             raise ValueError(
# #                 S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path)
# #             ) from e
        
# #         try:
# #             logger.info(LogMessage.WRITING_OBJECT.value.format(path=s3_path))
            
# #             put_kwargs = {
# #                 'Bucket': bucket_name,
# #                 'Key': object_key,
# #                 'Body': content.encode(encoding)
# #             }
            
# #             if metadata:
# #                 put_kwargs['Metadata'] = metadata
            
# #             if content_type:
# #                 put_kwargs['ContentType'] = content_type
            
# #             async with await self._get_client() as s3_client:
# #                 await s3_client.put_object(**put_kwargs)
            
# #             logger.info(
# #                 LogMessage.OBJECT_WRITE_SUCCESS.value.format(
# #                     size=len(content),
# #                     path=s3_path
# #                 )
# #             )
            
# #         except ClientError as e:
# #             error_code = e.response['Error']['Code']
# #             if error_code == 'NoSuchBucket':
# #                 logger.error(S3OperationErrorMessage.BUCKET_NOT_FOUND.value.format(bucket=bucket_name))
# #                 raise
# #             elif error_code == 'AccessDenied':
# #                 logger.error(S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path))
# #                 raise
# #             else:
# #                 logger.error(
# #                     S3OperationErrorMessage.WRITE_FAILED.value.format(
# #                         path=s3_path,
# #                         error=error_code
# #                     )
# #                 )
# #                 raise
# #         except UnicodeEncodeError as e:
# #             logger.error(
# #                 S3OperationErrorMessage.INVALID_ENCODING.value.format(
# #                     encoding=encoding,
# #                     path=s3_path
# #                 )
# #             )
# #             raise ValueError(
# #                 S3OperationErrorMessage.INVALID_ENCODING.value.format(
# #                     encoding=encoding,
# #                     path=s3_path
# #                 )
# #             ) from e
# #         except (asyncio.TimeoutError, ServerTimeoutError) as e:
# #             logger.error(
# #                 S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise
# #         except Exception as e:
# #             logger.error(
# #                 S3OperationErrorMessage.WRITE_FAILED.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise
    
# #     @retry(
# #         stop=stop_after_attempt(3),
# #         wait=wait_exponential(multiplier=1, min=2, max=10),
# #         retry=retry_if_exception_type((
# #             ClientError,
# #             BotoCoreError,
# #             asyncio.TimeoutError,
# #             ClientSSLError,
# #             ServerTimeoutError,
# #             ssl.SSLError
# #         )),
# #         before_sleep=before_sleep_log(logger, logging.WARNING)
# #     )
# #     async def write_bytes(
# #         self,
# #         s3_path: str,
# #         content: bytes,
# #         metadata: Optional[Dict[str, str]] = None,
# #         content_type: Optional[str] = None
# #     ) -> None:
# #         """
# #         Write binary content to S3.
        
# #         Args:
# #             s3_path: S3 URI (e.g., 's3://bucket-name/path/to/file.bin')
# #             content: Binary content to write
# #             metadata: Optional metadata dictionary
# #             content_type: Optional content type (e.g., 'application/octet-stream')
            
# #         Raises:
# #             ConnectionError: If not connected to S3
# #             ValueError: If path format or content is invalid
# #             ClientError: If S3 operation fails
# #         """
# #         self._ensure_connected()
        
# #         try:
# #             S3Validator.validate_content(content)
# #         except ValueError as e:
# #             logger.error(S3OperationErrorMessage.EMPTY_CONTENT.value.format(path=s3_path))
# #             raise ValueError(S3OperationErrorMessage.EMPTY_CONTENT.value.format(path=s3_path)) from e
        
# #         try:
# #             bucket_name, object_key = S3PathParser.parse(s3_path)
# #         except ValueError as e:
# #             logger.error(S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path))
# #             raise ValueError(
# #                 S3OperationErrorMessage.INVALID_S3_PATH.value.format(path=s3_path)
# #             ) from e
        
# #         try:
# #             logger.info(LogMessage.WRITING_OBJECT.value.format(path=s3_path))
            
# #             put_kwargs = {
# #                 'Bucket': bucket_name,
# #                 'Key': object_key,
# #                 'Body': content
# #             }
            
# #             if metadata:
# #                 put_kwargs['Metadata'] = metadata
            
# #             if content_type:
# #                 put_kwargs['ContentType'] = content_type
            
# #             async with await self._get_client() as s3_client:
# #                 await s3_client.put_object(**put_kwargs)
            
# #             logger.info(
# #                 LogMessage.OBJECT_WRITE_SUCCESS.value.format(
# #                     size=len(content),
# #                     path=s3_path
# #                 )
# #             )
            
# #         except ClientError as e:
# #             error_code = e.response['Error']['Code']
# #             if error_code == 'NoSuchBucket':
# #                 logger.error(S3OperationErrorMessage.BUCKET_NOT_FOUND.value.format(bucket=bucket_name))
# #                 raise
# #             elif error_code == 'AccessDenied':
# #                 logger.error(S3OperationErrorMessage.ACCESS_DENIED.value.format(path=s3_path))
# #                 raise
# #             else:
# #                 logger.error(
# #                     S3OperationErrorMessage.WRITE_FAILED.value.format(
# #                         path=s3_path,
# #                         error=error_code
# #                     )
# #                 )
# #                 raise
# #         except (asyncio.TimeoutError, ServerTimeoutError) as e:
# #             logger.error(
# #                 S3OperationErrorMessage.OPERATION_TIMEOUT.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise
# #         except Exception as e:
# #             logger.error(
# #                 S3OperationErrorMessage.WRITE_FAILED.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise






















# # """
# # S3 adapter implementing BaseAWSAdapter.
# # Provides async S3 operations with retry logic and error handling.
# # """
# # import asyncio
# # import logging
# # import ssl
# # from typing import Dict, List, Optional, Any
# # from botocore.config import Config
# # from botocore.exceptions import ClientError, BotoCoreError
# # from aiohttp import ClientSSLError, ServerTimeoutError
# # from tenacity import (
# #     retry,
# #     stop_after_attempt,
# #     wait_exponential,
# #     retry_if_exception_type,
# #     before_sleep_log
# # )

# # from .base_connection import BaseAWSAdapter, BaseAWSConnection
# # from .s3_connection import S3ConnectionManager
# # from .s3_config import S3Config
# # from .s3_utils import S3PathParser, S3Validator
# # from errors.error_messages import (
# #     ConnectionErrorMessage,
# #     S3OperationErrorMessage,
# #     LogMessage
# # )

# # logger = logging.getLogger(__name__)


# # class S3Adapter(BaseAWSAdapter):
# #     """
# #     Async S3 adapter implementing BaseAWSAdapter.
# #     Provides comprehensive S3 operations with connection management,
# #     retry logic, and standardized error handling.
# #     """
    
# #     def __init__(self, config: S3Config):
# #         """
# #         Initialize and connect automatically to S3.
# #         """
# #         super().__init__()
# #         self.config = config
# #         self.connection_manager = S3ConnectionManager(config)
# #         self._is_connected = False

# #         logger.info(
# #             f"S3Adapter initialized - Region: {config.region_name}, "
# #             f"Endpoint: {config.endpoint_url or 'AWS S3'}"
# #         )

# #         if not config.verify_ssl:
# #             logger.warning(LogMessage.SSL_VERIFICATION_DISABLED.value)

# #         # 🔹 Automatically establish connection on creation
# #         try:
# #             asyncio.run(self.connect())
# #         except Exception as e:
# #             logger.error(f"Failed to establish S3 connection during initialization: {e}")
# #             raise

# #     def __del__(self):
# #         """
# #         Destructor to automatically disconnect from S3 on cleanup.
# #         """
# #         try:
# #             if self._is_connected:
# #                 asyncio.run(self.disconnect())
# #                 logger.info("S3Adapter disconnected successfully during cleanup.")
# #         except Exception as e:
# #             logger.warning(f"Error during S3 cleanup: {e}")

    
# #     def _get_boto_config(self) -> Config:
# #         """
# #         Create boto3 configuration object following AWS best practices.
        
# #         Returns:
# #             Configured Config object
# #         """
# #         return Config(
# #             region_name=self.config.region_name,
# #             retries={
# #                 'max_attempts': self.config.max_retry_attempts,
# #                 'mode': self.config.retry_mode
# #             },
# #             connect_timeout=self.config.connect_timeout,
# #             read_timeout=self.config.read_timeout,
# #             max_pool_connections=self.config.max_pool_connections,
# #             signature_version=self.config.signature_version,
# #             s3={'addressing_style': self.config.addressing_style}
# #         )
    
    
# #     async def _get_client(self):
# #         """
# #         Get S3 client with proper configuration.
        
# #         Returns:
# #             Configured S3 client context manager
# #         """
# #         self._ensure_connected()
        
# #         boto_config = self._get_boto_config()
# #         ssl_context = self.config.get_ssl_context()
        
# #         return self.connection_manager.get_session().client(
# #             's3',
# #             endpoint_url=self.config.endpoint_url,
# #             config=boto_config,
# #             verify=ssl_context,
# #             use_ssl=self.config.use_ssl
# #         )
    

# #     async def connect(self) -> None:
# #         """
# #         Establish connection to S3.
# #         Validates credentials and tests S3 access.
        
# #         Raises:
# #             ConnectionError: If connection fails
# #         """
# #         try:
# #             logger.info(LogMessage.CONNECTING_S3.value)
            
# #             # Establish AWS session
# #             await self.connection_manager.connect()
            
# #             # Validate credentials
# #             await self.connection_manager.validate_connection()
            
# #             # Set connected flag BEFORE attempting to use the client
# #             self._is_connected = True
            
# #             # Test S3 access by listing buckets
# #             try:
# #                 async with await self._get_client() as s3_client:
# #                     response = await s3_client.list_buckets()
# #                     bucket_count = len(response.get('Buckets', []))
# #                     logger.info(
# #                         LogMessage.S3_CONNECTED.value.format(count=bucket_count)
# #                     )
# #             except Exception as e:
# #                 # If S3 access fails, reset the connected flag
# #                 self._is_connected = False
# #                 raise
            
# #             logger.info("S3 connection established successfully")
            
# #         except ConnectionError:
# #             self._is_connected = False
# #             raise
# #         except Exception as e:
# #             self._is_connected = False
# #             logger.error(f"Unexpected error during S3 connection: {e}")
# #             raise ConnectionError(f"Failed to connect to S3: {e}") from e

    
# #     @retry(
# #         stop=stop_after_attempt(3),
# #         wait=wait_exponential(multiplier=1, min=2, max=10),
# #         retry=retry_if_exception_type((
# #             ClientError,
# #             BotoCoreError,
# #             asyncio.TimeoutError,
# #             ClientSSLError,
# #             ServerTimeoutError,
# #             ssl.SSLError
# #         )),
# #         before_sleep=before_sleep_log(logger, logging.WARNING)
# #     )
# #     async def list_objects(
# #         self,
# #         s3_path: str,
# #         max_keys: Optional[int] = None,
# #         recursive: bool = True
# #     ) -> List[Dict[str, Any]]:
# #         """
# #         List objects in S3 bucket with prefix.
        
# #         Args:
# #             s3_path: S3 URI prefix (e.g., 's3://bucket-name/folder/')
# #             max_keys: Maximum number of keys to return (default: from config)
# #             recursive: If True, list all objects; if False, use delimiter '/'
            
# #         Returns:
# #             List of object metadata dictionaries
            
# #         Raises:
# #             ValueError: If path format is invalid
# #             ClientError: If S3 operation fails
# #         """
# #         max_keys = max_keys or self.config.max_list_objects
# #         S3Validator.validate_max_keys(max_keys)
        
# #         try:
# #             bucket_name, prefix = S3PathParser.parse(s3_path)
# #             logger.info(LogMessage.LISTING_OBJECTS.value.format(path=s3_path))
            
# #             objects = []
            
# #             list_kwargs = {
# #                 'Bucket': bucket_name,
# #                 'Prefix': prefix
# #                 # ,'PaginationConfig': {'MaxItems': max_keys}
# #             }
            
# #             if not recursive:
# #                 list_kwargs['Delimiter'] = '/'
            
# #             async with await self._get_client() as s3_client:
# #                 paginator = s3_client.get_paginator('list_objects_v2')
                
# #                 async for page in paginator.paginate(**list_kwargs):
# #                     if 'Contents' in page:
# #                         for obj in page['Contents']:
# #                             objects.append({
# #                                 'Key': obj['Key'],
# #                                 'Size': obj['Size'],
# #                                 'LastModified': obj['LastModified'],
# #                                 'ETag': obj.get('ETag', '').strip('"'),
# #                                 'StorageClass': obj.get('StorageClass', 'STANDARD')
# #                             })
            
# #             objects.sort(key=lambda x: x['LastModified'], reverse=True)

# #             if max_keys:
# #                 objects = objects[:max_keys]

# #             logger.info(
# #                 LogMessage.OBJECTS_LIST_SUCCESS.value.format(
# #                     count=len(objects),
# #                     path=s3_path
# #                 )
# #             )
# #             return objects
            
# #         except ClientError as e:
# #             error_code = e.response['Error']['Code']
# #             logger.error(
# #                 S3OperationErrorMessage.LIST_FAILED.value.format(
# #                     path=s3_path,
# #                     error=error_code
# #                 )
# #             )
# #             raise
# #         except Exception as e:
# #             logger.error(
# #                 S3OperationErrorMessage.LIST_FAILED.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise

# #     @retry(
# #         stop=stop_after_attempt(3),
# #         wait=wait_exponential(multiplier=1, min=2, max=10),
# #         retry=retry_if_exception_type((
# #             ClientError,
# #             BotoCoreError,
# #             asyncio.TimeoutError,
# #             ClientSSLError,
# #             ServerTimeoutError,
# #             ssl.SSLError
# #         )),
# #         before_sleep=before_sleep_log(logger, logging.WARNING)
# #     )
# #     async def delete_object(self, s3_path: str) -> None:
# #         """
# #         Delete object from S3.
        
# #         Args:
# #             s3_path: S3 URI (e.g., 's3://bucket-name/path/to/file.txt')
            
# #         Raises:
# #             ValueError: If path format is invalid
# #             ClientError: If S3 operation fails
# #         """
# #         try:
# #             bucket_name, object_key = S3PathParser.parse(s3_path)
# #             logger.info(LogMessage.DELETING_OBJECT.value.format(path=s3_path))
            
# #             async with await self._get_client() as s3_client:
# #                 await s3_client.delete_object(
# #                     Bucket=bucket_name,
# #                     Key=object_key
# #                 )
            
# #             logger.info(LogMessage.OBJECT_DELETE_SUCCESS.value.format(path=s3_path))
            
# #         except ClientError as e:
# #             error_code = e.response['Error']['Code']
# #             logger.error(
# #                 S3OperationErrorMessage.DELETE_FAILED.value.format(
# #                     path=s3_path,
# #                     error=error_code
# #                 )
# #             )
# #             raise
# #         except Exception as e:
# #             logger.error(
# #                 S3OperationErrorMessage.DELETE_FAILED.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise
    
# #     @retry(
# #         stop=stop_after_attempt(3),
# #         wait=wait_exponential(multiplier=1, min=2, max=10),
# #         retry=retry_if_exception_type((
# #             ClientError,
# #             BotoCoreError,
# #             asyncio.TimeoutError,
# #             ClientSSLError,
# #             ServerTimeoutError,
# #             ssl.SSLError
# #         )),
# #         before_sleep=before_sleep_log(logger, logging.WARNING)
# #     )
# #     async def object_exists(self, s3_path: str) -> bool:
# #         """
# #         Check if object exists in S3.
        
# #         Args:
# #             s3_path: S3 URI (e.g., 's3://bucket-name/path/to/file.txt')
            
# #         Returns:
# #             True if object exists, False otherwise
            
# #         Raises:
# #             ValueError: If path format is invalid
# #             ClientError: If S3 operation fails (except 404)
# #         """
# #         try:
# #             bucket_name, object_key = S3PathParser.parse(s3_path)
# #             logger.info(LogMessage.CHECKING_EXISTENCE.value.format(path=s3_path))
            
# #             async with await self._get_client() as s3_client:
# #                 await s3_client.head_object(
# #                     Bucket=bucket_name,
# #                     Key=object_key
# #                 )
            
# #             logger.info(LogMessage.OBJECT_EXISTS.value.format(path=s3_path))
# #             return True
            
# #         except ClientError as e:
# #             error_code = e.response['Error']['Code']
# #             if error_code == '404':
# #                 logger.info(LogMessage.OBJECT_NOT_EXISTS.value.format(path=s3_path))
# #                 return False
# #             logger.error(
# #                 S3OperationErrorMessage.HEAD_FAILED.value.format(
# #                     path=s3_path,
# #                     error=error_code
# #                 )
# #             )
# #             raise
# #         except Exception as e:
# #             logger.error(
# #                 S3OperationErrorMessage.HEAD_FAILED.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise
    
# #     @retry(
# #         stop=stop_after_attempt(3),
# #         wait=wait_exponential(multiplier=1, min=2, max=10),
# #         retry=retry_if_exception_type((
# #             ClientError,
# #             BotoCoreError,
# #             asyncio.TimeoutError,
# #             ClientSSLError,
# #             ServerTimeoutError,
# #             ssl.SSLError
# #         )),
# #         before_sleep=before_sleep_log(logger, logging.WARNING)
# #     )
# #     async def get_object_metadata(self, s3_path: str) -> Dict[str, Any]:
# #         """
# #         Get object metadata from S3.
        
# #         Args:
# #             s3_path: S3 URI (e.g., 's3://bucket-name/path/to/file.txt')
            
# #         Returns:
# #             Dictionary containing object metadata
            
# #         Raises:
# #             ValueError: If path format is invalid
# #             ClientError: If S3 operation fails
# #         """
# #         try:
# #             bucket_name, object_key = S3PathParser.parse(s3_path)
# #             logger.info(f"Getting metadata for: {s3_path}")
            
# #             async with await self._get_client() as s3_client:
# #                 response = await s3_client.head_object(
# #                     Bucket=bucket_name,
# #                     Key=object_key
# #                 )
            
# #             metadata = {
# #                 'ContentLength': response.get('ContentLength'),
# #                 'ContentType': response.get('ContentType'),
# #                 'ETag': response.get('ETag', '').strip('"'),
# #                 'LastModified': response.get('LastModified'),
# #                 'Metadata': response.get('Metadata', {}),
# #                 'StorageClass': response.get('StorageClass', 'STANDARD'),
# #                 'VersionId': response.get('VersionId')
# #             }
            
# #             logger.info(f"Retrieved metadata for: {s3_path}")
# #             return metadata
            
# #         except ClientError as e:
# #             error_code = e.response['Error']['Code']
# #             logger.error(
# #                 S3OperationErrorMessage.HEAD_FAILED.value.format(
# #                     path=s3_path,
# #                     error=error_code
# #                 )
# #             )
# #             raise
# #         except Exception as e:
# #             logger.error(
# #                 S3OperationErrorMessage.HEAD_FAILED.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise
    
# #     async def copy_object(
# #         self,
# #         source_path: str,
# #         destination_path: str,
# #         metadata: Optional[Dict[str, str]] = None
# #     ) -> None:
# #         """
# #         Copy object within S3.
        
# #         Args:
# #             source_path: Source S3 URI
# #             destination_path: Destination S3 URI
# #             metadata: Optional new metadata
            
# #         Raises:
# #             ValueError: If path format is invalid
# #             ClientError: If S3 operation fails
# #         """
# #         try:
# #             source_bucket, source_key = S3PathParser.parse(source_path)
# #             dest_bucket, dest_key = S3PathParser.parse(destination_path)
            
# #             logger.info(f"Copying from {source_path} to {destination_path}")
            
# #             copy_source = {'Bucket': source_bucket, 'Key': source_key}
            
# #             copy_kwargs = {
# #                 'CopySource': copy_source,
# #                 'Bucket': dest_bucket,
# #                 'Key': dest_key
# #             }
            
# #             if metadata:
# #                 copy_kwargs['Metadata'] = metadata
# #                 copy_kwargs['MetadataDirective'] = 'REPLACE'
            
# #             async with await self._get_client() as s3_client:
# #                 await s3_client.copy_object(**copy_kwargs)
            
# #             logger.info(f"Successfully copied to {destination_path}")
            
# #         except ClientError as e:
# #             error_code = e.response['Error']['Code']
# #             logger.error(f"Copy failed: {error_code}")
# #             raise
# #         except Exception as e:
# #             logger.error(f"Copy failed: {str(e)}")
# #             raise
    
# #     async def get_bucket_location(self, bucket_name: str) -> str:
# #         """
# #         Get the AWS region of an S3 bucket.
        
# #         Args:
# #             bucket_name: Name of the S3 bucket
            
# #         Returns:
# #             AWS region name
            
# #         Raises:
# #             ClientError: If operation fails
# #         """
# #         try:
# #             S3PathParser.validate_bucket_name(bucket_name)
            
# #             async with await self._get_client() as s3_client:
# #                 response = await s3_client.get_bucket_location(
# #                     Bucket=bucket_name
# #                 )
# #                 location = response.get('LocationConstraint')
# #                 # LocationConstraint is None for us-east-1
# #                 return location if location else 'us-east-1'
                
# #         except ClientError as e:
# #             logger.error(f"Failed to get bucket location: {e}")
# #             raise
# #         except ClientError as e:
# #             error_code = e.response['Error']['Code']
# #             logger.error(
# #                 ConnectionErrorMessage.S3_CONNECTION_FAILED.value.format(
# #                     error=error_code
# #                 )
# #             )
# #             self._is_connected = False
# #             raise ConnectionError(
# #                 ConnectionErrorMessage.S3_CONNECTION_FAILED.value.format(
# #                     error=error_code
# #                 )
# #             ) from e
# #         except Exception as e:
# #             logger.error(
# #                 ConnectionErrorMessage.S3_CONNECTION_FAILED.value.format(
# #                     error=str(e)
# #                 )
# #             )
# #             self._is_connected = False
# #             raise ConnectionError(
# #                 ConnectionErrorMessage.S3_CONNECTION_FAILED.value.format(
# #                     error=str(e)
# #                 )
# #             ) from e
    
# #     async def disconnect(self) -> None:
# #         """Close S3 connection and cleanup resources."""
# #         try:
# #             logger.info("Disconnecting from S3...")
# #             self._is_connected = False
# #             await self.connection_manager.close()
# #             logger.info(LogMessage.CONNECTION_CLOSED.value)
# #         except Exception as e:
# #             logger.error(f"Error during S3 disconnect: {e}")
# #             raise
    
# #     @retry(
# #         stop=stop_after_attempt(3),
# #         wait=wait_exponential(multiplier=1, min=2, max=10),
# #         retry=retry_if_exception_type((
# #             ClientError,
# #             BotoCoreError,
# #             asyncio.TimeoutError,
# #             ClientSSLError,
# #             ServerTimeoutError,
# #             ssl.SSLError
# #         )),
# #         before_sleep=before_sleep_log(logger, logging.WARNING)
# #     )
# #     async def read_object(
# #         self,
# #         s3_path: str,
# #         encoding: Optional[str] = None
# #     ) -> str:
# #         """
# #         Read object from S3 as text.
        
# #         Args:
# #             s3_path: S3 URI (e.g., 's3://bucket-name/path/to/file.txt')
# #             encoding: Text encoding (default: from config)
            
# #         Returns:
# #             Content of the S3 object as string
            
# #         Raises:
# #             ValueError: If path format is invalid
# #             ClientError: If S3 operation fails
# #         """
# #         encoding = encoding or self.config.default_encoding
# #         S3Validator.validate_encoding(encoding)
        
# #         try:
# #             bucket_name, object_key = S3PathParser.parse(s3_path)
# #             logger.info(LogMessage.READING_OBJECT.value.format(path=s3_path))
            
# #             async with await self._get_client() as s3_client:
# #                 response = await s3_client.get_object(
# #                     Bucket=bucket_name,
# #                     Key=object_key
# #                 )
# #                 async with response['Body'] as stream:
# #                     content = await stream.read()
            
# #             decoded_content = content.decode(encoding)
# #             logger.info(
# #                 LogMessage.OBJECT_READ_SUCCESS.value.format(
# #                     size=len(content),
# #                     path=s3_path
# #                 )
# #             )
# #             return decoded_content
            
# #         except ClientError as e:
# #             error_code = e.response['Error']['Code']
# #             if error_code == 'NoSuchKey':
# #                 logger.error(
# #                     S3OperationErrorMessage.OBJECT_NOT_FOUND.value.format(
# #                         path=s3_path
# #                     )
# #                 )
# #             elif error_code == 'AccessDenied':
# #                 logger.error(
# #                     S3OperationErrorMessage.ACCESS_DENIED.value.format(
# #                         path=s3_path
# #                     )
# #                 )
# #             else:
# #                 logger.error(
# #                     S3OperationErrorMessage.READ_FAILED.value.format(
# #                         path=s3_path,
# #                         error=error_code
# #                     )
# #                 )
# #             raise
# #         except UnicodeDecodeError as e:
# #             logger.error(
# #                 S3OperationErrorMessage.INVALID_ENCODING.value.format(
# #                     encoding=encoding,
# #                     path=s3_path
# #                 )
# #             )
# #             raise ValueError(
# #                 S3OperationErrorMessage.INVALID_ENCODING.value.format(
# #                     encoding=encoding,
# #                     path=s3_path
# #                 )
# #             ) from e
# #         except Exception as e:
# #             logger.error(
# #                 S3OperationErrorMessage.READ_FAILED.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise
    
# #     @retry(
# #         stop=stop_after_attempt(3),
# #         wait=wait_exponential(multiplier=1, min=2, max=10),
# #         retry=retry_if_exception_type((
# #             ClientError,
# #             BotoCoreError,
# #             asyncio.TimeoutError,
# #             ClientSSLError,
# #             ServerTimeoutError,
# #             ssl.SSLError
# #         )),
# #         before_sleep=before_sleep_log(logger, logging.WARNING)
# #     )
# #     async def read_bytes(self, s3_path: str) -> bytes:
# #         """
# #         Read object from S3 as bytes.
        
# #         Args:
# #             s3_path: S3 URI (e.g., 's3://bucket-name/path/to/file.bin')
            
# #         Returns:
# #             Content of the S3 object as bytes
            
# #         Raises:
# #             ValueError: If path format is invalid
# #             ClientError: If S3 operation fails
# #         """
# #         try:
# #             bucket_name, object_key = S3PathParser.parse(s3_path)
# #             logger.info(LogMessage.READING_OBJECT.value.format(path=s3_path))
            
# #             async with await self._get_client() as s3_client:
# #                 response = await s3_client.get_object(
# #                     Bucket=bucket_name,
# #                     Key=object_key
# #                 )
# #                 async with response['Body'] as stream:
# #                     content = await stream.read()
            
# #             logger.info(
# #                 LogMessage.OBJECT_READ_SUCCESS.value.format(
# #                     size=len(content),
# #                     path=s3_path
# #                 )
# #             )
# #             return content
            
# #         except ClientError as e:
# #             error_code = e.response['Error']['Code']
# #             logger.error(
# #                 S3OperationErrorMessage.READ_FAILED.value.format(
# #                     path=s3_path,
# #                     error=error_code
# #                 )
# #             )
# #             raise
# #         except Exception as e:
# #             logger.error(
# #                 S3OperationErrorMessage.READ_FAILED.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise
    
# #     @retry(
# #         stop=stop_after_attempt(3),
# #         wait=wait_exponential(multiplier=1, min=2, max=10),
# #         retry=retry_if_exception_type((
# #             ClientError,
# #             BotoCoreError,
# #             asyncio.TimeoutError,
# #             ClientSSLError,
# #             ServerTimeoutError,
# #             ssl.SSLError
# #         )),
# #         before_sleep=before_sleep_log(logger, logging.WARNING)
# #     )
# #     async def write_object(
# #         self,
# #         s3_path: str,
# #         content: str,
# #         encoding: Optional[str] = None,
# #         metadata: Optional[Dict[str, str]] = None,
# #         content_type: Optional[str] = None
# #     ) -> None:
# #         """
# #         Write text content to S3.
        
# #         Args:
# #             s3_path: S3 URI (e.g., 's3://bucket-name/path/to/file.txt')
# #             content: Text content to write
# #             encoding: Text encoding (default: from config)
# #             metadata: Optional metadata dictionary
# #             content_type: Optional content type (e.g., 'text/plain')
            
# #         Raises:
# #             ValueError: If path format or content is invalid
# #             ClientError: If S3 operation fails
# #         """
# #         encoding = encoding or self.config.default_encoding
# #         S3Validator.validate_encoding(encoding)
        
# #         try:
# #             bucket_name, object_key = S3PathParser.parse(s3_path)
# #             logger.info(LogMessage.WRITING_OBJECT.value.format(path=s3_path))
            
# #             put_kwargs = {
# #                 'Bucket': bucket_name,
# #                 'Key': object_key,
# #                 'Body': content.encode(encoding)
# #             }
            
# #             if metadata:
# #                 put_kwargs['Metadata'] = metadata
            
# #             if content_type:
# #                 put_kwargs['ContentType'] = content_type
            
# #             async with await self._get_client() as s3_client:
# #                 await s3_client.put_object(**put_kwargs)
            
# #             logger.info(
# #                 LogMessage.OBJECT_WRITE_SUCCESS.value.format(
# #                     size=len(content),
# #                     path=s3_path
# #                 )
# #             )
            
# #         except ClientError as e:
# #             error_code = e.response['Error']['Code']
# #             logger.error(
# #                 S3OperationErrorMessage.WRITE_FAILED.value.format(
# #                     path=s3_path,
# #                     error=error_code
# #                 )
# #             )
# #             raise
# #         except Exception as e:
# #             logger.error(
# #                 S3OperationErrorMessage.WRITE_FAILED.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise
    
# #     @retry(
# #         stop=stop_after_attempt(3),
# #         wait=wait_exponential(multiplier=1, min=2, max=10),
# #         retry=retry_if_exception_type((
# #             ClientError,
# #             BotoCoreError,
# #             asyncio.TimeoutError,
# #             ClientSSLError,
# #             ServerTimeoutError,
# #             ssl.SSLError
# #         )),
# #         before_sleep=before_sleep_log(logger, logging.WARNING)
# #     )
# #     async def write_bytes(
# #         self,
# #         s3_path: str,
# #         content: bytes,
# #         metadata: Optional[Dict[str, str]] = None,
# #         content_type: Optional[str] = None
# #     ) -> None:
# #         """
# #         Write binary content to S3.
        
# #         Args:
# #             s3_path: S3 URI (e.g., 's3://bucket-name/path/to/file.bin')
# #             content: Binary content to write
# #             metadata: Optional metadata dictionary
# #             content_type: Optional content type (e.g., 'application/octet-stream')
            
# #         Raises:
# #             ValueError: If path format or content is invalid
# #             ClientError: If S3 operation fails
# #         """
# #         S3Validator.validate_content(content)
        
# #         try:
# #             bucket_name, object_key = S3PathParser.parse(s3_path)
# #             logger.info(LogMessage.WRITING_OBJECT.value.format(path=s3_path))
            
# #             put_kwargs = {
# #                 'Bucket': bucket_name,
# #                 'Key': object_key,
# #                 'Body': content
# #             }
            
# #             if metadata:
# #                 put_kwargs['Metadata'] = metadata
            
# #             if content_type:
# #                 put_kwargs['ContentType'] = content_type
            
# #             async with await self._get_client() as s3_client:
# #                 await s3_client.put_object(**put_kwargs)
            
# #             logger.info(
# #                 LogMessage.OBJECT_WRITE_SUCCESS.value.format(
# #                     size=len(content),
# #                     path=s3_path
# #                 )
# #             )
            
# #         except ClientError as e:
# #             error_code = e.response['Error']['Code']
# #             logger.error(
# #                 S3OperationErrorMessage.WRITE_FAILED.value.format(
# #                     path=s3_path,
# #                     error=error_code
# #                 )
# #             )
# #             raise
# #         except Exception as e:
# #             logger.error(
# #                 S3OperationErrorMessage.WRITE_FAILED.value.format(
# #                     path=s3_path,
# #                     error=str(e)
# #                 )
# #             )
# #             raise