"""
Error message enums for AWS S3 operations.
Centralized error messages to avoid duplication and maintain consistency.
"""
from enum import Enum


class ConnectionErrorMessage(Enum):
    """Error messages related to connection establishment."""
    
    SESSION_CREATION_FAILED = "Failed to create AWS session: {error}"
    SESSION_NOT_INITIALIZED = "AWS session not initialized. Call establish_connection() first"
    CREDENTIAL_VALIDATION_FAILED = "AWS credential validation failed: {error}"
    INVALID_CREDENTIALS = "Invalid AWS credentials: {error_code}"
    S3_CONNECTION_FAILED = "S3 connection failed: {error}"
    S3_ACCESS_DENIED = "Access denied to S3 service: {error}"
    NETWORK_TIMEOUT = "Network timeout while connecting to S3: {error}"
    SSL_ERROR = "SSL certificate error: {error}"
    NOT_CONNECTED = "Not connected to S3. Call connect() first"


class S3OperationErrorMessage(Enum):
    """Error messages for S3 operations."""
    
    INVALID_S3_PATH = "Invalid S3 path format: '{path}'. Expected format: 's3://bucket-name/key'"
    BUCKET_NOT_FOUND = "S3 bucket not found: '{bucket}'"
    OBJECT_NOT_FOUND = "S3 object not found: '{path}'"
    ACCESS_DENIED = "Access denied to S3 object: '{path}'"
    READ_FAILED = "Failed to read S3 object '{path}': {error}"
    WRITE_FAILED = "Failed to write to S3 object '{path}': {error}"
    DELETE_FAILED = "Failed to delete S3 object '{path}': {error}"
    LIST_FAILED = "Failed to list S3 objects at '{path}': {error}"
    HEAD_FAILED = "Failed to check S3 object existence '{path}': {error}"
    OPERATION_TIMEOUT = "S3 operation timed out for '{path}': {error}"
    INVALID_ENCODING = "Invalid encoding '{encoding}' for S3 object '{path}'"
    EMPTY_CONTENT = "Cannot write empty content to S3 object '{path}'"


class ValidationErrorMessage(Enum):
    """Error messages for validation failures."""
    
    MISSING_BUCKET_NAME = "Bucket name is required in S3 path"
    MISSING_OBJECT_KEY = "Object key is required in S3 path"
    INVALID_REGION = "Invalid AWS region: '{region}'"
    INVALID_TIMEOUT = "Timeout must be positive integer, got: {timeout}"
    INVALID_MAX_KEYS = "Max keys must be positive integer, got: {max_keys}"
    MISSING_CREDENTIALS = "AWS credentials not provided. Set profile_name or explicit credentials"
    INVALID_RETRY_MODE = "Invalid retry_mode: '{mode}'. Must be one of: {valid_modes}"
    INVALID_ADDRESSING_STYLE = "Invalid addressing_style: '{style}'. Must be one of: {valid_styles}"
    INVALID_SIGNATURE_VERSION = "Invalid signature_version: '{version}'. Must be one of: {valid_versions}"
    INVALID_RETRY_ATTEMPTS = "max_retry_attempts must be between 0 and 10, got: {attempts}"
    INVALID_POOL_CONNECTIONS = "max_pool_connections must be between 1 and 100, got: {connections}"
    INVALID_LIST_OBJECTS_LIMIT = "max_list_objects must be between 1 and 1000, got: {limit}"


class LogMessage(Enum):
    """Log messages for various operations."""
    
    # Connection logs
    INITIALIZING_CONNECTION = "Initializing AWS connection manager"
    ESTABLISHING_SESSION = "Establishing AWS session with region: {region}"
    SESSION_ESTABLISHED = "AWS session established successfully"
    VALIDATING_CREDENTIALS = "Validating AWS credentials"
    CREDENTIALS_VALID = "Credentials valid - Account: {account}, User: {user}"
    CONNECTING_S3 = "Establishing connection to S3"
    S3_CONNECTED = "Successfully connected to S3. Found {count} buckets"
    CONNECTION_CLOSED = "Connection closed successfully"
    
    # Operation logs
    READING_OBJECT = "Reading S3 object: {path}"
    OBJECT_READ_SUCCESS = "Successfully read {size} bytes from: {path}"
    WRITING_OBJECT = "Writing to S3 object: {path}"
    OBJECT_WRITE_SUCCESS = "Successfully wrote {size} bytes to: {path}"
    DELETING_OBJECT = "Deleting S3 object: {path}"
    OBJECT_DELETE_SUCCESS = "Successfully deleted: {path}"
    LISTING_OBJECTS = "Listing objects at: {path}"
    OBJECTS_LIST_SUCCESS = "Found {count} objects at: {path}"
    CHECKING_EXISTENCE = "Checking existence of: {path}"
    OBJECT_EXISTS = "Object exists: {path}"
    OBJECT_NOT_EXISTS = "Object does not exist: {path}"
    
    # Retry logs
    RETRY_ATTEMPT = "Retry attempt {attempt} for operation: {operation}"
    RETRY_EXHAUSTED = "All retry attempts exhausted for: {operation}"
    
    # Warning logs
    SSL_VERIFICATION_DISABLED = "SSL certificate verification is DISABLED - not recommended for production"
    USING_PROFILE = "Using AWS profile: {profile}"
    USING_EXPLICIT_CREDENTIALS = "Using explicit AWS credentials"