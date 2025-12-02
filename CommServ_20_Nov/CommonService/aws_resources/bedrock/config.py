# from pydantic import BaseModel, Field
# from typing import Literal, Optional

# class OpenSearchSettings(BaseModel):
#     os_endpoint:str = Field(..., description="provide the opensearch endpoint")
#     os_port:int = Field(default=443)
#     service: Literal["es","aoss"]=Field(default="aoss",description="es for aws opensearch, aoss for serverless")
#     profile_name: Optional
#     os_region:str=Field(...,description="provide region")
#     verify_certs:bool = Field(default=True)
#     timeout:int=Field(default=30)
#     max_retries:int = Field(default=True)
#     retry_on_timeout:bool = Field(default=True)
#     http_compress:bool = Field(default=True)

from pydantic import BaseModel, Field, validator
from typing import Optional, Literal

# class RetryConfig(BaseModel):
#     max_attempts: int = Field(default=3, ge=1, le=10)
#     mode: Literal["standard", "adaptive", "legacy"] = Field(default="standard")

# class ConnectionConfig(BaseModel):
#     region_name: str = Field(..., description="AWS region for the Bedrock service")
#     connect_timeout: int = Field(default=5, ge=1, le=60)
#     read_timeout: int = Field(default=30, ge=1, le=120)
#     verify: bool = Field(default=True)
#     retries: RetryConfig = Field(default_factory=RetryConfig)

# class ModelDetails(BaseModel):
#     model_id: str = Field(..., description="Model ID or ARN used in Bedrock")
#     dimensions: int = Field(..., gt=0, description="Number of embedding dimensions")
#     normalization: bool = Field(default=True, description="Whether to normalize embeddings")


class ModelSettings(BaseModel):
    """
    Configuration settings for embedding models.
    """

    # Connection
    region_name: str = Field(..., description="AWS region for the Bedrock service")
    connect_timeout: int = Field(default=600, ge=1, le=60)
    read_timeout: int = Field(default=600, ge=1, le=120)
    verify: bool = Field(default=True)
    max_retries: int = Field(default=3, ge=1, le=10)
    retry_delay: float = Field(default=1.0, ge=0.1, le=10.0)

    # max_attempts: int = Field(default=3, ge=1, le=10)
    # mode: Literal["standard", "adaptive", "legacy"] = Field(default="standard")
    
    # model parameters
    # model_id: str = Field(default="amazon.titan-embed-text-v2", description="Bedrock embedding model ID")
    model_id: Literal[
        "amazon.titan-embed-text-v1",
        "amazon.titan-embed-text-v2:0"
    ] = Field(default="amazon.titan-embed-text-v2:0", description="Bedrock embedding model ID")
    dimensions: Optional[int] = Field(default=None, description="Number of dimensions for the embedding vector")
    normalize: bool = Field(default=False, description="Whether to normalize the embedding vectors")

    # Credentials
    profile_name: Optional[str] = Field(default="Comm-Prop-Sandbox", description="AWS CLI profile name")

    # Endpoint
    endpoint: str = Field(default="https://bedrock-runtime.us-east-1.amazonaws.com", description="Bedrock endpoint or domain")

    @validator("dimensions")
    def validate_dimensions(cls, v, values):
        if values.get("model_id", "").startswith("amazon.titan-embed-text-v2:0"):
            if v not in (256, 512, 1024):
                raise ValueError("For v2, dimensions must be one of [256, 512, 1024]")
        # else:
        #     if v != 1536:
        #         raise ValueError("For v1, dimensions must be 1536 (fixed)")
        return v
    
    # write similar validator for normalize
    @validator("normalize")
    def validate_normalize(cls, v, values):
        if values.get("model_id", "").startswith("amazon.titan-embed-text-v2"):
            return v  # v2 supports both True and False
        else:
            if v is not False:
                raise ValueError("For v1, normalize must be False (not supported)")
        return v



