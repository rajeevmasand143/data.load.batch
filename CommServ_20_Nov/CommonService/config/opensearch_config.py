from pydantic import BaseModel, Field
from typing import Optional, Literal


class OpenSearchConfig(BaseModel):
    """OpenSearch connection configuration"""
    endpoint: str = Field(
        default="tv9xe9sa7lpqtaqr5o9k.us-east-1.aoss.amazonaws.com",
        description="OpenSearch endpoint or domain"
    )
    port: int = Field(default=443, description="Port for OpenSearch endpoint")
    service: Literal["es", "aoss"] = Field(
        default="aoss",
        description="AWS service type: es (OpenSearch Service) or aoss (Serverless)"
    )
    region: str = Field(default="us-east-1", description="AWS region")
    profile_name: Optional[str] = Field(
        default="Comm-Prop-Sandbox",
        description="AWS CLI profile name"
    )
    verify_certs: bool = Field(default=True)
    timeout: int = Field(default=30)
    max_retries: int = Field(default=3)
    retry_on_timeout: bool = Field(default=True)
    http_compress: bool = Field(default=True)


class EmbeddingConfig(BaseModel):
    """Embedding model configuration"""
    model_id: str = Field(
        default="amazon.titan-embed-text-v1",
        description="Bedrock model ID for embeddings"
    )
    dimensions: int = Field(default=1024, description="Embedding dimensions")
    region: str = Field(default="us-east-1", description="AWS region for Bedrock")
    profile_name: Optional[str] = Field(
        default="Comm-Prop-Sandbox",
        description="AWS profile name"
    )
    endpoint: str = Field(
        default="https://bedrock-runtime.us-east-1.amazonaws.com",
        description="Bedrock endpoint"
    )
    normalize: bool = Field(default=False, description="Normalize embeddings")


class ChunkingConfig(BaseModel):
    """Default chunking configuration"""
    chunk_size: int = Field(default=1000, description="Default chunk size")
    chunk_overlap: int = Field(default=200, description="Default chunk overlap")
    method: Literal["recursive", "character"] = Field(
        default="recursive",
        description="Default chunking method"
    )
    separator: str = Field(default="\n\n", description="Separator for character chunking")


class AppConfig(BaseModel):
    """Main application configuration"""
    opensearch: OpenSearchConfig = Field(default_factory=OpenSearchConfig)
    embedding: EmbeddingConfig = Field(default_factory=EmbeddingConfig)
    chunking: ChunkingConfig = Field(default_factory=ChunkingConfig)


# Singleton config instance
_config: Optional[AppConfig] = None


def get_config() -> AppConfig:
    """Get or create the application config"""
    global _config
    if _config is None:
        _config = AppConfig()
    return _config


def set_config(config: AppConfig):
    """Set custom application config"""
    global _config
    _config = config