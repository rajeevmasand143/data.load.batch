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

from pydantic import BaseModel, Field
from typing import Optional, Literal


class OpenSearchSettings(BaseModel):
    """
    Configuration settings for OpenSearch connection.
    Compatible with both AWS OpenSearch and OpenSearch Serverless (AOSS).
    """

    # Basic connection
    os_endpoint: str = Field(default="tv9xe9sa7lpqtaqr5o9k.us-east-1.aoss.amazonaws.com", description="OpenSearch endpoint or domain")
    os_port: int = Field(default=443, description="Port for OpenSearch endpoint")

    # AWS service type: es (OpenSearch Service) or aoss (Serverless)
    service: Literal["es", "aoss"] = Field(default="aoss")

    # AWS region and local credentials
    os_region: str = Field(default="us-east-1", description="AWS region, e.g., us-east-1")
    profile_name: Optional[str] = Field(default="Comm-Prop-Sandbox", description="AWS CLI profile name")

    # Connection behavior
    verify_certs: bool = Field(default=True)
    timeout: int = Field(default=30)
    max_retries: int = Field(default=3)
    retry_on_timeout: bool = Field(default=True)
    http_compress: bool = Field(default=True)



