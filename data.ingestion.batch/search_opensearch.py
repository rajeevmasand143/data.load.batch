import json
from opensearchpy import OpenSearch
from typing import Dict, List, Any, Optional
import boto3
from requests_aws4auth import AWS4Auth
from opensearchpy import RequestsHttpConnection
from pydantic import BaseModel, Field
from typing import Literal


# CONFIGURATION
class OpenSearchSettings(BaseModel):
    """
    Configuration settings for OpenSearch connection.
    Compatible with both AWS OpenSearch and OpenSearch Serverless (AOSS).
    """
    
    # Basic connection
    os_endpoint: str = Field(
        # default="mab9oebjshix9m9njfg8.us-east-1.aoss.amazonaws.com",
        default="tv9xe9sa7lpqtaqr5o9k.us-east-1.aoss.amazonaws.com",  
        description="OpenSearch endpoint or domain"
    )
    os_port: int = Field(default=443, description="Port for OpenSearch endpoint")
    
    # AWS service type: es (OpenSearch Service) or aoss (Serverless)
    service: Literal["es", "aoss"] = Field(default="aoss")
    
    # AWS region and local credentials
    os_region: str = Field(default="us-east-1", description="AWS region, e.g., us-east-1")
    profile_name: Optional[str] = Field(
        default="Comm-Prop-Sandbox", 
        description="AWS CLI profile name"
    )
    
    # Connection behavior
    verify_certs: bool = Field(default=True)
    timeout: int = Field(default=30)
    max_retries: int = Field(default=3)
    retry_on_timeout: bool = Field(default=True)
    http_compress: bool = Field(default=True)


# CLIENT BUILDER
def build_client(settings: OpenSearchSettings) -> OpenSearch:
    """
    Create a synchronous OpenSearch client.
    Works for both:
    - AWS OpenSearch Service (managed)
    - AWS OpenSearch Serverless (AOSS)
    """
    
    # Create AWS credentials if profile is provided
    if settings.profile_name:
        session = boto3.Session(profile_name=settings.profile_name)
    else:
        session = boto3.Session()
    
    credentials = session.get_credentials().get_frozen_credentials()
    
    # AWS SigV4 authentication
    awsauth = AWS4Auth(
        credentials.access_key,
        credentials.secret_key,
        settings.os_region,
        settings.service,
        session_token=credentials.token,
    )
    
    client = OpenSearch(
        hosts=[{"host": settings.os_endpoint, "port": settings.os_port}],
        http_auth=awsauth,
        use_ssl=True,
        verify_certs=settings.verify_certs,
        http_compress=settings.http_compress,
        timeout=settings.timeout,
        connection_class=RequestsHttpConnection,
        max_retries=settings.max_retries,
        retry_on_timeout=settings.retry_on_timeout,
    )
    
    return client


settings = OpenSearchSettings()
client = build_client(settings)


def search_documents( index_name: str, query: Dict[str, Any], 
                        size: int = 10) -> Dict[str, Any]:
        """
        Search documents in the index.
        
        Args:
            index_name: Name of the index
            query: OpenSearch query DSL
            size: Number of results to return
        
        Returns:
            Search results
        """
        try:
            response = client.search(
                index=index_name,
                body=query,
                size=size
            )
            # print(response)
            total_hits = response.get('hits', {}).get('total', {}).get('value', 0)
            return total_hits
        
        except Exception as e:
            print(f"✗ Error searching documents: {str(e)}")
            return {"error": str(e)}


# url = "https://techxplore.com/news/2025-10-robots-automatic-fabric-muscle-commercialization.html"
# url = "https://www.catholicnewsagency.com/news/266787/planned-parenthood-could-owe-1-dollars-8-cents-billion-in-medicaid-fraud-lawsuit"
# url = "https://www.hattiesburgamerican.com/story/news/2025/09/25/man-says-he-was-beat-hurt-hazing-university-of-southern-mississippi-fraternity/86347525007"
url = "https://storage.courtlistener.com/recap/gov.uscourts.mdd.395194/gov.uscourts.mdd.395194.3.0.pdf"
search_query = {
        "query": {
            "term": {
                "url":  { "value":f"{url}"
            }
            }
        }
    }
print(search_query)
index_name = "ei_articles_index_test"
search_results = search_documents(index_name, search_query, size=10)
# with open("search_results.json", 'w') as f:
#      f.write(json.dumps(response))
# print(search_results)


