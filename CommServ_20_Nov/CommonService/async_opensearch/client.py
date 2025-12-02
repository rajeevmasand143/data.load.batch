from .config import OpenSearchSettings
import boto3
from requests_aws4auth import AWS4Auth
from opensearchpy import OpenSearch, RequestsHttpConnection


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



# from __future__ import annotations
# import boto3
# from typing import Dict,Any
# from opensearchpy import AsyncOpenSearch,AsyncHttpConnection,AWSV4SignerAsyncAuth,AsyncHttpConnection
# from async_opensearch.config import OpenSearchSettings

# def build_async_client(settings:OpenSearchSettings):
#     kwargs:Dict[str,Any]=dict(
#         hosts=[{"host": settings.os_endpoint, "port": int(settings.os_port)}],
#         use_ssl=True,
#         verify_certs=settings.verify_certs,
#         connection_class=AsyncHttpConnection,
#         http_compress=settings.http_compress,
#         retry_on_timeout=settings.retry_on_timeout,
#         max_retries=settings.max_retries,
#         timeout=settings.timeout
#     )
#     if settings.profile_name:
#         session = boto3.Session(profile_name=settings.profile_name)
#     else:
#         session = boto3.Session(profile_name=settings.profile_name)

#     credentials=session.get_credentials()
#     kwargs["http_auth"]=AWSV4SignerAsyncAuth(credentials,settings.os_region,settings.service)

#     return AsyncOpenSearch(**kwargs)

# async def close_async_client(client:AsyncOpenSearch)->None:
#     await client.close()