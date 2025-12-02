import boto3
import json
from typing import List, Dict, Any, Optional


def connect_titan_model(profile_name: str = "Comm-Prop-Sandbox", region: str = "us-east-1"):
    """
    Connect to the Amazon Titan Embeddings model via Bedrock using an AWS profile.
    
    Args:
        profile_name: AWS CLI profile name
        region: AWS region where Bedrock is available (e.g., us-east-1)
        
    Returns:
        A Bedrock client instance
    """
    try:
        # Create session using the specified AWS CLI profile
        session = boto3.Session(profile_name=profile_name, region_name=region)
        
        # Connect to the Bedrock Runtime
        bedrock_client = session.client(service_name="bedrock-runtime")
        
        print(f"✓ Connected to Bedrock (Titan model) using profile '{profile_name}' in region '{region}'")
        return bedrock_client
    except Exception as e:
        print(f"✗ Failed to connect to Titan model: {e}")
        return None


def generate_titan_embeddings(
    text_list: List[str],
    profile_name: str = "Comm-Prop-Sandbox",
    region: str = "us-east-1",
    model_id: str = "amazon.titan-embed-text-v1"
) -> List[List[float]]:
    """
    Generate embeddings using Amazon Titan model.
    
    Args:
        text_list: List of text strings to embed
        profile_name: AWS CLI profile name
        region: AWS region
        model_id: Titan embedding model ID (default: amazon.titan-embed-text-v1)
        
    Returns:
        List of embeddings (each embedding is a list of floats)
    """
    try:
        client = connect_titan_model(profile_name, region)
        if not client:
            raise RuntimeError("Unable to connect to Titan model")

        embeddings = []
        for text in text_list:
            body = json.dumps({"inputText": text})
            response = client.invoke_model(
                modelId=model_id,
                body=body
            )
            response_body = json.loads(response["body"].read())
            embeddings.append(response_body["embedding"])
        
        print(f"✓ Generated {len(embeddings)} embeddings using Titan")
        return embeddings
    except Exception as e:
        print(f"✗ Error generating embeddings: {e}")
        return []
