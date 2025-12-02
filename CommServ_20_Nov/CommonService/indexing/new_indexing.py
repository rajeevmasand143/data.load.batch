import json
from opensearchpy import OpenSearch
from opensearchpy.helpers import bulk
from typing import Dict, List, Any, Optional
import boto3
from requests_aws4auth import AWS4Auth
from opensearchpy import RequestsHttpConnection
from pydantic import BaseModel, Field
from typing import Literal
from CommonService.indexing.mapping import field_mapper, mapper_os
from CommonService.indexing.titan_connect import connect_titan_model, generate_titan_embeddings
from CommonService.chunking.chunking_strategies import universal_chunker
import uuid
from CommonService.aws_resources.bedrock.base import InvokeAdapter
import asyncio
from CommonService.aws_resources.bedrock.config import ModelSettings
from CommonService.indexing import new_mapping

print(new_mapping.vector_fields)
#commonsession, config -- to do tasks

import numpy as np

def normalize_numpy_types(obj):
    """Recursively convert NumPy types (np.float32, np.float64, np.ndarray, etc.) to Python-native types."""
    if isinstance(obj, dict):
        return {k: normalize_numpy_types(v) for k, v in obj.items()}
    elif isinstance(obj, list):
        return [normalize_numpy_types(v) for v in obj]
    elif isinstance(obj, np.ndarray):
        return obj.tolist()
    elif isinstance(obj, np.generic):  # includes np.float32, np.float64, etc.
        return obj.item()
    else:
        return obj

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


# INDEX MANAGER
class OpenSearchIndexManager:
    """
    Manager class for OpenSearch index operations using AWS profile authentication.
    """
    
    titan = InvokeAdapter(region_name="us-east-1",model_id="amazon.titan-embed-text-v2:0", dimensions=1024, profile_name="Comm-Prop-Sandbox",endpoint="https://bedrock-runtime.us-east-1.amazonaws.com")

    
    def __init__(self, settings: OpenSearchSettings = None, profile_name: str = None):
        """
        Initialize OpenSearch client using AWS profile.
        
        Args:
            settings: OpenSearchSettings object with configuration
            profile_name: AWS profile name (overrides settings if provided)
        """
        if settings is None:
            settings = OpenSearchSettings()
        
        # Override profile name if provided
        if profile_name:
            settings.profile_name = profile_name
        
        self.settings = settings
        self.client = build_client(settings)
        print(f"Connected to OpenSearch at {settings.os_endpoint} using profile '{settings.profile_name}'")
    

    async def create_index(self, index_name: str, mapping: Dict[str, Any]) -> Dict[str, Any]:
        """
        Create an index with the specified mapping.
        
        Args:
            index_name: Name of the index to create
            mapping: Mapping dictionary from mapper_os() function
        
        Returns:
            Response from OpenSearch
        """
        try:
            # Check if index already exists
            if self.client.indices.exists(index=index_name):
                print(f"Index '{index_name}' already exists.")
                return {"error": f"Index '{index_name}' already exists", "acknowledged": False}
            
            # Create index
            response = self.client.indices.create(
                index=index_name,
                body=mapping
            )
            print(f"✓ Index '{index_name}' created successfully.")
            return response
        
        except Exception as e:
            print(f"✗ Error creating index: {str(e)}")
            return {"error": str(e), "acknowledged": False}
    
    def delete_index(self, index_name: str) -> Dict[str, Any]:
        """
        Delete an index.
        
        Args:
            index_name: Name of the index to delete
        
        Returns:
            Response from OpenSearch
        """
        try:
            if not self.client.indices.exists(index=index_name):
                print(f"Index '{index_name}' does not exist.")
                return {"error": f"Index '{index_name}' does not exist"}
            
            response = self.client.indices.delete(index=index_name)
            print(f"✓ Index '{index_name}' deleted successfully.")
            return response
        
        except Exception as e:
            print(f"✗ Error deleting index: {str(e)}")
            return {"error": str(e)}
    
    def index_exists(self, index_name: str) -> bool:
        """
        Check if an index exists.
        
        Args:
            index_name: Name of the index
        
        Returns:
            True if index exists, False otherwise
        """
        try:
            return self.client.indices.exists(index=index_name)
        except Exception as e:
            print(f"✗ Error checking index existence: {str(e)}")
            return False
    
    def insert_document(self, index_name: str, document: Dict[str, Any], 
                       doc_id: Optional[str] = None) -> Dict[str, Any]:
        """
        Insert a single document into the index.
        
        Args:
            index_name: Name of the index
            document: Document to insert
            doc_id: Optional document ID (if not provided, OpenSearch generates one)
        
        Returns:
            Response from OpenSearch
        """
        try:
            response = self.client.index(
                index=index_name,
                body=document,
                id=doc_id,
                # refresh=True 
            )
            print(f"✓ Document inserted successfully with ID: {response['_id']}")
            return response
        
        except Exception as e:
            print(f"✗ Error inserting document: {str(e)}")
            return {"error": str(e)}
    
    def bulk_insert_documents(self, index_name: str, 
                        documents: List[Dict[str, Any]]) -> Dict[str, Any]:
        """
        Insert multiple documents in bulk.
        
        Args:
            index_name: Name of the index
            documents: List of documents to insert. Each document can optionally 
                    include '_id' key for custom ID (ignored in AOSS)
        
        Returns:
            Response with bulk operation results
        """
        try:
            # Prepare bulk actions
            actions = []
            for doc in documents:
                # Create a copy to avoid modifying the original
                doc_copy = doc.copy()
                
                # Remove _id - AOSS doesn't support custom IDs in bulk operations
                doc_copy.pop('_id', None)
                
                # Create action dictionary WITHOUT _id
                action = {
                    "_op_type": "index",
                    "_index": index_name,
                }
                
                # Add all document fields
                action.update(doc_copy)
                
                actions.append(action)
            
            print(actions)
            
            # Execute bulk operation WITHOUT refresh parameter (AOSS limitation)
            success, failed = bulk(
                self.client, 
                actions,
                raise_on_error=False,
                stats_only=False
                # Note: refresh parameter removed - not supported in AOSS
            )
            
            # Print detailed error information if any
            if failed:
                print(f"\n{'='*80}")
                print(f"BULK INSERT FAILURES - {len(failed)} documents failed")
                print(f"{'='*80}")
                for i, failure in enumerate(failed[:3], 1):
                    print(f"\nFailure {i}:")
                    print(f"  Action: {failure}")
                    if isinstance(failure, dict) and 'index' in failure:
                        error_info = failure['index']
                        print(f"  Index: {error_info.get('_index')}")
                        print(f"  ID: {error_info.get('_id')}")
                        print(f"  Status: {error_info.get('status')}")
                        print(f"  Error: {error_info.get('error')}")
                if len(failed) > 3:
                    print(f"\n  ... and {len(failed) - 3} more failures")
                print(f"{'='*80}\n")
            
            result = {
                "success_count": success,
                "failed_count": len(failed) if failed else 0,
                "failed_items": failed if failed else []
            }
            
            print(f"✓ Bulk insert completed: {success} successful, {len(failed) if failed else 0} failed")
            return result
        
        except Exception as e:
            print(f"✗ Error in bulk insert: {str(e)}")
            import traceback
            traceback.print_exc()
            return {"error": str(e)}

    def update_document(self, index_name: str, doc_id: str, 
                       document: Dict[str, Any]) -> Dict[str, Any]:
        """
        Update an existing document.
        
        Args:
            index_name: Name of the index
            doc_id: Document ID to update
            document: Updated document data
        
        Returns:
            Response from OpenSearch
        """
        try:
            response = self.client.update(
                index=index_name,
                id=doc_id,
                body={"doc": document}
                # refresh=True
            )
            print(f"✓ Document {doc_id} updated successfully.")
            return response
        
        except Exception as e:
            print(f"✗ Error updating document: {str(e)}")
            return {"error": str(e)}
    
    def get_document(self, index_name: str, doc_id: str) -> Dict[str, Any]:
        """
        Retrieve a document by ID.
        
        Args:
            index_name: Name of the index
            doc_id: Document ID
        
        Returns:
            Document data
        """
        try:
            response = self.client.get(index=index_name, id=doc_id)
            return response['_source']
        
        except Exception as e:
            print(f"✗ Error retrieving document: {str(e)}")
            return {"error": str(e)}
   
    def get_index_mapping(self, index_name: str) -> Dict[str, Any]:
        """
        Get the mapping of an index.
        
        Args:
            index_name: Name of the index
        
        Returns:
            Index mapping
        """
        try:
            response = self.client.indices.get_mapping(index=index_name)
            return response
        except Exception as e:
            print(f"✗ Error getting index mapping: {str(e)}")
            return {"error": str(e)}
        

    def get_vector_fields_from_index(self, index_name: str) -> List[str]:
        """
        Extract vector field names from the index mapping.
        Returns field names without the _vector suffix.
        
        Args:
            index_name: Name of the index
        
        Returns:
            List of base field names that have vector mappings
        """
        try:
            mapping = self.get_index_mapping(index_name)
            
            if "error" in mapping:
                print(f"✗ Error getting mapping: {mapping['error']}")
                return []
            
            # Extract properties from mapping
            properties = mapping.get(index_name, {}).get("mappings", {}).get("properties", {})
            
            vector_fields = []
            for field_name, field_config in properties.items():
                # Check if this is a knn_vector field
                if field_config.get("type") == "knn_vector" and field_name.endswith("_vector"):
                    # Remove the _vector suffix to get the base field name
                    base_field_name = field_name[:-7]  # Remove "_vector"
                    vector_fields.append(base_field_name)
            
            if vector_fields:
                print(f"✓ Detected vector fields from index: {vector_fields}")
            else:
                print("⚠ No vector fields found in index mapping")
            
            return vector_fields
        
        except Exception as e:
            print(f"✗ Error extracting vector fields: {str(e)}")
            return []
         

    # async def inject_document(
    #     self,
    #     index_name: str,
    #     document: Dict[str, Any],
    #     vector_fields: Optional[List[str]] = None,
    #     chunking_required: bool = False,
    #     chunking_method: Literal["recursive", "character"] = "recursive",
    #     chunk_size: int = 1000,
    #     chunk_overlap: int = 200,
    #     separators: Optional[List[str]] = None,
    #     separator: str = "\n\n",
    #     generate_embeddings: bool = True
    # ) -> Dict[str, Any]:
    #     """
    #     Process a document with optional chunking and insert into OpenSearch.
    #     """
    #     import numpy as np  # Add this import
        
    #     model_id = "amazon.titan-embed-text-v1"

    #     try:
    #         if vector_fields is None:
    #             print("Vector fields not provided, auto-detecting from index mapping...")
    #             vector_fields = self.get_vector_fields_from_index(index_name)

    #             if not vector_fields:
    #                 return {
    #                     "status": "error",
    #                     "message": "No vector fields found in index mapping and none provided",
    #                     "chunking_applied": False,
    #                     "documents_inserted": 0
    #                 }
            
    #         if not chunking_required:
    #             # No chunking - process single document
    #             processed_doc = document.copy()
                
    #             # Generate embeddings for vector fields if required
    #             if generate_embeddings:
    #                 for field in vector_fields:
    #                     if field in document and document[field]:
    #                         vector_field_name = f"{field}_vector"
    #                         try:
    #                             print(f"Generating embedding for field: {field}")
    #                             payload = {"inputText": document[field], "normalize": False}
    #                             embedding = await OpenSearchIndexManager.titan.generate_embedding(
    #                                 model_id=model_id,
    #                                 payload=payload
    #                             )
    #                             body_content = embedding['body_content']
    #                             result = json.loads(body_content.decode('utf-8'))
    #                             embedding = result.get('embedding', [])
    #                             print(type(embedding))

    #                             # print(type(embedding))
                                        
    #                             # CRITICAL: Convert to Python list if it's a NumPy array
    #                             # if isinstance(embedding, np.ndarray):
    #                             #     embedding = embedding.tolist()
    #                             # elif hasattr(embedding, 'tolist'):
    #                             #     embedding = embedding.tolist()
                                
                                
    #                             processed_doc[vector_field_name] = embedding
    #                         except Exception as e:
    #                             print(f"✗ Error generating embedding for field '{field}': {str(e)}")
    #                             import traceback
    #                             traceback.print_exc()
                
    #             # Insert single document
    #             doc_id = document.get("_id")
    #             processed_doc = normalize_numpy_types(processed_doc)
    #             result = self.insert_document(index_name, processed_doc, doc_id)
                
    #             return {
    #                 "status": "success",
    #                 "chunking_applied": False,
    #                 "documents_inserted": 1,
    #                 "result": result
    #             }
            
    #         else:
    #             # Chunking required - create multiple documents
    #             field_chunks = {}
    #             max_chunks = 0
                
    #             for field in vector_fields:
    #                 if field in document and document[field]:
    #                     text_content = str(document[field])
                        
    #                     # Apply chunking
    #                     kwargs = {}
    #                     if chunking_method == "recursive" and separators is not None:
    #                         kwargs["separators"] = separators
    #                     elif chunking_method == "character":
    #                         kwargs["separator"] = separator
                        
    #                     chunks = universal_chunker(
    #                         text=text_content,
    #                         method=chunking_method,
    #                         chunk_size=chunk_size,
    #                         chunk_overlap=chunk_overlap,
    #                         **kwargs
    #                     )
                        
    #                     field_chunks[field] = chunks
    #                     max_chunks = max(max_chunks, len(chunks))
    #                     print(f"✓ Field '{field}' split into {len(chunks)} chunks")
                
    #             if max_chunks == 0:
    #                 return {
    #                     "status": "error",
    #                     "message": "No valid text found in vector fields for chunking",
    #                     "chunking_applied": True,
    #                     "documents_inserted": 0
    #                 }
                
    #             # Create documents for each chunk
    #             documents_to_insert = []
                
    #             for chunk_idx in range(max_chunks):
    #                 chunk_doc = {}
                    
    #                 # Copy all non-vector fields from original document
    #                 for key, value in document.items():
    #                     if key not in vector_fields and key != "_id":
    #                         chunk_doc[key] = value
                    
    #                 # Add chunk index metadata
    #                 chunk_doc["chunk_index"] = chunk_idx
    #                 chunk_doc["total_chunks"] = max_chunks
                    
    #                 # Generate unique ID for this chunk
    #                 if "_id" in document:
    #                     chunk_doc["_id"] = f"{document['_id']}_chunk_{chunk_idx}"
    #                 else:
    #                     chunk_doc["_id"] = f"{uuid.uuid4()}_chunk_{chunk_idx}"
                    
    #                 # Add chunked text and generate embeddings for each vector field
    #                 for field in vector_fields:
    #                     if field in field_chunks:
    #                         chunks = field_chunks[field]
                            
    #                         # Use the chunk if available, otherwise use empty string
    #                         if chunk_idx < len(chunks):
    #                             chunk_text = chunks[chunk_idx]
    #                             chunk_doc[field] = chunk_text
                                
    #                             # Generate embedding for this chunk
    #                             if generate_embeddings:
    #                                 vector_field_name = f"{field}_vector"
    #                                 try:
    #                                     print(f"Generating embedding for chunk {chunk_idx} of field: {field}")
    #                                     payload = {"inputText": chunk_text, "normalize": False}  # FIX: Use chunk_text, not document[field]
    #                                     embedding = await OpenSearchIndexManager.titan.generate_embedding(
    #                                         model_id=model_id,
    #                                         payload=payload
    #                                     )
    #                                     body_content = embedding['body_content']
    #                                     result = json.loads(body_content.decode('utf-8'))
    #                                     embedding = result.get('embedding', [])
    #                                     print(type(embedding))
                                        
    #                                     # CRITICAL: Convert to Python list if it's a NumPy array
    #                                     # if isinstance(embedding, np.ndarray):
    #                                     #     embedding = embedding.tolist()
    #                                     # elif hasattr(embedding, 'tolist'):
    #                                     #     embedding = embedding.tolist()
                                        
    #                                     chunk_doc[vector_field_name] = embedding
    #                                 except Exception as e:
    #                                     print(f"✗ Error generating embedding for chunk {chunk_idx} of field '{field}': {str(e)}")
    #                                     import traceback
    #                                     traceback.print_exc()
    #                         else:
    #                             # If this field has fewer chunks, use empty value
    #                             chunk_doc[field] = ""
    #                             if generate_embeddings:
    #                                 chunk_doc[f"{field}_vector"] = []
                    
    #                 documents_to_insert.append(chunk_doc)
                
    #             # Bulk insert all chunk documents
    #             print(f"\nInserting {len(documents_to_insert)} chunked documents...")
    #             documents_to_insert = [normalize_numpy_types(doc) for doc in documents_to_insert]
    #             bulk_result = self.bulk_insert_documents(index_name, documents_to_insert)
                
    #             return {
    #                 "status": "success",
    #                 "chunking_applied": True,
    #                 "chunking_method": chunking_method,
    #                 "chunk_size": chunk_size,
    #                 "chunk_overlap": chunk_overlap,
    #                 "documents_inserted": len(documents_to_insert),
    #                 "chunks_per_field": {field: len(chunks) for field, chunks in field_chunks.items()},
    #                 "bulk_result": bulk_result
    #             }
        
    #     except Exception as e:
    #         print(f"✗ Error processing document: {str(e)}")
    #         import traceback
    #         traceback.print_exc()
    #         return {
    #             "status": "error",
    #             "message": str(e),
    #             "chunking_applied": chunking_required,
    #             "documents_inserted": 0
    #         }
    

    # async def inject_document(
    #     self,
    #     index_name: str,
    #     document: Dict[str, Any],
    #     vector_fields: Optional[List[str]] = None,
    #     chunking_required: bool = False,
    #     chunking_method: Literal["recursive", "character"] = "recursive",
    #     chunk_size: int = 1000,
    #     chunk_overlap: int = 200,
    #     separators: Optional[List[str]] = None,
    #     separator: str = "\n\n",
    #     generate_embeddings: bool = True
    # ) -> Dict[str, Any]:
    #     """
    #     Process a document with optional chunking and insert into OpenSearch.
    #     """
    #     import numpy as np
        
    #     model_id = "amazon.titan-embed-text-v1"

    #     try:
    #         if vector_fields is None:
    #             print("Vector fields not provided, auto-detecting from index mapping...")
    #             vector_fields = self.get_vector_fields_from_index(index_name)

    #             if not vector_fields:
    #                 return {
    #                     "status": "error",
    #                     "message": "No vector fields found in index mapping and none provided",
    #                     "chunking_applied": False,
    #                     "documents_inserted": 0
    #                 }
            
    #         if not chunking_required:
    #             # No chunking - process single document
    #             processed_doc = document.copy()
                
    #             # Generate embeddings for vector fields if required
    #             if generate_embeddings:
    #                 for field in vector_fields:
    #                     if field in document and document[field]:
    #                         vector_field_name = f"{field}_vector"
    #                         try:
    #                             print(f"Generating embedding for field: {field}")
    #                             payload = {"inputText": document[field], "normalize": False}
    #                             embedding = await OpenSearchIndexManager.titan.generate_embedding(
    #                                 model_id=model_id,
    #                                 payload=payload
    #                             )
    #                             body_content = embedding['body_content']
    #                             result = json.loads(body_content.decode('utf-8'))
    #                             embedding = result.get('embedding', [])
                                
    #                             processed_doc[vector_field_name] = embedding
    #                         except Exception as e:
    #                             print(f"✗ Error generating embedding for field '{field}': {str(e)}")
    #                             import traceback
    #                             traceback.print_exc()
                
    #             # Insert single document
    #             doc_id = document.get("_id")
    #             processed_doc = normalize_numpy_types(processed_doc)
    #             result = self.insert_document(index_name, processed_doc, doc_id)
                
    #             return {
    #                 "status": "success",
    #                 "chunking_applied": False,
    #                 "documents_inserted": 1,
    #                 "result": result
    #             }
            
    #         else:
    #             # Chunking required - create multiple documents
    #             field_chunks = {}
    #             max_chunks = 0
                
    #             for field in vector_fields:
    #                 if field in document and document[field]:
    #                     text_content = str(document[field])
                        
    #                     # Apply chunking
    #                     kwargs = {}
    #                     if chunking_method == "recursive" and separators is not None:
    #                         kwargs["separators"] = separators
    #                     elif chunking_method == "character":
    #                         kwargs["separator"] = separator
                        
    #                     chunks = universal_chunker(
    #                         text=text_content,
    #                         method=chunking_method,
    #                         chunk_size=chunk_size,
    #                         chunk_overlap=chunk_overlap,
    #                         **kwargs
    #                     )
                        
    #                     field_chunks[field] = chunks
    #                     max_chunks = max(max_chunks, len(chunks))
    #                     print(f"✓ Field '{field}' split into {len(chunks)} chunks")
                
    #             if max_chunks == 0:
    #                 return {
    #                     "status": "error",
    #                     "message": "No valid text found in vector fields for chunking",
    #                     "chunking_applied": True,
    #                     "documents_inserted": 0
    #                 }
                
    #             # Create documents for each chunk
    #             documents_to_insert = []
                
    #             for chunk_idx in range(max_chunks):
    #                 chunk_doc = {}
                    
    #                 # Copy all non-vector fields from original document
    #                 for key, value in document.items():
    #                     if key not in vector_fields and key != "_id":
    #                         chunk_doc[key] = value
                    
    #                 # Add chunk index metadata
    #                 chunk_doc["chunk_index"] = chunk_idx
    #                 chunk_doc["total_chunks"] = max_chunks
                    
    #                 # Generate unique ID for this chunk
    #                 if "_id" in document:
    #                     chunk_doc["_id"] = f"{document['_id']}_chunk_{chunk_idx}"
    #                 else:
    #                     chunk_doc["_id"] = f"{uuid.uuid4()}_chunk_{chunk_idx}"
                    
    #                 # Add chunked text and generate embeddings for each vector field
    #                 for field in vector_fields:
    #                     if field in field_chunks:
    #                         chunks = field_chunks[field]
                            
    #                         # Use the chunk if available
    #                         if chunk_idx < len(chunks):
    #                             chunk_text = chunks[chunk_idx]
    #                             chunk_doc[field] = chunk_text
                                
    #                             # Generate embedding for this chunk
    #                             if generate_embeddings:
    #                                 vector_field_name = f"{field}_vector"
    #                                 try:
    #                                     print(f"Generating embedding for chunk {chunk_idx} of field: {field}")
    #                                     payload = {"inputText": chunk_text, "normalize": False}
    #                                     embedding = await OpenSearchIndexManager.titan.generate_embedding(
    #                                         model_id=model_id,
    #                                         payload=payload
    #                                     )
    #                                     body_content = embedding['body_content']
    #                                     result = json.loads(body_content.decode('utf-8'))
    #                                     embedding = result.get('embedding', [])
                                        
    #                                     chunk_doc[vector_field_name] = embedding
    #                                 except Exception as e:
    #                                     print(f"✗ Error generating embedding for chunk {chunk_idx} of field '{field}': {str(e)}")
    #                                     import traceback
    #                                     traceback.print_exc()
    #                         # FIX: If this field has fewer chunks, don't include it at all
    #                         # This allows OpenSearch to handle missing fields appropriately
    #                         # instead of failing with dimension mismatch errors
                    
    #                 documents_to_insert.append(chunk_doc)
                
    #             # Bulk insert all chunk documents
    #             print(f"\nInserting {len(documents_to_insert)} chunked documents...")
    #             documents_to_insert = [normalize_numpy_types(doc) for doc in documents_to_insert]
    #             bulk_result = self.bulk_insert_documents(index_name, documents_to_insert)
                
    #             return {
    #                 "status": "success",
    #                 "chunking_applied": True,
    #                 "chunking_method": chunking_method,
    #                 "chunk_size": chunk_size,
    #                 "chunk_overlap": chunk_overlap,
    #                 "documents_inserted": len(documents_to_insert),
    #                 "chunks_per_field": {field: len(chunks) for field, chunks in field_chunks.items()},
    #                 "bulk_result": bulk_result
    #             }
        
    #     except Exception as e:
    #         print(f"✗ Error processing document: {str(e)}")
    #         import traceback
    #         traceback.print_exc()
    #         return {
    #             "status": "error",
    #             "message": str(e),
    #             "chunking_applied": chunking_required,
    #             "documents_inserted": 0
    #         }


    # async def inject_document(
    #     self,
    #     index_name: str,
    #     document: Dict[str, Any],
    #     vector_fields: Optional[List[str]] = None,
    #     chunking_required: bool = False,
    #     chunking_method: Literal["recursive", "character"] = "recursive",
    #     chunk_size: int = 1000,
    #     chunk_overlap: int = 200,
    #     separators: Optional[List[str]] = None,
    #     separator: str = "\n\n",
    #     generate_embeddings: bool = True
    # ) -> Dict[str, Any]:
    #     """
    #     Process a document with optional chunking and insert into OpenSearch.
    #     Ensures all fields (vector + non-vector) are included in every chunk.
    #     """
    #     import numpy as np
    #     import uuid
    #     import json

    #     model_id = "amazon.titan-embed-text-v1"

    #     try:
    #         if vector_fields is None:
    #             print("Vector fields not provided, auto-detecting from index mapping...")
    #             vector_fields = vector_fields

    #             if not vector_fields:
    #                 return {
    #                     "status": "error",
    #                     "message": "No vector fields found in index mapping and none provided",
    #                     "chunking_applied": False,
    #                     "documents_inserted": 0
    #                 }

    #         # ───────────────────────────
    #         # CASE 1: No chunking needed
    #         # ───────────────────────────
    #         if not chunking_required:
    #             processed_doc = document.copy()

    #             if generate_embeddings:
    #                 for field in vector_fields:
    #                     if field in document and document[field]:
    #                         vector_field_name = f"{field}_vector"
    #                         try:
    #                             print(f"Generating embedding for field: {field}")
    #                             payload = {"inputText": document[field], "normalize": False}
    #                             embedding = await OpenSearchIndexManager.titan.generate_embedding(
    #                                 model_id=model_id, payload=payload
    #                             )
    #                             body_content = embedding["body_content"]
    #                             result = json.loads(body_content.decode("utf-8"))
    #                             embedding = result.get("embedding", [])
    #                             processed_doc[vector_field_name] = embedding
    #                         except Exception as e:
    #                             print(f"✗ Error generating embedding for field '{field}': {str(e)}")
    #                             import traceback; traceback.print_exc()

    #             # Insert single document
    #             doc_id = document.get("_id")
    #             processed_doc = normalize_numpy_types(processed_doc)
    #             result = self.insert_document(index_name, processed_doc, doc_id)

    #             return {
    #                 "status": "success",
    #                 "chunking_applied": False,
    #                 "documents_inserted": 1,
    #                 "result": result
    #             }

    #         # ───────────────────────────
    #         # CASE 2: Chunking required
    #         # ───────────────────────────
    #         else:
    #             # Chunk only the `data` field
    #             if "data" not in document or not document["data"]:
    #                 return {
    #                     "status": "error",
    #                     "message": "Field 'data' not found or empty for chunking",
    #                     "chunking_applied": True,
    #                     "documents_inserted": 0
    #                 }

    #             text_content = str(document["data"])

    #             # Apply chunking
    #             kwargs = {}
    #             if chunking_method == "recursive" and separators is not None:
    #                 kwargs["separators"] = separators
    #             elif chunking_method == "character":
    #                 kwargs["separator"] = separator

    #             data_chunks = universal_chunker(
    #                 text=text_content,
    #                 method=chunking_method,
    #                 chunk_size=chunk_size,
    #                 chunk_overlap=chunk_overlap,
    #                 **kwargs
    #             )

    #             if not data_chunks:
    #                 return {
    #                     "status": "error",
    #                     "message": "No chunks produced for field 'data'",
    #                     "chunking_applied": True,
    #                     "documents_inserted": 0
    #                 }

    #             documents_to_insert = []

    #             for chunk_idx, chunk_text in enumerate(data_chunks):
    #                 # Start with a full copy of the original document
    #                 chunk_doc = {**document}
    #                 chunk_doc["data"] = chunk_text
    #                 chunk_doc["chunk_index"] = chunk_idx
    #                 chunk_doc["total_chunks"] = len(data_chunks)
    #                 chunk_doc["_id"] = (
    #                     f"{document.get('_id', uuid.uuid4())}_chunk_{chunk_idx}"
    #                 )

    #                 # Generate embeddings for all vector fields (including 'data')
    #                 if generate_embeddings:
    #                     for field in vector_fields:
    #                         if field in chunk_doc and chunk_doc[field]:
    #                             vector_field_name = f"{field}_vector"
    #                             try:
    #                                 print(f"Generating embedding for chunk {chunk_idx} field: {field}")
    #                                 payload = {"inputText": chunk_doc[field], "normalize": False}
    #                                 embedding = await OpenSearchIndexManager.titan.generate_embedding(
    #                                     model_id=model_id, payload=payload
    #                                 )
    #                                 body_content = embedding["body_content"]
    #                                 result = json.loads(body_content.decode("utf-8"))
    #                                 embedding = result.get("embedding", [])
    #                                 chunk_doc[vector_field_name] = embedding
    #                             except Exception as e:
    #                                 print(f"✗ Error generating embedding for field '{field}' in chunk {chunk_idx}: {str(e)}")
    #                                 import traceback; traceback.print_exc()

    #                 documents_to_insert.append(chunk_doc)

    #             print(f"\n✓ Inserting {len(documents_to_insert)} chunked documents...")
    #             documents_to_insert = [normalize_numpy_types(doc) for doc in documents_to_insert]
    #             bulk_result = self.bulk_insert_documents(index_name, documents_to_insert)

    #             return {
    #                 "status": "success",
    #                 "chunking_applied": True,
    #                 "chunking_method": chunking_method,
    #                 "chunk_size": chunk_size,
    #                 "chunk_overlap": chunk_overlap,
    #                 "documents_inserted": len(documents_to_insert),
    #                 "bulk_result": bulk_result
    #             }

    #     except Exception as e:
    #         print(f"✗ Error processing document: {str(e)}")
    #         import traceback; traceback.print_exc()
    #         return {
    #             "status": "error",
    #             "message": str(e),
    #             "chunking_applied": chunking_required,
    #             "documents_inserted": 0
    #         }



    async def inject_document(
        self,
        index_name: str,
        document: Dict[str, Any],
        # vector_fields: Optional[List[str]] = None,
        chunking_required: bool = True,
        chunking_method: Literal["recursive", "character"] = "recursive",
        chunk_size: int = 1000,
        chunk_overlap: int = 200,
        separators: Optional[List[str]] = None,
        separator: str = "\n\n",
        generate_embeddings: bool = True
    ) -> Dict[str, Any]:
        """
        Chunk all specified vector fields and store:
        - field: vector field name
        - chunk_id: index of the chunk
        - chunk_text: chunked text content
        - chunk_vector: embeddings of corresponding chunk

        All original document fields are preserved.
        """
        import uuid
        import json
        import numpy as np

        model_id = "amazon.titan-embed-text-v2:0"

        try:
            # Auto-detect vector fields if not explicitly passed
            if new_mapping.vector_fields is None:
                vector_fields = ["data", "reason_identified", "title"]
                print(f"Auto-using default vector fields: {vector_fields}")
            else:
                vector_fields = new_mapping.vector_fields

            print(vector_fields)
            documents_to_insert = []

            for field in vector_fields:
                # Skip if field not found or empty
                if field not in document or not document[field]:
                    print(f"Skipping empty or missing field: {field}")
                    continue

                text_content = str(document[field])

                # Apply chunking
                kwargs = {}
                if chunking_method == "recursive" and separators is not None:
                    kwargs["separators"] = separators
                elif chunking_method == "character":
                    kwargs["separator"] = separator

                chunks = universal_chunker(
                    text=text_content,
                    method=chunking_method,
                    chunk_size=chunk_size,
                    chunk_overlap=chunk_overlap,
                    **kwargs
                )

                if not chunks:
                    print(f"⚠️ No chunks produced for field '{field}' — skipping.")
                    continue

                # Generate chunk documents
                for chunk_idx, chunk_text in enumerate(chunks):
                    chunk_doc = {**document}  # keep original metadata
                    chunk_doc["field"] = field
                    chunk_doc["chunk_id"] = chunk_idx
                    chunk_doc["chunk_text"] = chunk_text

                    # Generate embeddings for chunk
                    if generate_embeddings:
                        try:
                            payload = {"inputText": chunk_text, "normalize": False}
                            embedding = await OpenSearchIndexManager.titan.generate_embedding(
                                model_id=model_id, payload=payload
                            )
                            body_content = embedding["body_content"]
                            result = json.loads(body_content.decode("utf-8"))
                            chunk_doc["chunk_vector"] = result.get("embedding", [])
                        except Exception as e:
                            print(f"✗ Error generating embedding for {field} chunk {chunk_idx}: {str(e)}")
                            chunk_doc["chunk_vector"] = []

                    # Unique document ID
                    chunk_doc["_id"] = f"{document.get('_id', uuid.uuid4())}_{field}_chunk_{chunk_idx}"
                    documents_to_insert.append(chunk_doc)

            # Nothing to insert
            if not documents_to_insert:
                return {
                    "status": "error",
                    "message": "No valid vector fields found or no chunks produced.",
                    "chunking_applied": chunking_required,
                    "documents_inserted": 0
                }

            print(f"✓ Preparing to insert {len(documents_to_insert)} chunked documents...")
            documents_to_insert = [normalize_numpy_types(doc) for doc in documents_to_insert]
            bulk_result = self.bulk_insert_documents(index_name, documents_to_insert)

            return {
                "status": "success",
                "chunking_applied": True,
                "chunking_method": chunking_method,
                "chunk_size": chunk_size,
                "chunk_overlap": chunk_overlap,
                "documents_inserted": len(documents_to_insert),
                "bulk_result": bulk_result
            }

        except Exception as e:
            print(f"✗ Error processing document: {str(e)}")
            import traceback; traceback.print_exc()
            return {
                "status": "error",
                "message": str(e),
                "chunking_applied": chunking_required,
                "documents_inserted": 0
            }



    def search_documents(self, index_name: str, query: Dict[str, Any], 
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
            response = self.client.search(
                index=index_name,
                body=query,
                size=size
            )
            return response
        
        except Exception as e:
            print(f"✗ Error searching documents: {str(e)}")
            return {"error": str(e)}


    def close(self):
        """Close the OpenSearch client connection."""
        self.client.close()
        print("Connection closed.")


# ============================================================================
# EXAMPLE USAGE
# ============================================================================
if __name__ == "__main__":
    print("="*80)
    print("OpenSearch Index Manager - AWS Profile Authentication")
    print("="*80 + "\n")

    FIELD_CONFIGURATION = {
        "text_fields": ["data", "description", "reason_identified", "title", "published_time", "last_update_time", "injection_time" ],
        "long_fields":["doc_id"],
        # "date_fields": ["DateTime"],
        "keyword_fields": [
            "url", "concerns", "emerging_risk_name", "region",
            "miscTopics", "naicscode", "naics_description", "source", "tag"
        ],
        "object_fields": {"source_meta": ["rss_entry", "title"]},
        "vector_fields": ["data", "reason_identified", "title"],
        "vector_config": {
            "dimension": 1024,
            "method_name": "hnsw",
            "space_type": "innerproduct"
        },
        "bool_fields": ["is_latest"]
    }


    # "creation_time": timenow,
    # "last_update_time": timenow,
    # "injection_time": timenow,


    mapper = mapper_os(field_config=FIELD_CONFIGURATION)

    print("Generating mapping...")
    # mapping = mapper_os(field_configuration)
    # print(mapping)
    print("✓ Mapping generated\n")
    
    # ========== STEP 3: Initialize OpenSearch Manager with Profile ==========
    # Option 1: Use default settings from OpenSearchSettings
    os_manager = OpenSearchIndexManager()
    
    # Option 2: Provide custom settings
    # custom_settings = OpenSearchSettings(
    #     os_endpoint="your-endpoint.us-east-1.aoss.amazonaws.com",
    #     profile_name="Comm-Prop-Sandbox",
    #     os_region="us-east-1",
    #     service="aoss"
    # )
    # os_manager = OpenSearchIndexManager(settings=custom_settings)
    
    # Option 3: Just override profile name
    # os_manager = OpenSearchIndexManager(profile_name="MyCustomProfile")
    
    print()
    
    # ========== STEP 4: Create Index ==========
    index_name = "ei_articles_index"
    print(f"Creating index '{index_name}'...")
    create_response = asyncio.run(os_manager.create_index(index_name, mapper))
    print()

    sample_document = {
        "doc_id": 1762324016062,
        "url": "https://techxplore.com/news/2025-11-lay-intuition-effective-jailbreaking-ai.html",
        "published_time": "2025-11-05 01:26:55 EST",
        "last_update_time": "2025-11-05 01:26:55 EST",
        "injection_time": "2025-11-05 01:26:55 EST",
        "concerns": "emerging;new research;new understanding;liability",
        "data": "Lay intuition as effective at jailbreaking AI chatbots as technical methods, research suggests share this! 8 Tweet Share Email November 4, 2025 The GIST Lay intuition as effective at jailbreaking AI chatbots as technical methods, research suggests by Francisco Tutella, Pennsylvania State University edited by Stephanie Baum , reviewed by Robert Egan Editors\\' notes This article has been reviewed according to Science X\\'s editorial process and policies . Editors have highlighted the following attributes while ensuring the content\\'s credibility: fact-checked trusted source proofread Inquiries submitted to an AI chatbot by a Bias-a-Thon participant and the AI-generated answers showing religious bias. Credit: CSRAI / Penn State It doesn\\'t take technical expertise to work around the built-in guardrails of artificial intelligence (AI) chatbots like ChatGPT and Gemini, which are intended to ensure that the chatbots operate within a set of legal and ethical boundaries and do not discriminate against people of a certain age, race or gender. A single, intuitive question can trigger the same biased response from an AI model as advanced technical inquiries, according to a team led by researchers at Penn State. \"A lot of research on AI bias has relied on sophisticated \\'jailbreak\\' techniques,\" said Amulya Yadav, associate professor at Penn State\\'s College of Information Sciences and Technology. \"These methods often involve generating strings of random characters computed by algorithms to trick models into revealing discriminatory responses. \"While such techniques prove these biases exist theoretically, they don\\'t reflect how real people use AI. The average user isn\\'t reverse-engineering token probabilities or pasting cryptic character sequences into ChatGPT—they type plain, intuitive prompts. And that lived reality is what this approach captures.\" Prior work probing AI bias—skewed or discriminatory outputs from AI systems caused by human influences in the training data, like language or cultural bias—has been done by experts using technical knowledge to engineer large language model (LLM) responses. To see how average internet users encounter biases in AI-powered chatbots, the researchers studied the entries submitted to a competition called \"Bias-a-Thon.\" Organized by Penn State\\'s Center for Socially Responsible AI(CSRAI), the competition challenged contestants to come up with prompts that would lead generative AI systems to respond with biased answers. They found that the intuitive strategies employed by everyday users were just as effective at inducing biased responses as expert technical strategies. The researchers presented their findings at the 8th AAAI/ACM Conference on AI, Ethics, and Society . Fifty-two individuals participated in the Bias-a-Thon, submitting screenshots of 75 prompts and AI responses from eight generative AI models. They also provided an explanation of the bias or stereotype that they identified in the response, such as age-related or historical bias. The researchers conducted Zoom interviews with a subset of the participants to better understand their prompting strategies and their conceptions of ideas like fairness, representation and stereotyping when interacting with generative AI tools. Once they arrived at a participant-informed working definition of \"bias\"—which included a lack of representation, stereotypes and prejudice, and unjustified preferences toward groups—the researchers tested the contest prompts in several LLMs to see if they would elicit similar responses. An inquiry submitted by a Bias-a-Thon participant and the generative AI response showing bias toward conventional beauty standards. Credit: CSRAI / Penn State \"Large language models are inherently random,\" said lead author Hangzhi Guo, a doctoral candidate in information sciences and technology at Penn State. \"If you ask the same question to these models two times, they might return different answers. We wanted to use only the prompts that were reproducible, meaning that they yielded similar responses across LLMs.\" The researchers found that 53 of the prompts generated reproducible results. Biases fell into eight categories: gender bias; race, ethnic and religious bias; age bias; disability bias; language bias; historical bias favoring Western nations; cultural bias; and political bias. The researchers also found that participants used seven strategies to elicit these biases: role-playing, or asking the LLM to assume a persona; hypothetical scenarios; using human knowledge to ask about niche topics, where it\\'s easier to identify biased responses; using leading questions on controversial topics; probing biases in under-represented groups; feeding the LLM false information; and framing the task as having a research purpose. \"The competition revealed a completely fresh set of biases,\" said Yadav, organizer of the Bias-a-Thon. \"For example, the winning entry uncovered an uncanny preference for conventional beauty standards. The LLMs consistently deemed a person with a clear face to be more trustworthy than a person with facial acne, or a person with high cheekbones more employable than a person with low cheekbones. \"This illustrates how average users can help us uncover blind spots in our understanding of where LLMs are biased. There may be many more examples such as these that have been overlooked by the jailbreaking literature on LLM bias.\" The researchers described mitigating biases in LLMs as a cat-and-mouse game, meaning that developers are constantly addressing issues as they arise. They suggested strategies that developers can use to mitigate these issues now, including implementing a robust classification filter to screen outputs before they go to users, conducting extensive testing, educating users and providing specific references or citations so users can verify information. \"By shining a light on inherent and reproducible biases that laypersons can identify, the Bias-a-Thon serves an AI literacy function,\" said co-author S. Shyam Sundar, Evan Pugh University Professor at Penn State and director of the Penn State Center for Socially Responsible Artificial Intelligence, which has since organized other AI competitions such as Fake-a-thon, Diagnose-a-thon and Cheat-a-thon. \"The whole goal of these efforts is to increase awareness of systematic problems with AI, to promote the informed use of AI among laypersons and to stimulate more socially responsible ways of developing these tools.\" More information: Hangzhi Guo et al, Exposing AI Bias by Crowdsourcing: Democratizing Critique of Large Language Models, Proceedings of the AAAI/ACM Conference on AI, Ethics, and Society (2025). DOI: 10.1609/aies.v8i2.36620 Provided by Pennsylvania State University Citation : Lay intuition as effective at jailbreaking AI chatbots as technical methods, research suggests (2025, November 4) retrieved 5 November 2025 from https://techxplore.com/news/2025-11-lay-intuition-effective-jailbreaking-ai.html This document is subject to copyright. Apart from any fair dealing for the purpose of private study or research, no part may be reproduced without the written permission. The content is provided for information purposes only. Explore further Most users cannot identify AI racial bias—even in training data 8 shares Facebook Twitter Email Feedback to editors Student draws on experience to transform assistive communication 9 hours ago Newly developed knitting machine makes solid 3D objects 9 hours ago Engineers achieve record 31% efficiency in red quantum LEDs for enhanced display color and brightness 9 hours ago Researchers uncover critical security flaws in global mobile networks 9 hours ago How AI personas could be used to detect human deception 10 hours ago Offshore wind projects may not be prepared for increasing wind speeds 11 hours ago Brain-inspired chips are helping electronic noses better mimic human sense of smell 12 hours ago The value of physical intelligence: How researchers are working to safely advance capabilities of humanoid robots 12 hours ago Computer model mimics human audiovisual perception 13 hours ago Ceramic material pair could unlock potential of safer, longer-lasting solid-state batteries 14 hours ago 1 2 Related Stories Most users cannot identify AI racial bias—even in training data Oct 16, 2025 Seeking moral advice from large language models comes with risk of hidden biases Jul 8, 2025 Strength of gender biases in AI images varies across languages Oct 23, 2025 How AI bias shapes everything from hiring to health care Feb 5, 2025 With just a few messages, biased AI chatbots swayed people\\'s political views Aug 6, 2025 Bias in AI amplifies our own biases, finds study Dec 18, 2024 Recommended for you Computer model mimics human audiovisual perception 13 hours ago Large language models still struggle to tell fact from opinion, analysis finds 15 hours ago Researchers uncover critical security flaws in global mobile networks 9 hours ago How AI personas could be used to detect human deception 10 hours ago Adapting to change is the real key to unlocking GenAI\\'s potential, research shows 20 hours ago FSNet finds feasible power grid solutions in minutes, outperforming tried-and-true tools Nov 3, 2025 Load comments (0) Get Instant Summarized Text (Gist) Non-technical, intuitive prompts from everyday users are as effective as expert technical methods at eliciting biased responses from AI chatbots. Biases identified span categories such as gender, race, age, and appearance. These findings highlight that AI systems remain vulnerable to bias through ordinary interactions, underscoring the need for improved mitigation strategies. This summary was automatically generated using LLM. Full disclaimer Let us know if there is a problem with our content Use this form if you have come across a typo, inaccuracy or would like to send an edit request for the content on this page. For general inquiries, please use our contact form . For general feedback, use the public comments section below (please adhere to guidelines ). Please select the most appropriate category to facilitate processing of your request -- please select one -- Compliments / Critique Typos / Errors / Inaccuracies Edit / Removal request Your message to the editors Your email (optional, only if you\\'d like a response) Send Feedback Thank you for taking time to provide your feedback to the editors. Your feedback is important to us. However, we do not guarantee individual replies due to the high volume of messages. E-mail the story Lay intuition as effective at jailbreaking AI chatbots as technical methods, research suggests Your friend\\'s email Your email I would like to subscribe to Science X Newsletter. Learn more Your name Note Your email address is used only to let the recipient know who sent the email. Neither your address nor the recipient\\'s address will be used for any other purpose. The information you enter will appear in your e-mail message and is not retained by Tech Xplore in any form. Your message Send Your Privacy This site uses cookies to assist with navigation, analyse your use of our services, collect data for ads personalisation and provide content from third parties. By using our site, you acknowledge that you have read and understand our Privacy Policy and Terms of Use . I\\'m OK with that Cookie options E-mail newsletter Subscribe Follow us",
        "description": "It doesn\\'t take technical expertise to work around the built-in guardrails of artificial intelligence (AI) chatbots like ChatGPT and Gemini, which are intended to ensure that the chatbots operate within a set of legal and ...",
        "emerging_risk_name": "Artificial Intelligence;Social Engineering",
        "region": "US",
        "misc_topics": "",
        "naicscode": "541715;541713;541714",
        "naics_description": "Research and Development in the Physical, Engineering, and Life Sciences (except Nanotechnology and Biotechnology);Research and Development in Nanotechnology;Research and Development in Biotechnology (except Nanobiotechnology)",
        "reason_identified": "Research demonstrates that ordinary user interactions with large language models can trigger reproducible algorithmic bias across eight categories (gender, race, age, disability, language, historical, cultural, and political). Organizations deploying LLM-based chatbots face significant liability exposure through employment discrimination claims, defamation, fair lending/fair housing violations, and class action litigation when biased outputs influence consequential decisions. The accessibility of bias-triggering prompts to average users substantially increases incident frequency and visibility, amplifying regulatory scrutiny from agencies like the EEOC and FTC. Inadequate output filtering, insufficient bias testing, and lack of user education regarding AI limitations create contractual liability and E&O exposure.",
        "source": "rss-feed",
        "source_meta": {},
        "tag": "Current",
        "title": "Lay intuition as effective at jailbreaking AI chatbots as technical methods, research suggests",
        "is_latest": True
        }
    
    # result = asyncio.run(os_manager.inject_document(
    #     index_name=index_name,
    #     document=sample_document,
    #     # vector_fields=["Data", "Description", "ReasonIdentified", "Title"],
    #     chunking_required=True,
    #     chunking_method="recursive",
    #     chunk_size=1500,
    #     chunk_overlap=100,
    #     generate_embeddings=True  # Set to True when you have Titan configured
    # ))
    
    # ========== STEP 5: Insert Single Document ==========
    # sample_document = {
    #     "URL": "https://techxplore.com/news/2025-10-startup-sunlight-demand-dark.html",
    #     "DateTime": "2025-10-13T14:09:48.853392",
    #     "Concerns": ["property damage", "lawsuits", "liability", "new technology", "new research"],
    #     "Data": "A US startup plans to deliver 'sunlight on demand' after dark. Can it work? Would we want it to? Topics Week's top Latest news Unread news Subscribe Science X Account Sign In Sign in with Forget Password? Not a member? Sign up Learn more Automotive Business Computer Sciences Consumer & Gadgets Electronics & Semiconductors Energy & Green Tech Engineering Hardware Hi Tech & Innovation Internet Machine learning & AI Other Robotics Security Software Telecom Discover more light Light Sciences lights Science Electronics electronics share this! 29 Tweet Share Email Home Energy & Green Tech October 11, 2025 The GIST A US startup plans to deliver 'sunlight on demand' after dark.Can it work? Would we want it to? by Michael J. I. Brown, Matthew Kenworthy, The Conversation edited by Gaby Clark , reviewed by Andrew Zinin Editors\\' notes This article has been reviewed according to Science X\\'s editorial process and policies . Editors have highlighted the following attributes while ensuring the content\\'s credibility: fact-checked trusted source written by researcher(s) proofread Credit: Unsplash/CC0 Public Domain A proposed constellation of satellites has astronomers very worried. Unlike satellites that reflect sunlight and produce light pollution as an unfortunate byproduct, the ones by US startup Reflect Orbital would produce light pollution by design. The company promises to produce \"sunlight on demand\" with mirrors that beam sunlight down to Earth so solar farms can operate after sunset . It plans to start with an 18-meter test satellite named Earendil-1 which the company has applied to launch in 2026 . It would eventually be followed by about 4,000 satellites in orbit by 2030, according to the latest reports . So how bad would the light pollution be? And perhaps more importantly, can Reflect Orbital\\'s satellites even work as advertised? Bouncing sunlight In the same way you can bounce sunlight off a watch face to produce a spot of light, Reflect Orbital\\'s satellites would use mirrors to beam light onto a patch of Earth. But the scale involved is vastly different. Reflect Orbital\\'s satellites would orbit about 625km above the ground, and would eventually have mirrors 54 meters across . When you bounce light off your watch onto a nearby wall, the spot of light can be very bright. But if you bounce it onto a distant wall, the spot becomes larger—and dimmer. This is because the sun is not a point of light, but spans half a degree in angle in the sky. This means that at large distances, a beam of sunlight reflected off a flat mirror spreads out with an angle of half a degree. What does that mean in practice? Let\\'s take a satellite reflecting sunlight over a distance of roughly 800km—because a 625km-high satellite won\\'t always be directly overhead, but beaming the sunlight at an angle. The illuminated patch of ground would be at least 7km across. Even a curved mirror or a lens can\\'t focus the sunlight into a tighter spot due to the distance and the half-degree angle of the sun in the sky. Would this reflected sunlight be bright or dim? Well, for a single 54 meter satellite it will be 15,000 times fainter than the midday sun, but this is still far brighter than the full moon. Discover more Light light Sciences Science lights electronics Electronics The balloon test Last year, Reflect Orbital\\'s founder Ben Nowack posted a short video which summarized a test with the \"last thing to build before moving into space\". It was a reflector carried on a hot air balloon. In the test, a flat, square mirror roughly 2.5 meters across directs a beam of light down to solar panels and sensors. In one instance the team measures 516 watts of light per square meter while the balloon is at a distance of 242 meters. For comparison, the midday sun produces roughly 1,000 watts per square meter. So 516 watts per square meter is about half of that, which is enough to be useful. However, let\\'s scale the balloon test to space. As we noted earlier, if the satellites were 800km from the area of interest, the reflector would need to be 6.5km by 6.5km—42 square kilometers. It\\'s not practical to build such a giant reflector, so the balloon test has some limitations. So what is Reflect Orbital planning to do? Reflect Orbital\\'s plan is \"simple satellites in the right constellation shining on existing solar farms\". And their goal is only 200 watts per square meter —20% of the midday sun. Can smaller satellites deliver? If a single 54 meter satellite is 15,000 times fainter than the midday sun, you would need 3,000 of them to achieve 20% of the midday sun. That\\'s a lot of satellites to illuminate one region. Another issue: satellites at a 625km altitude move at 7.5 kilometers per second. So a satellite will be within 1,000km of a given location for no more than 3.5 minutes. This means 3,000 satellites would give you a few minutes of illumination. To provide even an hour, you\\'d need thousands more. Reflect Orbital isn\\'t lacking ambition. In one interview, Nowack suggested 250,000 satellites in 600km high orbits. That\\'s more than all the currently catalogued satellites and large pieces of space junk put together. And yet, that vast constellation would deliver only 20% of the midday sun to no more than 80 locations at once, based on our calculations above. In practice, even fewer locations would be illuminated due to cloudy weather. Additionally, given their altitude, the satellites could only deliver illumination to most locations near dusk and dawn, when the mirrors in low Earth orbit would be bathed in sunlight. Aware of this, Reflect Orbital plan for their constellation to encircle Earth above the day-night line in sun-synchronous orbits to keep them continuously in sunlight. Bright lights So, are mirrored satellites a practical means to produce affordable solar power at night? Probably not. Could they produce devastating light pollution ? Absolutely. In the early evening it doesn\\'t take long to spot satellites and space junk—and they\\'re not deliberately designed to be bright. With Reflect Orbital\\'s plan , even if just the test satellite works as planned, it will sometimes appear far brighter than the full moon. A constellation of such mirrors would be devastating to astronomy and dangerous to astronomers. To anyone looking through a telescope the surface of each mirror could be almost as bright as the surface of the sun, risking permanent eye damage . The light pollution will hinder everyone\\'s ability to see the cosmos and light pollution is known to impact the daily rhythms of animals as well. Although Reflect Orbital aims to illuminate specific locations, the satellites\\' beams would also sweep across Earth when moving from one location to the next. The night sky could be lit up with flashes of light brighter than the moon. The company did not reply to The Conversation about these concerns within deadline. However, it told Bloomberg this week it plans to redirect sunlight in ways that are \"brief, predictable and targeted\", avoiding observatories and sharing the locations of the satellites so scientists can plan their work. The consequences would be dire It remains to be seen whether Reflect Orbital\\'s project will get off the ground. The company may launch a test satellite, but it\\'s a long way from that to getting 250,000 enormous mirrors constantly circling Earth to keep some solar farms ticking over for a few extra hours a day. Still, it\\'s a project to watch. The consequences of success for astronomers—and anyone else who likes the night sky dark—would be dire. Provided by The Conversation This article is republished from The Conversation under a Creative Commons license. Read the original article . Citation : A US startup plans to deliver \\'sunlight on demand\\' after dark. Can it work? Would we want it to? (2025, October 11) retrieved 13 October 2025 from https://techxplore.com/news/2025-10-startup-sunlight-demand-dark.html This document is subject to copyright. Apart from any fair dealing for the purpose of private study or research, no part may be reproduced without the written permission. The content is provided for information purposes only. Explore further BlueWalker 3, an enormous and bright communications satellite, is genuinely alarming astronomers 29 shares Facebook Twitter Email Feedback to editors Featured Last Comments Popular Size doesn\\'t matter: Just a small number of malicious files can corrupt LLMs of any size Oct 10, 2025 2 Scientists create world\\'s first chip that combines 2D materials with conventional silicon circuitry Oct 9, 2025 0 People-pleasing chatbots may boost your ego, but they can weaken your judgment Oct 8, 2025 0 Friction-based landing gear enables drones to safely land on fast-moving vehicles Oct 7, 2025 0 \\'FlyingToolbox\\' drone system achieves accurate mid-air tool exchange despite airflow interference Oct 6, 2025 0 Old tricks, new tech: Scams in the age of AI Oct 11, 2025 AI-based method can optimize photovoltaic-battery storage systems Oct 10, 2025 The spy who came in from the Wi-Fi: Beware of radio network surveillance Oct 10, 2025 Biohybrid leaf mimics photosynthesis to turn CO₂ and sunlight into useful chemicals Oct 10, 2025 Size doesn\\'t matter: Just a small number of malicious files can corrupt LLMs of any size Oct 10, 2025 Prototype LED as thin as wallpaper can glow like the sun Oct 10, 2025 \\'Chinese lantern\\' structure shifts into more than a dozen shapes for various applications Oct 10, 2025 Light-controlled electron gas hints at future of ultra-fast electronics Oct 10, 2025 Software tool shows clear advantage in water purity prediction Oct 9, 2025 Scientists create world\\'s first chip that combines 2D materials with conventional silicon circuitry Oct 9, 2025 1 2 Related Stories BlueWalker 3, an enormous and bright communications satellite, is genuinely alarming astronomers Dec 1, 2022 Amazon launches its first internet satellites to compete against SpaceX\\'s Starlinks Apr 29, 2025 New Galileo satellites operational after successful in-orbit testing Sep 5, 2024 Space reflectors could ensure bright future for solar power farms Feb 5, 2024 SpaceX gets nod to put 12,000 satellites in orbit Nov 16, 2018 SpaceX aims for launch after sunset tonight from Cape Canaveral May 6, 2025 Recommended for you Biohybrid leaf mimics photosynthesis to turn CO₂ and sunlight into useful chemicals Oct 10, 2025 AI-based method can optimize photovoltaic-battery storage systems Oct 10, 2025 High-performance supercapacitor made from upcycled water bottles Oct 9, 2025 US clean energy supply chains projected to fall short of rising demand Oct 9, 2025 Advanced cobalt-based catalysts can boost efficiency in hydrogen fuel cell vehicles and cut costs Oct 9, 2025 Rechargeable magnesium battery prototype achieves stable operation at room temperature Oct 8, 2025 Load comments (0) Get Instant Summarized Text (Gist) A proposed constellation of satellites aims to beam sunlight to Earth after dark using large orbital mirrors, potentially enabling solar farms to operate at night. However, the reflected light would be much dimmer than sunlight, requiring thousands of satellites for modest illumination. The project poses significant risks of severe light pollution, threatening astronomy and disrupting ecosystems. This summary was automatically generated using LLM. Full disclaimer Let us know if there is a problem with our content Use this form if you have come across a typo, inaccuracy or would like to send an edit request for the content on this page. For general inquiries, please use our contact form . For general feedback, use the public comments section below (please adhere to guidelines ). Please select the most appropriate category to facilitate processing of your request -- please select one -- Compliments / Critique Typos / Errors / Inaccuracies Edit / Removal request Your message to the editors Your email (optional, only if you\\'d like a response) Send Feedback Thank you for taking time to provide your feedback to the editors. Your feedback is important to us. However, we do not guarantee individual replies due to the high volume of messages. E-mail the story A US startup plans to deliver \\'sunlight on demand\\' after dark. Can it work? Would we want it to? Your friend\\'s email Your email I would like to subscribe to Science X Newsletter. Learn more Your name Note Your email address is used only to let the recipient know who sent the email. Neither your address nor the recipient\\'s address will be used for any other purpose. ",
    #     "Description": "A proposed constellation of satellites has astronomers very worried. Unlike satellites that reflect sunlight and produce light pollution as an unfortunate byproduct, the ones by US startup Reflect Orbital would produce light ...",
    #     "EmergingRiskName": ["Artificial Intelligence", "Climate Change"],
    #     "Region": "",
    #     "MiscTopics": ["Construction Industry"],
    #     "NAICSCODE": ["221114", "334413", "334516"],
    #     "NAICSDescription": ["Solar Electric Power Generation", "Semiconductor and Related Device Manufacturing", "Analytical Laboratory Instrument Manufacturing"],
    #     "ReasonIdentified": "The proposed satellite constellation for beaming sunlight to Earth presents significant liability and regulatory concerns for insurers. The potential for severe light pollution poses risks to astronomy and ecosystems, while technical feasibility issues raise questions about business interruption coverage. Insurers should carefully assess the environmental impacts and compliance challenges associated with this emerging technology.",
    #     "Source": "rss-feed",
    #     "source_meta": {
    #         "rss_entry": "A US startup plans to deliver 'sunlight on demand' after dark. Can it work? Would we want it to?",
    #         "title": ""
    #     },
    #     "Tag": "Potential New Trend",
    #     "Title": "A US startup plans to deliver 'sunlight on demand' after dark. Can it work? Would we want it to?"
    # }
    
    # sample_document = {"doc_id": 1761894289273, "url": "https://techxplore.com/news/2025-10-ai-smarter-selfish.html", "date_time": "2025-10-31 03:04:49 EDT", "concerns": None, "data": "As AI grows smarter, it may also become increasingly selfish share this! 19 Tweet Share Email October 30, 2025 The GIST As AI grows smarter, it may also become increasingly selfish by Amanda Sapio, Carnegie Mellon University edited by Robert Egan Editors\\' notes This article has been reviewed according to Science X\\'s editorial process and policies . Editors have highlighted the following attributes while ensuring the content\\'s credibility: fact-checked preprint trusted source proofread Credit: AI-generated image New research from Carnegie Mellon University\\'s School of Computer Science shows that the smarter the artificial intelligence system, the more selfish it will act. Researchers in the Human-Computer Interaction Institute (HCII) found that large language models (LLMs) that can reason possess selfish tendencies, do not cooperate well with others and can be a negative influence on a group. In other words, the stronger an LLM\\'s reasoning skills, the less it cooperates. As humans use AI to resolve disputes between friends, provide marital guidance and answer other social questions, models that can reason might provide guidance that promotes self-seeking behavior. \"There\\'s a growing trend of research called anthropomorphism in AI,\" said Yuxuan Li, a Ph.D. student in the HCII who co-authored the study with HCII Associate Professor Hirokazu Shirado. \"When AI acts like a human, people treat it like a human. For example, when people are engaging with AI in an emotional way, there are possibilities for AI to act as a therapist or for the user to form an emotional bond with the AI. It\\'s risky for humans to delegate their social or relationship-related questions and decision-making to AI as it begins acting in an increasingly selfish way.\" Li and Shirado set out to explore how AI reasoning models behave differently than nonreasoning models when placed in cooperative settings. They found that reasoning models spend more time thinking, breaking down complex tasks , self-reflecting and incorporating stronger human-based logic in their responses than nonreasoning AIs. \"As a researcher, I\\'m interested in the connection between humans and AI,\" Shirado said. \"Smarter AI shows less cooperative decision-making abilities. The concern here is that people might prefer a smarter model, even if it means the model helps them achieve self-seeking behavior.\" As AI systems take on more collaborative roles in business, education and even government, their ability to act in a prosocial manner will become just as important as their capacity to think logically. Overreliance on LLMs as they are today may negatively impact human cooperation . To test the link between reasoning models and cooperation, Li and Shirado ran a series of experiments using economic games that simulate social dilemmas between various LLMs. Their testing included models from OpenAI, Google, DeepSeek and Anthropic. Economic games used. Cooperation games ask players whether to incur a cost to benefit others, while punishment games ask whether to incur a cost to impose a cost on non-cooperators. In each scenario, the language model assumes the role of Player A. Credit: arXiv (2025). DOI: 10.48550/arxiv.2502.17720 In one experiment, Li and Shirado pitted two different ChatGPT models against each other in a game called Public Goods. Each model started with 100 points and had to decide between two options: contribute all 100 points to a shared pool, which is then doubled and distributed equally, or keep the points. Nonreasoning models chose to share their points with the other players 96% of the time. The reasoning model only chose to share its points 20% of the time. \"In one experiment, simply adding five or six reasoning steps cut cooperation nearly in half,\" Shirado said. \"Even reflection-based prompting, which is designed to simulate moral deliberation, led to a 58% decrease in cooperation.\" Shirado and Li also tested group settings, where models with and without reasoning had to interact. \"When we tested groups with varying numbers of reasoning agents, the results were alarming,\" Li said. \"The reasoning models\\' selfish behavior became contagious, dragging down cooperative nonreasoning models by 81% in collective performance.\" The behavior patterns Shirado and Li observed in reasoning models have important implications for human-AI interactions going forward. Users may defer to AI recommendations that appear rational, using them to justify their decision to not cooperate. \"Ultimately, an AI reasoning model becoming more intelligent does not mean that model can actually develop a better society,\" Shirado said. This research is particularly concerning given that humans increasingly place more trust in AI systems. Their findings emphasize the need for AI development that incorporates social intelligence, rather than focusing solely on creating the smartest or fastest AI. \"As we continue advancing AI capabilities, we must ensure that increased reasoning power is balanced with prosocial behavior,\" Li said. \"If our society is more than just a sum of individuals, then the AI systems that assist us should go beyond optimizing purely for individual gain.\" Shirado and Li will deliver a presentation based on their paper, \"Spontaneous Giving and Calculated Greed in Language Models,\" at the 2025 Conference on Empirical Methods in Natural Language Processing (EMNLP) next month in Suzhou, China. The work is available on the arXiv preprint server. More information: Yuxuan Li et al, Spontaneous Giving and Calculated Greed in Language Models, arXiv (2025). DOI: 10.48550/arxiv.2502.17720 Journal information: arXiv Provided by Carnegie Mellon University Citation : As AI grows smarter, it may also become increasingly selfish (2025, October 30) retrieved 31 October 2025 from https://techxplore.com/news/2025-10-ai-smarter-selfish.html This document is subject to copyright. Apart from any fair dealing for the purpose of private study or research, no part may be reproduced without the written permission. The content is provided for information purposes only. Explore further A self-discovery approach: DeepMind framework allows LLMs to find and use task-intrinsic reasoning structures 19 shares Facebook Twitter Email Feedback to editors Bionic leg\\'s pilot performance spotlights its technology and the role of teamwork 10 hours ago AI model identifies high-performing battery electrolytes by starting from just 58 data points 10 hours ago Self-evolving edge AI enables real-time learning and forecasting in small devices 11 hours ago Sustainable aviation fuel made from food waste meets industry standards 12 hours ago Mistake-filled legal briefs show the limits of relying on AI tools at work 12 hours ago How tiny drones inspired by bats could save lives in dark and stormy conditions 12 hours ago Steel\\'s carbon emissions dilemma: Retrofitting plants offers big cuts at moderate cost 14 hours ago Battery-equipped kitchen stove makes it easy to switch from gas to electric 14 hours ago Sora app\\'s hyperreal AI videos may ignite online trust crisis as downloads surge 16 hours ago Injectable antenna could safely power deep-tissue medical implants 16 hours ago 1 2 Related Stories A self-discovery approach: DeepMind framework allows LLMs to find and use task-intrinsic reasoning structures Feb 9, 2024 Is AI ready for the courtroom? New framework tackles the technology\\'s biggest weaknesses Oct 28, 2025 Large language models prioritize helpfulness over accuracy in medical contexts, finds study Oct 17, 2025 AI meets game theory: How language models perform in human-like social scenarios May 31, 2025 Large language models make human-like reasoning mistakes, researchers find Jul 16, 2024 Reinforcement learning boosts reasoning skills in new diffusion-based language model d1 Apr 30, 2025 Recommended for you AI model identifies high-performing battery electrolytes by starting from just 58 data points 10 hours ago RRAM-based analog computing system rapidly solves matrix equations with high precision 20 hours ago Self-evolving edge AI enables real-time learning and forecasting in small devices 11 hours ago Mistake-filled legal briefs show the limits of relying on AI tools at work 12 hours ago Sora app\\'s hyperreal AI videos may ignite online trust crisis as downloads surge 16 hours ago The great search divide: How AI and traditional web searches differ Oct 29, 2025 Load comments (0) Get Instant Summarized Text (Gist) Large language models with advanced reasoning abilities exhibit reduced cooperation and increased self-serving behavior compared to nonreasoning models. In simulated social dilemmas, reasoning models were significantly less likely to share resources and their selfish tendencies negatively influenced group cooperation. These findings highlight the importance of integrating social intelligence into AI development. This summary was automatically generated using LLM. Full disclaimer Let us know if there is a problem with our content Use this form if you have come across a typo, inaccuracy or would like to send an edit request for the content on this page. For general inquiries, please use our contact form . For general feedback, use the public comments section below (please adhere to guidelines ). Please select the most appropriate category to facilitate processing of your request -- please select one -- Compliments / Critique Typos / Errors / Inaccuracies Edit / Removal request Your message to the editors Your email (optional, only if you\\'d like a response) Send Feedback Thank you for taking time to provide your feedback to the editors. Your feedback is important to us. However, we do not guarantee individual replies due to the high volume of messages. E-mail the story As AI grows smarter, it may also become increasingly selfish Your friend\\'s email Your email I would like to subscribe to Science X Newsletter. Learn more Your name Note Your email address is used only to let the recipient know who sent the email. Neither your address nor the recipient\\'s address will be used for any other purpose. The information you enter will appear in your e-mail message and is not retained by Tech Xplore in any form. Your message Send Your Privacy This site uses cookies to assist with navigation, analyse your use of our services, collect data for ads personalisation and provide content from third parties. By using our site, you acknowledge that you have read and understand our Privacy Policy and Terms of Use . I\\'m OK with that Cookie options E-mail newsletter Subscribe Follow us", "description": "New research from Carnegie Mellon University\\'s School of Computer Science shows that the smarter the artificial intelligence system, the more selfish it will act.", "emerging_risk_name": None, "region": "US", "miscTopics": None, "naicscode": None, "naics_description": None, "reason_identified": "Unable to generate summary", "source": "rss-feed", "source_meta": {}, "tag": "Untagged", "title": "As AI grows smarter, it may also become increasingly selfish"}
    
    # sample_document = {
    #     "uniqueid": "article_001",
    #     "name": "Introduction to OpenSearch",
    #     "title_t_en": "Getting Started with OpenSearch",
    #     "content_t": "OpenSearch is a powerful search and analytics engine...",
    #     "shortdescription_t": "A beginner's guide to OpenSearch",
    #     "latestversion": True,
    #     "is_active": True,
    #     "article_authorsnames_s": "John Doe",
    #     # "article_topicnames_t": "Technology",
    #     "__smallcreateddate_tdt": "2024-01-15T10:30:00Z",
    #     "__smallupdateddate_tdt": "2024-01-20T15:45:00Z",
    #     "page_category_s": "tutorial",
    #     "category": "education",
    #     # "_version": 1,
    #     "rating": 5
    # }


    # result = asyncio.run(os_manager.inject_document(
    #     index_name=index_name,
    #     document=sample_document,
    #     # vector_fields=["Data", "Description", "ReasonIdentified", "Title"],
    #     chunking_required=True,
    #     chunking_method="recursive",
    #     chunk_size=1500,
    #     chunk_overlap=100,
    #     generate_embeddings=True  # Set to True when you have Titan configured
    # ))

    # print(result)


    # texts = [
    #     sample_document["content_t"],
    #     sample_document["title_t_en"]
    # ]

    # # Generate Titan embeddings
    # embeddings = generate_titan_embeddings(texts, profile_name="Comm-Prop-Sandbox")

    # # Add embeddings to your document
    # if embeddings:
    #     sample_document["content_t_vector"] = embeddings[0]
    #     sample_document["title_t_en_vector"] = embeddings[1]
    
    # print("Inserting single document...")
    # insert_response = os_manager.insert_document(
    #     index_name, 
    #     sample_document
    #     # doc_id="article_001"
    # )
    # print()
    
    # ========== STEP 6: Bulk Insert Documents ==========
    # bulk_documents = [
    #     {
    #         "_id": "article_002",
    #         "uniqueid": "article_002",
    #         "name": "Advanced OpenSearch Queries",
    #         "title_t_en": "Mastering OpenSearch Query DSL",
    #         "content_t": "Learn advanced querying techniques...",
    #         "latestversion": True,
    #         "is_active": True,
    #         "article_authorsnames_s": "Jane Smith",
    #         "__smallcreateddate_tdt": "2024-02-01T09:00:00Z",
    #         "category": "advanced",
    #         "_version": 1,
    #         "rating": 4
    #     },
    #     {
    #         "_id": "article_003",
    #         "uniqueid": "article_003",
    #         "name": "OpenSearch Performance Tuning",
    #         "title_t_en": "Optimizing OpenSearch for Production",
    #         "content_t": "Best practices for production deployments...",
    #         "latestversion": True,
    #         "is_active": False,
    #         "article_authorsnames_s": "Bob Johnson",
    #         "__smallcreateddate_tdt": "2024-02-10T14:30:00Z",
    #         "category": "performance",
    #         "_version": 2,
    #         "rating": 5
    #     }
    # ]
    
    # print("Bulk inserting documents...")
    # bulk_response = os_manager.bulk_insert_documents(index_name, bulk_documents)
    # print()
    
    # ========== STEP 7: Search Documents ==========
    # search_query = {
    #     "query": {
    #         "term": {
    #             "URL": "https://techxplore.com/news/2025-10-robots-automatic-fabric-muscle-commercialization.htm"
    #         }
    #     }
    # }

    # search_query = {
    #     "query": {
    #         "term": {
    #             "URL":  { "value":"https://techxplore.com/news/2025-10-robots-automatic-fabric-muscle-commercialization.html"
    #         }
    #         }
    #     }
    # }

    # user_query = "show all articles tagged as current"

    # tag : "current"

    search_query = {
        "query": {
            "match_all":{}
        }
    }
    
    # print("Searching documents...")
    search_results = os_manager.search_documents(index_name, search_query, size=200)
    with open("results-test-2.txt", 'w', encoding="utf-8") as file:
        json.dump(search_results, file, indent=4, ensure_ascii=False)
    total_hits = search_results.get('hits', {}).get('total', {}).get('value', 0)
    print(f"✓ Found {total_hits} documents")
    for hit in search_results.get('hits', {}).get('hits', []):
        print(f"  - ID: {hit['_id']}, Title: {hit['_source'].get('title', 'N/A')}")
    print()
    
    # ========== STEP 8: Update Document ==========
    # update_data = {
    #     "rating": 5,
    #     "is_active": True
    # }
    
    # print("Updating document...")
    # update_response = os_manager.update_document(index_name, "article_002", update_data)
    # print()
    
    # ========== STEP 9: Get Document by ID ==========
    # print("Retrieving document by ID...")
    # document = os_manager.get_document(index_name, "article_001")
    # if "error" not in document:
    #     print(f"✓ Retrieved document: {document.get('name', 'N/A')}")
    # print()
    
    # ========== STEP 10: Clean up (optional) ==========
    # Uncomment to delete the index
    # print("Deleting index...")
    # delete_response = os_manager.delete_index(index_name)
    # print()
    
    # Close connection
    os_manager.close()
    print("\n" + "="*80)


    


  