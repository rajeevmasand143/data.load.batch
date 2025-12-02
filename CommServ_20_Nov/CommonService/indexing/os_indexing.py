import json
from opensearchpy import OpenSearch
from opensearchpy.helpers import bulk
from typing import Dict, List, Any, Optional
from requests_aws4auth import AWS4Auth
from opensearchpy import RequestsHttpConnection
import uuid
import numpy as np
import aioboto3

from CommonService.indexing.mapping import field_mapper, mapper_os
from CommonService.chunking.chunking_strategies import universal_chunker
from CommonService.aws_resources.bedrock.base import InvokeAdapter
from CommonService.async_commonsession.commonsession import CommonSession
from CommonService.config.opensearch_config import get_config, OpenSearchConfig, EmbeddingConfig


def normalize_numpy_types(obj):
    """Recursively convert NumPy types to Python-native types."""
    if isinstance(obj, dict):
        return {k: normalize_numpy_types(v) for k, v in obj.items()}
    elif isinstance(obj, list):
        return [normalize_numpy_types(v) for v in obj]
    elif isinstance(obj, np.ndarray):
        return obj.tolist()
    elif isinstance(obj, np.generic):
        return obj.item()
    else:
        return obj


class OpenSearchClient:
    """
    OpenSearch client using CommonSession for AWS authentication.
    """
    
    def __init__(self, config: Optional[OpenSearchConfig] = None):
        """
        Initialize OpenSearch client.
        
        Args:
            config: OpenSearchConfig instance. If None, uses config from get_config()
        """
        self.config = config or get_config().opensearch
        self._client = None
    
    async def _get_aws_auth(self) -> AWS4Auth:
        """Create AWS SigV4 authentication using aioboto3 session"""
        # Create aioboto3 session with optional profile
        if self.config.profile_name:
            session = aioboto3.Session(profile_name=self.config.profile_name)
        else:
            session = aioboto3.Session()
        
        # Get credentials from the session
        credentials = await session.get_credentials()
        frozen_credentials = await credentials.get_frozen_credentials()
        
        return AWS4Auth(
            frozen_credentials.access_key,
            frozen_credentials.secret_key,
            self.config.region,
            self.config.service,
            session_token=frozen_credentials.token,
        )
    
    async def get_client(self) -> OpenSearch:
        """Get or create OpenSearch client"""
        if self._client is None:
            awsauth = await self._get_aws_auth()
            
            self._client = OpenSearch(
                hosts=[{"host": self.config.endpoint, "port": self.config.port}],
                http_auth=awsauth,
                use_ssl=True,
                verify_certs=self.config.verify_certs,
                http_compress=self.config.http_compress,
                timeout=self.config.timeout,
                connection_class=RequestsHttpConnection,
                max_retries=self.config.max_retries,
                retry_on_timeout=self.config.retry_on_timeout,
            )
            print(f"Connected to OpenSearch at {self.config.endpoint}")
        
        return self._client
    
    def close(self):
        """Close the OpenSearch client connection"""
        if self._client:
            self._client.close()
            self._client = None
            print("OpenSearch connection closed.")


class OpenSearchIndexManager:
    """
    Manager class for OpenSearch index operations using CommonService.
    """
    
    def __init__(
        self,
        opensearch_config: Optional[OpenSearchConfig] = None,
        embedding_config: Optional[EmbeddingConfig] = None
    ):
        """
        Initialize OpenSearch Index Manager.
        
        Args:
            opensearch_config: OpenSearchConfig instance
            embedding_config: EmbeddingConfig instance
        """
        app_config = get_config()
        self.os_config = opensearch_config or app_config.opensearch
        self.emb_config = embedding_config or app_config.embedding
        self.chunking_config = app_config.chunking
        
        # Initialize OpenSearch client
        self.os_client = OpenSearchClient(self.os_config)
        self.client = None  # Will be initialized async
        
        # Initialize embedding adapter
        self.titan = InvokeAdapter(
            region_name=self.emb_config.region,
            model_id=self.emb_config.model_id,
            dimensions=self.emb_config.dimensions,
            profile_name=self.emb_config.profile_name,
            endpoint=self.emb_config.endpoint
        )
        
        print(f"✓ OpenSearchIndexManager initialized")
        print(f"  - OpenSearch: {self.os_config.endpoint}")
        print(f"  - Embedding Model: {self.emb_config.model_id}")
    
    async def _ensure_client(self):
        """Ensure OpenSearch client is initialized"""
        if self.client is None:
            self.client = await self.os_client.get_client()
    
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
            await self._ensure_client()
            
            if self.client.indices.exists(index=index_name):
                print(f"Index '{index_name}' already exists.")
                return {"error": f"Index '{index_name}' already exists", "acknowledged": False}
            
            response = self.client.indices.create(index=index_name, body=mapping)
            print(f"✓ Index '{index_name}' created successfully.")
            return response
        
        except Exception as e:
            print(f"✗ Error creating index: {str(e)}")
            return {"error": str(e), "acknowledged": False}
    
    async def delete_index(self, index_name: str) -> Dict[str, Any]:
        """Delete an index."""
        try:
            await self._ensure_client()
            
            if not self.client.indices.exists(index=index_name):
                print(f"Index '{index_name}' does not exist.")
                return {"error": f"Index '{index_name}' does not exist"}
            
            response = self.client.indices.delete(index=index_name)
            print(f"✓ Index '{index_name}' deleted successfully.")
            return response
        
        except Exception as e:
            print(f"✗ Error deleting index: {str(e)}")
            return {"error": str(e)}
    
    async def index_exists(self, index_name: str) -> bool:
        """Check if an index exists."""
        try:
            await self._ensure_client()
            return self.client.indices.exists(index=index_name)
        except Exception as e:
            print(f"✗ Error checking index existence: {str(e)}")
            return False
    
    async def insert_document(
        self,
        index_name: str,
        document: Dict[str, Any],
        doc_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """Insert a single document into the index."""
        try:
            await self._ensure_client()
            
            response = self.client.index(
                index=index_name,
                body=document,
                id=doc_id
            )
            print(f"✓ Document inserted successfully with ID: {response['_id']}")
            return response
        
        except Exception as e:
            print(f"✗ Error inserting document: {str(e)}")
            return {"error": str(e)}
    
    async def bulk_insert_documents(
        self,
        index_name: str,
        documents: List[Dict[str, Any]]
    ) -> Dict[str, Any]:
        """Insert multiple documents in bulk."""
        try:
            await self._ensure_client()
            
            actions = []
            for doc in documents:
                doc_copy = doc.copy()
                doc_copy.pop('_id', None)
                
                action = {
                    "_op_type": "index",
                    "_index": index_name,
                }
                action.update(doc_copy)
                actions.append(action)
            
            success, failed = bulk(
                self.client,
                actions,
                raise_on_error=False,
                stats_only=False
            )
            
            if failed:
                print(f"\n{'='*80}")
                print(f"BULK INSERT FAILURES - {len(failed)} documents failed")
                print(f"{'='*80}")
                for i, failure in enumerate(failed[:3], 1):
                    print(f"\nFailure {i}: {failure}")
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
    
    async def update_document(
        self,
        index_name: str,
        doc_id: str,
        document: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Update an existing document."""
        try:
            await self._ensure_client()
            
            response = self.client.update(
                index=index_name,
                id=doc_id,
                body={"doc": document}
            )
            print(f"✓ Document {doc_id} updated successfully.")
            return response
        
        except Exception as e:
            print(f"✗ Error updating document: {str(e)}")
            return {"error": str(e)}
    
    async def get_document(self, index_name: str, doc_id: str) -> Dict[str, Any]:
        """Retrieve a document by ID."""
        try:
            await self._ensure_client()
            
            response = self.client.get(index=index_name, id=doc_id)
            return response['_source']
        
        except Exception as e:
            print(f"✗ Error retrieving document: {str(e)}")
            return {"error": str(e)}
    
    async def get_index_mapping(self, index_name: str) -> Dict[str, Any]:
        """Get the mapping of an index."""
        try:
            await self._ensure_client()
            
            response = self.client.indices.get_mapping(index=index_name)
            return response
        except Exception as e:
            print(f"✗ Error getting index mapping: {str(e)}")
            return {"error": str(e)}
    
    async def get_vector_fields_from_index(self, index_name: str) -> List[str]:
        """
        Extract vector field names from the index mapping.
        Returns field names without the _vector suffix.
        """
        try:
            mapping = await self.get_index_mapping(index_name)
            
            if "error" in mapping:
                print(f"✗ Error getting mapping: {mapping['error']}")
                return []
            
            properties = mapping.get(index_name, {}).get("mappings", {}).get("properties", {})
            
            vector_fields = []
            for field_name, field_config in properties.items():
                if field_config.get("type") == "knn_vector" and field_name.endswith("_vector"):
                    base_field_name = field_name[:-7]
                    vector_fields.append(base_field_name)
            
            if vector_fields:
                print(f"✓ Detected vector fields from index: {vector_fields}")
            else:
                print("⚠ No vector fields found in index mapping")
            
            return vector_fields
        
        except Exception as e:
            print(f"✗ Error extracting vector fields: {str(e)}")
            return []
    
    async def inject_document(
        self,
        index_name: str,
        document: Dict[str, Any],
        vector_fields: Optional[List[str]] = None,
        chunking_required: bool = False,
        chunking_method: Optional[str] = None,
        chunk_size: Optional[int] = None,
        chunk_overlap: Optional[int] = None,
        separators: Optional[List[str]] = None,
        separator: Optional[str] = None,
        generate_embeddings: bool = True
    ) -> Dict[str, Any]:
        """
        Process a document with optional chunking and insert into OpenSearch.
        """
        try:
            await self._ensure_client()
            
            # Use config defaults if not provided
            chunking_method = chunking_method or self.chunking_config.method
            chunk_size = chunk_size or self.chunking_config.chunk_size
            chunk_overlap = chunk_overlap or self.chunking_config.chunk_overlap
            separator = separator or self.chunking_config.separator
            
            if vector_fields is None:
                print("Vector fields not provided, auto-detecting from index mapping...")
                vector_fields = await self.get_vector_fields_from_index(index_name)

                if not vector_fields:
                    return {
                        "status": "error",
                        "message": "No vector fields found in index mapping and none provided",
                        "chunking_applied": False,
                        "documents_inserted": 0
                    }
            
            if not chunking_required:
                # No chunking - process single document
                processed_doc = document.copy()
                
                if generate_embeddings:
                    for field in vector_fields:
                        if field in document and document[field]:
                            vector_field_name = f"{field}_vector"
                            try:
                                print(f"Generating embedding for field: {field}")
                                payload = {
                                    "inputText": document[field],
                                    "normalize": self.emb_config.normalize
                                }
                                embedding = await self.titan.generate_embedding(
                                    model_id=self.emb_config.model_id,
                                    payload=payload
                                )
                                body_content = embedding['body_content']
                                result = json.loads(body_content.decode('utf-8'))
                                embedding = result.get('embedding', [])
                                
                                processed_doc[vector_field_name] = embedding
                            except Exception as e:
                                print(f"✗ Error generating embedding for field '{field}': {str(e)}")
                                import traceback
                                traceback.print_exc()
                
                doc_id = document.get("_id")
                processed_doc = normalize_numpy_types(processed_doc)
                result = await self.insert_document(index_name, processed_doc, doc_id)
                
                return {
                    "status": "success",
                    "chunking_applied": False,
                    "documents_inserted": 1,
                    "result": result
                }
            
            else:
                # Chunking required
                field_chunks = {}
                max_chunks = 0
                
                for field in vector_fields:
                    if field in document and document[field]:
                        text_content = str(document[field])
                        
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
                        
                        field_chunks[field] = chunks
                        max_chunks = max(max_chunks, len(chunks))
                        print(f"✓ Field '{field}' split into {len(chunks)} chunks")
                
                if max_chunks == 0:
                    return {
                        "status": "error",
                        "message": "No valid text found in vector fields for chunking",
                        "chunking_applied": True,
                        "documents_inserted": 0
                    }
                
                documents_to_insert = []
                
                for chunk_idx in range(max_chunks):
                    chunk_doc = {}
                    
                    for key, value in document.items():
                        if key not in vector_fields and key != "_id":
                            chunk_doc[key] = value
                    
                    chunk_doc["chunk_index"] = chunk_idx
                    chunk_doc["total_chunks"] = max_chunks
                    
                    if "_id" in document:
                        chunk_doc["_id"] = f"{document['_id']}_chunk_{chunk_idx}"
                    else:
                        chunk_doc["_id"] = f"{uuid.uuid4()}_chunk_{chunk_idx}"
                    
                    for field in vector_fields:
                        if field in field_chunks:
                            chunks = field_chunks[field]
                            
                            if chunk_idx < len(chunks):
                                chunk_text = chunks[chunk_idx]
                                chunk_doc[field] = chunk_text
                                
                                if generate_embeddings:
                                    vector_field_name = f"{field}_vector"
                                    try:
                                        print(f"Generating embedding for chunk {chunk_idx} of field: {field}")
                                        payload = {
                                            "inputText": chunk_text,
                                            "normalize": self.emb_config.normalize
                                        }
                                        embedding = await self.titan.generate_embedding(
                                            model_id=self.emb_config.model_id,
                                            payload=payload
                                        )
                                        body_content = embedding['body_content']
                                        result = json.loads(body_content.decode('utf-8'))
                                        embedding = result.get('embedding', [])
                                        
                                        chunk_doc[vector_field_name] = embedding
                                    except Exception as e:
                                        print(f"✗ Error generating embedding for chunk {chunk_idx} of field '{field}': {str(e)}")
                                        import traceback
                                        traceback.print_exc()
                    
                    documents_to_insert.append(chunk_doc)
                
                print(f"\nInserting {len(documents_to_insert)} chunked documents...")
                documents_to_insert = [normalize_numpy_types(doc) for doc in documents_to_insert]
                bulk_result = await self.bulk_insert_documents(index_name, documents_to_insert)
                
                return {
                    "status": "success",
                    "chunking_applied": True,
                    "chunking_method": chunking_method,
                    "chunk_size": chunk_size,
                    "chunk_overlap": chunk_overlap,
                    "documents_inserted": len(documents_to_insert),
                    "chunks_per_field": {field: len(chunks) for field, chunks in field_chunks.items()},
                    "bulk_result": bulk_result
                }
        
        except Exception as e:
            print(f"✗ Error processing document: {str(e)}")
            import traceback
            traceback.print_exc()
            return {
                "status": "error",
                "message": str(e),
                "chunking_applied": chunking_required,
                "documents_inserted": 0
            }
    
    def close(self):
        """Close the OpenSearch client connection."""
        self.os_client.close()





























#
# 
# 
# 
#  import json
# from opensearchpy import OpenSearch
# from opensearchpy.helpers import bulk
# from typing import Dict, List, Any, Optional
# from requests_aws4auth import AWS4Auth
# from opensearchpy import RequestsHttpConnection
# import uuid
# import numpy as np

# from CommonService.indexing.mapping import field_mapper, mapper_os
# from CommonService.chunking.chunking_strategies import universal_chunker
# from CommonService.aws_resources.bedrock.base import InvokeAdapter
# from CommonService.async_commonsession.commonsession import CommonSession
# from CommonService.config.opensearch_config import get_config, OpenSearchConfig, EmbeddingConfig


# def normalize_numpy_types(obj):
#     """Recursively convert NumPy types to Python-native types."""
#     if isinstance(obj, dict):
#         return {k: normalize_numpy_types(v) for k, v in obj.items()}
#     elif isinstance(obj, list):
#         return [normalize_numpy_types(v) for v in obj]
#     elif isinstance(obj, np.ndarray):
#         return obj.tolist()
#     elif isinstance(obj, np.generic):
#         return obj.item()
#     else:
#         return obj


# class OpenSearchClient:
#     """
#     OpenSearch client using CommonSession for AWS authentication.
#     """
    
#     def __init__(self, config: Optional[OpenSearchConfig] = None):
#         """
#         Initialize OpenSearch client.
        
#         Args:
#             config: OpenSearchConfig instance. If None, uses config from get_config()
#         """
#         self.config = config or get_config().opensearch
#         self._client = None
    
#     async def _get_aws_auth(self) -> AWS4Auth:
#         """Create AWS SigV4 authentication using CommonSession"""
#         async with CommonSession(
#             client_name='opensearchserverless',
#             region=self.config.region,
#             profile_name=self.config.profile_name
#         ) as sts_client:
#             # Get credentials from STS
#             credentials = await sts_client.get_session_token()
#             creds = credentials['Credentials']
            
#             return AWS4Auth(
#                 creds['AccessKeyId'],
#                 creds['SecretAccessKey'],
#                 self.config.region,
#                 self.config.service,
#                 session_token=creds['SessionToken'],
#             )
    
#     async def get_client(self) -> OpenSearch:
#         """Get or create OpenSearch client"""
#         if self._client is None:
#             awsauth = await self._get_aws_auth()
            
#             self._client = OpenSearch(
#                 hosts=[{"host": self.config.endpoint, "port": self.config.port}],
#                 http_auth=awsauth,
#                 use_ssl=True,
#                 verify_certs=self.config.verify_certs,
#                 http_compress=self.config.http_compress,
#                 timeout=self.config.timeout,
#                 connection_class=RequestsHttpConnection,
#                 max_retries=self.config.max_retries,
#                 retry_on_timeout=self.config.retry_on_timeout,
#             )
#             print(f"Connected to OpenSearch at {self.config.endpoint}")
        
#         return self._client
    
#     def close(self):
#         """Close the OpenSearch client connection"""
#         if self._client:
#             self._client.close()
#             self._client = None
#             print("OpenSearch connection closed.")


# class OpenSearchIndexManager:
#     """
#     Manager class for OpenSearch index operations using CommonService.
#     """
    
#     def __init__(
#         self,
#         opensearch_config: Optional[OpenSearchConfig] = None,
#         embedding_config: Optional[EmbeddingConfig] = None
#     ):
#         """
#         Initialize OpenSearch Index Manager.
        
#         Args:
#             opensearch_config: OpenSearchConfig instance
#             embedding_config: EmbeddingConfig instance
#         """
#         app_config = get_config()
#         self.os_config = opensearch_config or app_config.opensearch
#         self.emb_config = embedding_config or app_config.embedding
#         self.chunking_config = app_config.chunking
        
#         # Initialize OpenSearch client
#         self.os_client = OpenSearchClient(self.os_config)
#         self.client = None  # Will be initialized async
        
#         # Initialize embedding adapter
#         self.titan = InvokeAdapter(
#             region_name=self.emb_config.region,
#             model_id=self.emb_config.model_id,
#             dimensions=self.emb_config.dimensions,
#             profile_name=self.emb_config.profile_name,
#             endpoint=self.emb_config.endpoint
#         )
        
#         print(f"✓ OpenSearchIndexManager initialized")
#         print(f"  - OpenSearch: {self.os_config.endpoint}")
#         print(f"  - Embedding Model: {self.emb_config.model_id}")
    
#     async def _ensure_client(self):
#         """Ensure OpenSearch client is initialized"""
#         if self.client is None:
#             self.client = await self.os_client.get_client()
    
#     async def create_index(self, index_name: str, mapping: Dict[str, Any]) -> Dict[str, Any]:
#         """
#         Create an index with the specified mapping.
        
#         Args:
#             index_name: Name of the index to create
#             mapping: Mapping dictionary from mapper_os() function
        
#         Returns:
#             Response from OpenSearch
#         """
#         try:
#             await self._ensure_client()
            
#             if self.client.indices.exists(index=index_name):
#                 print(f"Index '{index_name}' already exists.")
#                 return {"error": f"Index '{index_name}' already exists", "acknowledged": False}
            
#             response = self.client.indices.create(index=index_name, body=mapping)
#             print(f"✓ Index '{index_name}' created successfully.")
#             return response
        
#         except Exception as e:
#             print(f"✗ Error creating index: {str(e)}")
#             return {"error": str(e), "acknowledged": False}
    
#     async def delete_index(self, index_name: str) -> Dict[str, Any]:
#         """Delete an index."""
#         try:
#             await self._ensure_client()
            
#             if not self.client.indices.exists(index=index_name):
#                 print(f"Index '{index_name}' does not exist.")
#                 return {"error": f"Index '{index_name}' does not exist"}
            
#             response = self.client.indices.delete(index=index_name)
#             print(f"✓ Index '{index_name}' deleted successfully.")
#             return response
        
#         except Exception as e:
#             print(f"✗ Error deleting index: {str(e)}")
#             return {"error": str(e)}
    
#     async def index_exists(self, index_name: str) -> bool:
#         """Check if an index exists."""
#         try:
#             await self._ensure_client()
#             return self.client.indices.exists(index=index_name)
#         except Exception as e:
#             print(f"✗ Error checking index existence: {str(e)}")
#             return False
    
#     async def insert_document(
#         self,
#         index_name: str,
#         document: Dict[str, Any],
#         doc_id: Optional[str] = None
#     ) -> Dict[str, Any]:
#         """Insert a single document into the index."""
#         try:
#             await self._ensure_client()
            
#             response = self.client.index(
#                 index=index_name,
#                 body=document,
#                 id=doc_id
#             )
#             print(f"✓ Document inserted successfully with ID: {response['_id']}")
#             return response
        
#         except Exception as e:
#             print(f"✗ Error inserting document: {str(e)}")
#             return {"error": str(e)}
    
#     async def bulk_insert_documents(
#         self,
#         index_name: str,
#         documents: List[Dict[str, Any]]
#     ) -> Dict[str, Any]:
#         """Insert multiple documents in bulk."""
#         try:
#             await self._ensure_client()
            
#             actions = []
#             for doc in documents:
#                 doc_copy = doc.copy()
#                 doc_copy.pop('_id', None)
                
#                 action = {
#                     "_op_type": "index",
#                     "_index": index_name,
#                 }
#                 action.update(doc_copy)
#                 actions.append(action)
            
#             success, failed = bulk(
#                 self.client,
#                 actions,
#                 raise_on_error=False,
#                 stats_only=False
#             )
            
#             if failed:
#                 print(f"\n{'='*80}")
#                 print(f"BULK INSERT FAILURES - {len(failed)} documents failed")
#                 print(f"{'='*80}")
#                 for i, failure in enumerate(failed[:3], 1):
#                     print(f"\nFailure {i}: {failure}")
#                 if len(failed) > 3:
#                     print(f"\n  ... and {len(failed) - 3} more failures")
#                 print(f"{'='*80}\n")
            
#             result = {
#                 "success_count": success,
#                 "failed_count": len(failed) if failed else 0,
#                 "failed_items": failed if failed else []
#             }
            
#             print(f"✓ Bulk insert completed: {success} successful, {len(failed) if failed else 0} failed")
#             return result
        
#         except Exception as e:
#             print(f"✗ Error in bulk insert: {str(e)}")
#             import traceback
#             traceback.print_exc()
#             return {"error": str(e)}
    
#     async def update_document(
#         self,
#         index_name: str,
#         doc_id: str,
#         document: Dict[str, Any]
#     ) -> Dict[str, Any]:
#         """Update an existing document."""
#         try:
#             await self._ensure_client()
            
#             response = self.client.update(
#                 index=index_name,
#                 id=doc_id,
#                 body={"doc": document}
#             )
#             print(f"✓ Document {doc_id} updated successfully.")
#             return response
        
#         except Exception as e:
#             print(f"✗ Error updating document: {str(e)}")
#             return {"error": str(e)}
    
#     async def get_document(self, index_name: str, doc_id: str) -> Dict[str, Any]:
#         """Retrieve a document by ID."""
#         try:
#             await self._ensure_client()
            
#             response = self.client.get(index=index_name, id=doc_id)
#             return response['_source']
        
#         except Exception as e:
#             print(f"✗ Error retrieving document: {str(e)}")
#             return {"error": str(e)}
    
#     async def get_index_mapping(self, index_name: str) -> Dict[str, Any]:
#         """Get the mapping of an index."""
#         try:
#             await self._ensure_client()
            
#             response = self.client.indices.get_mapping(index=index_name)
#             return response
#         except Exception as e:
#             print(f"✗ Error getting index mapping: {str(e)}")
#             return {"error": str(e)}
    
#     async def get_vector_fields_from_index(self, index_name: str) -> List[str]:
#         """
#         Extract vector field names from the index mapping.
#         Returns field names without the _vector suffix.
#         """
#         try:
#             mapping = await self.get_index_mapping(index_name)
            
#             if "error" in mapping:
#                 print(f"✗ Error getting mapping: {mapping['error']}")
#                 return []
            
#             properties = mapping.get(index_name, {}).get("mappings", {}).get("properties", {})
            
#             vector_fields = []
#             for field_name, field_config in properties.items():
#                 if field_config.get("type") == "knn_vector" and field_name.endswith("_vector"):
#                     base_field_name = field_name[:-7]
#                     vector_fields.append(base_field_name)
            
#             if vector_fields:
#                 print(f"✓ Detected vector fields from index: {vector_fields}")
#             else:
#                 print("⚠ No vector fields found in index mapping")
            
#             return vector_fields
        
#         except Exception as e:
#             print(f"✗ Error extracting vector fields: {str(e)}")
#             return []
    
#     async def inject_document(
#         self,
#         index_name: str,
#         document: Dict[str, Any],
#         vector_fields: Optional[List[str]] = None,
#         chunking_required: bool = False,
#         chunking_method: Optional[str] = None,
#         chunk_size: Optional[int] = None,
#         chunk_overlap: Optional[int] = None,
#         separators: Optional[List[str]] = None,
#         separator: Optional[str] = None,
#         generate_embeddings: bool = True
#     ) -> Dict[str, Any]:
#         """
#         Process a document with optional chunking and insert into OpenSearch.
#         """
#         try:
#             await self._ensure_client()
            
#             # Use config defaults if not provided
#             chunking_method = chunking_method or self.chunking_config.method
#             chunk_size = chunk_size or self.chunking_config.chunk_size
#             chunk_overlap = chunk_overlap or self.chunking_config.chunk_overlap
#             separator = separator or self.chunking_config.separator
            
#             if vector_fields is None:
#                 print("Vector fields not provided, auto-detecting from index mapping...")
#                 vector_fields = await self.get_vector_fields_from_index(index_name)

#                 if not vector_fields:
#                     return {
#                         "status": "error",
#                         "message": "No vector fields found in index mapping and none provided",
#                         "chunking_applied": False,
#                         "documents_inserted": 0
#                     }
            
#             if not chunking_required:
#                 # No chunking - process single document
#                 processed_doc = document.copy()
                
#                 if generate_embeddings:
#                     for field in vector_fields:
#                         if field in document and document[field]:
#                             vector_field_name = f"{field}_vector"
#                             try:
#                                 print(f"Generating embedding for field: {field}")
#                                 payload = {
#                                     "inputText": document[field],
#                                     "normalize": self.emb_config.normalize
#                                 }
#                                 embedding = await self.titan.generate_embedding(
#                                     model_id=self.emb_config.model_id,
#                                     payload=payload
#                                 )
#                                 body_content = embedding['body_content']
#                                 result = json.loads(body_content.decode('utf-8'))
#                                 embedding = result.get('embedding', [])
                                
#                                 processed_doc[vector_field_name] = embedding
#                             except Exception as e:
#                                 print(f"✗ Error generating embedding for field '{field}': {str(e)}")
#                                 import traceback
#                                 traceback.print_exc()
                
#                 doc_id = document.get("_id")
#                 processed_doc = normalize_numpy_types(processed_doc)
#                 result = await self.insert_document(index_name, processed_doc, doc_id)
                
#                 return {
#                     "status": "success",
#                     "chunking_applied": False,
#                     "documents_inserted": 1,
#                     "result": result
#                 }
            
#             else:
#                 # Chunking required
#                 field_chunks = {}
#                 max_chunks = 0
                
#                 for field in vector_fields:
#                     if field in document and document[field]:
#                         text_content = str(document[field])
                        
#                         kwargs = {}
#                         if chunking_method == "recursive" and separators is not None:
#                             kwargs["separators"] = separators
#                         elif chunking_method == "character":
#                             kwargs["separator"] = separator
                        
#                         chunks = universal_chunker(
#                             text=text_content,
#                             method=chunking_method,
#                             chunk_size=chunk_size,
#                             chunk_overlap=chunk_overlap,
#                             **kwargs
#                         )
                        
#                         field_chunks[field] = chunks
#                         max_chunks = max(max_chunks, len(chunks))
#                         print(f"✓ Field '{field}' split into {len(chunks)} chunks")
                
#                 if max_chunks == 0:
#                     return {
#                         "status": "error",
#                         "message": "No valid text found in vector fields for chunking",
#                         "chunking_applied": True,
#                         "documents_inserted": 0
#                     }
                
#                 documents_to_insert = []
                
#                 for chunk_idx in range(max_chunks):
#                     chunk_doc = {}
                    
#                     for key, value in document.items():
#                         if key not in vector_fields and key != "_id":
#                             chunk_doc[key] = value
                    
#                     chunk_doc["chunk_index"] = chunk_idx
#                     chunk_doc["total_chunks"] = max_chunks
                    
#                     if "_id" in document:
#                         chunk_doc["_id"] = f"{document['_id']}_chunk_{chunk_idx}"
#                     else:
#                         chunk_doc["_id"] = f"{uuid.uuid4()}_chunk_{chunk_idx}"
                    
#                     for field in vector_fields:
#                         if field in field_chunks:
#                             chunks = field_chunks[field]
                            
#                             if chunk_idx < len(chunks):
#                                 chunk_text = chunks[chunk_idx]
#                                 chunk_doc[field] = chunk_text
                                
#                                 if generate_embeddings:
#                                     vector_field_name = f"{field}_vector"
#                                     try:
#                                         print(f"Generating embedding for chunk {chunk_idx} of field: {field}")
#                                         payload = {
#                                             "inputText": chunk_text,
#                                             "normalize": self.emb_config.normalize
#                                         }
#                                         embedding = await self.titan.generate_embedding(
#                                             model_id=self.emb_config.model_id,
#                                             payload=payload
#                                         )
#                                         body_content = embedding['body_content']
#                                         result = json.loads(body_content.decode('utf-8'))
#                                         embedding = result.get('embedding', [])
                                        
#                                         chunk_doc[vector_field_name] = embedding
#                                     except Exception as e:
#                                         print(f"✗ Error generating embedding for chunk {chunk_idx} of field '{field}': {str(e)}")
#                                         import traceback
#                                         traceback.print_exc()
                    
#                     documents_to_insert.append(chunk_doc)
                
#                 print(f"\nInserting {len(documents_to_insert)} chunked documents...")
#                 documents_to_insert = [normalize_numpy_types(doc) for doc in documents_to_insert]
#                 bulk_result = await self.bulk_insert_documents(index_name, documents_to_insert)
                
#                 return {
#                     "status": "success",
#                     "chunking_applied": True,
#                     "chunking_method": chunking_method,
#                     "chunk_size": chunk_size,
#                     "chunk_overlap": chunk_overlap,
#                     "documents_inserted": len(documents_to_insert),
#                     "chunks_per_field": {field: len(chunks) for field, chunks in field_chunks.items()},
#                     "bulk_result": bulk_result
#                 }
        
#         except Exception as e:
#             print(f"✗ Error processing document: {str(e)}")
#             import traceback
#             traceback.print_exc()
#             return {
#                 "status": "error",
#                 "message": str(e),
#                 "chunking_applied": chunking_required,
#                 "documents_inserted": 0
#             }
    
#     def close(self):
#         """Close the OpenSearch client connection."""
#         self.os_client.close()





























# latest...............
# import json
# from opensearchpy import OpenSearch
# from opensearchpy.helpers import bulk
# from typing import Dict, List, Any, Optional
# import boto3
# from requests_aws4auth import AWS4Auth
# from opensearchpy import RequestsHttpConnection
# import uuid
# import numpy as np

# from CommonService.indexing.mapping import field_mapper, mapper_os
# from CommonService.chunking.chunking_strategies import universal_chunker
# from CommonService.aws_resources.bedrock.base import InvokeAdapter
# from CommonService.async_commonsession.commonsession import CommonSession
# from CommonService.config.opensearch_config import get_config, OpenSearchConfig, EmbeddingConfig


# def normalize_numpy_types(obj):
#     """Recursively convert NumPy types to Python-native types."""
#     if isinstance(obj, dict):
#         return {k: normalize_numpy_types(v) for k, v in obj.items()}
#     elif isinstance(obj, list):
#         return [normalize_numpy_types(v) for v in obj]
#     elif isinstance(obj, np.ndarray):
#         return obj.tolist()
#     elif isinstance(obj, np.generic):
#         return obj.item()
#     else:
#         return obj


# class OpenSearchClient:
#     """
#     OpenSearch client using CommonSession for AWS authentication.
#     """
    
#     def __init__(self, config: Optional[OpenSearchConfig] = None):
#         """
#         Initialize OpenSearch client.
        
#         Args:
#             config: OpenSearchConfig instance. If None, uses config from get_config()
#         """
#         self.config = config or get_config().opensearch
#         self._client = None
    
#     def _get_aws_auth(self) -> AWS4Auth:
#         """Create AWS SigV4 authentication"""
#         if self.config.profile_name:
#             session = boto3.Session(profile_name=self.config.profile_name)
#         else:
#             session = boto3.Session()
        
#         credentials = session.get_credentials().get_frozen_credentials()
        
#         return AWS4Auth(
#             credentials.access_key,
#             credentials.secret_key,
#             self.config.region,
#             self.config.service,
#             session_token=credentials.token,
#         )
    
#     def get_client(self) -> OpenSearch:
#         """Get or create OpenSearch client"""
#         if self._client is None:
#             awsauth = self._get_aws_auth()
            
#             self._client = OpenSearch(
#                 hosts=[{"host": self.config.endpoint, "port": self.config.port}],
#                 http_auth=awsauth,
#                 use_ssl=True,
#                 verify_certs=self.config.verify_certs,
#                 http_compress=self.config.http_compress,
#                 timeout=self.config.timeout,
#                 connection_class=RequestsHttpConnection,
#                 max_retries=self.config.max_retries,
#                 retry_on_timeout=self.config.retry_on_timeout,
#             )
#             print(f"Connected to OpenSearch at {self.config.endpoint}")
        
#         return self._client
    
#     def close(self):
#         """Close the OpenSearch client connection"""
#         if self._client:
#             self._client.close()
#             self._client = None
#             print("OpenSearch connection closed.")


# class OpenSearchIndexManager:
#     """
#     Manager class for OpenSearch index operations using CommonService.
#     """
    
#     def __init__(
#         self,
#         opensearch_config: Optional[OpenSearchConfig] = None,
#         embedding_config: Optional[EmbeddingConfig] = None
#     ):
#         """
#         Initialize OpenSearch Index Manager.
        
#         Args:
#             opensearch_config: OpenSearchConfig instance
#             embedding_config: EmbeddingConfig instance
#         """
#         app_config = get_config()
#         self.os_config = opensearch_config or app_config.opensearch
#         self.emb_config = embedding_config or app_config.embedding
#         self.chunking_config = app_config.chunking
        
#         # Initialize OpenSearch client
#         self.os_client = OpenSearchClient(self.os_config)
#         self.client = self.os_client.get_client()
        
#         # Initialize embedding adapter
#         self.titan = InvokeAdapter(
#             region_name=self.emb_config.region,
#             model_id=self.emb_config.model_id,
#             dimensions=self.emb_config.dimensions,
#             profile_name=self.emb_config.profile_name,
#             endpoint=self.emb_config.endpoint
#         )
        
#         print(f"✓ OpenSearchIndexManager initialized")
#         print(f"  - OpenSearch: {self.os_config.endpoint}")
#         print(f"  - Embedding Model: {self.emb_config.model_id}")
    
#     async def create_index(self, index_name: str, mapping: Dict[str, Any]) -> Dict[str, Any]:
#         """
#         Create an index with the specified mapping.
        
#         Args:
#             index_name: Name of the index to create
#             mapping: Mapping dictionary from mapper_os() function
        
#         Returns:
#             Response from OpenSearch
#         """
#         try:
#             if self.client.indices.exists(index=index_name):
#                 print(f"Index '{index_name}' already exists.")
#                 return {"error": f"Index '{index_name}' already exists", "acknowledged": False}
            
#             response = self.client.indices.create(index=index_name, body=mapping)
#             print(f"✓ Index '{index_name}' created successfully.")
#             return response
        
#         except Exception as e:
#             print(f"✗ Error creating index: {str(e)}")
#             return {"error": str(e), "acknowledged": False}
    
#     def delete_index(self, index_name: str) -> Dict[str, Any]:
#         """Delete an index."""
#         try:
#             if not self.client.indices.exists(index=index_name):
#                 print(f"Index '{index_name}' does not exist.")
#                 return {"error": f"Index '{index_name}' does not exist"}
            
#             response = self.client.indices.delete(index=index_name)
#             print(f"✓ Index '{index_name}' deleted successfully.")
#             return response
        
#         except Exception as e:
#             print(f"✗ Error deleting index: {str(e)}")
#             return {"error": str(e)}
    
#     def index_exists(self, index_name: str) -> bool:
#         """Check if an index exists."""
#         try:
#             return self.client.indices.exists(index=index_name)
#         except Exception as e:
#             print(f"✗ Error checking index existence: {str(e)}")
#             return False
    
#     def insert_document(
#         self,
#         index_name: str,
#         document: Dict[str, Any],
#         doc_id: Optional[str] = None
#     ) -> Dict[str, Any]:
#         """Insert a single document into the index."""
#         try:
#             response = self.client.index(
#                 index=index_name,
#                 body=document,
#                 id=doc_id
#             )
#             print(f"✓ Document inserted successfully with ID: {response['_id']}")
#             return response
        
#         except Exception as e:
#             print(f"✗ Error inserting document: {str(e)}")
#             return {"error": str(e)}
    
#     def bulk_insert_documents(
#         self,
#         index_name: str,
#         documents: List[Dict[str, Any]]
#     ) -> Dict[str, Any]:
#         """Insert multiple documents in bulk."""
#         try:
#             actions = []
#             for doc in documents:
#                 doc_copy = doc.copy()
#                 doc_copy.pop('_id', None)
                
#                 action = {
#                     "_op_type": "index",
#                     "_index": index_name,
#                 }
#                 action.update(doc_copy)
#                 actions.append(action)
            
#             success, failed = bulk(
#                 self.client,
#                 actions,
#                 raise_on_error=False,
#                 stats_only=False
#             )
            
#             if failed:
#                 print(f"\n{'='*80}")
#                 print(f"BULK INSERT FAILURES - {len(failed)} documents failed")
#                 print(f"{'='*80}")
#                 for i, failure in enumerate(failed[:3], 1):
#                     print(f"\nFailure {i}: {failure}")
#                 if len(failed) > 3:
#                     print(f"\n  ... and {len(failed) - 3} more failures")
#                 print(f"{'='*80}\n")
            
#             result = {
#                 "success_count": success,
#                 "failed_count": len(failed) if failed else 0,
#                 "failed_items": failed if failed else []
#             }
            
#             print(f"✓ Bulk insert completed: {success} successful, {len(failed) if failed else 0} failed")
#             return result
        
#         except Exception as e:
#             print(f"✗ Error in bulk insert: {str(e)}")
#             import traceback
#             traceback.print_exc()
#             return {"error": str(e)}
    
#     def update_document(
#         self,
#         index_name: str,
#         doc_id: str,
#         document: Dict[str, Any]
#     ) -> Dict[str, Any]:
#         """Update an existing document."""
#         try:
#             response = self.client.update(
#                 index=index_name,
#                 id=doc_id,
#                 body={"doc": document}
#             )
#             print(f"✓ Document {doc_id} updated successfully.")
#             return response
        
#         except Exception as e:
#             print(f"✗ Error updating document: {str(e)}")
#             return {"error": str(e)}
    
#     def get_document(self, index_name: str, doc_id: str) -> Dict[str, Any]:
#         """Retrieve a document by ID."""
#         try:
#             response = self.client.get(index=index_name, id=doc_id)
#             return response['_source']
        
#         except Exception as e:
#             print(f"✗ Error retrieving document: {str(e)}")
#             return {"error": str(e)}
    
#     def get_index_mapping(self, index_name: str) -> Dict[str, Any]:
#         """Get the mapping of an index."""
#         try:
#             response = self.client.indices.get_mapping(index=index_name)
#             return response
#         except Exception as e:
#             print(f"✗ Error getting index mapping: {str(e)}")
#             return {"error": str(e)}
    
#     def get_vector_fields_from_index(self, index_name: str) -> List[str]:
#         """
#         Extract vector field names from the index mapping.
#         Returns field names without the _vector suffix.
#         """
#         try:
#             mapping = self.get_index_mapping(index_name)
            
#             if "error" in mapping:
#                 print(f"✗ Error getting mapping: {mapping['error']}")
#                 return []
            
#             properties = mapping.get(index_name, {}).get("mappings", {}).get("properties", {})
            
#             vector_fields = []
#             for field_name, field_config in properties.items():
#                 if field_config.get("type") == "knn_vector" and field_name.endswith("_vector"):
#                     base_field_name = field_name[:-7]
#                     vector_fields.append(base_field_name)
            
#             if vector_fields:
#                 print(f"✓ Detected vector fields from index: {vector_fields}")
#             else:
#                 print("⚠ No vector fields found in index mapping")
            
#             return vector_fields
        
#         except Exception as e:
#             print(f"✗ Error extracting vector fields: {str(e)}")
#             return []
    
#     async def inject_document(
#         self,
#         index_name: str,
#         document: Dict[str, Any],
#         vector_fields: Optional[List[str]] = None,
#         chunking_required: bool = False,
#         chunking_method: Optional[str] = None,
#         chunk_size: Optional[int] = None,
#         chunk_overlap: Optional[int] = None,
#         separators: Optional[List[str]] = None,
#         separator: Optional[str] = None,
#         generate_embeddings: bool = True
#     ) -> Dict[str, Any]:
#         """
#         Process a document with optional chunking and insert into OpenSearch.
#         """
#         try:
#             # Use config defaults if not provided
#             chunking_method = chunking_method or self.chunking_config.method
#             chunk_size = chunk_size or self.chunking_config.chunk_size
#             chunk_overlap = chunk_overlap or self.chunking_config.chunk_overlap
#             separator = separator or self.chunking_config.separator
            
#             if vector_fields is None:
#                 print("Vector fields not provided, auto-detecting from index mapping...")
#                 vector_fields = self.get_vector_fields_from_index(index_name)

#                 if not vector_fields:
#                     return {
#                         "status": "error",
#                         "message": "No vector fields found in index mapping and none provided",
#                         "chunking_applied": False,
#                         "documents_inserted": 0
#                     }
            
#             if not chunking_required:
#                 # No chunking - process single document
#                 processed_doc = document.copy()
                
#                 if generate_embeddings:
#                     for field in vector_fields:
#                         if field in document and document[field]:
#                             vector_field_name = f"{field}_vector"
#                             try:
#                                 print(f"Generating embedding for field: {field}")
#                                 payload = {
#                                     "inputText": document[field],
#                                     "normalize": self.emb_config.normalize
#                                 }
#                                 embedding = await self.titan.generate_embedding(
#                                     model_id=self.emb_config.model_id,
#                                     payload=payload
#                                 )
#                                 body_content = embedding['body_content']
#                                 result = json.loads(body_content.decode('utf-8'))
#                                 embedding = result.get('embedding', [])
                                
#                                 processed_doc[vector_field_name] = embedding
#                             except Exception as e:
#                                 print(f"✗ Error generating embedding for field '{field}': {str(e)}")
#                                 import traceback
#                                 traceback.print_exc()
                
#                 doc_id = document.get("_id")
#                 processed_doc = normalize_numpy_types(processed_doc)
#                 result = self.insert_document(index_name, processed_doc, doc_id)
                
#                 return {
#                     "status": "success",
#                     "chunking_applied": False,
#                     "documents_inserted": 1,
#                     "result": result
#                 }
            
#             else:
#                 # Chunking required
#                 field_chunks = {}
#                 max_chunks = 0
                
#                 for field in vector_fields:
#                     if field in document and document[field]:
#                         text_content = str(document[field])
                        
#                         kwargs = {}
#                         if chunking_method == "recursive" and separators is not None:
#                             kwargs["separators"] = separators
#                         elif chunking_method == "character":
#                             kwargs["separator"] = separator
                        
#                         chunks = universal_chunker(
#                             text=text_content,
#                             method=chunking_method,
#                             chunk_size=chunk_size,
#                             chunk_overlap=chunk_overlap,
#                             **kwargs
#                         )
                        
#                         field_chunks[field] = chunks
#                         max_chunks = max(max_chunks, len(chunks))
#                         print(f"✓ Field '{field}' split into {len(chunks)} chunks")
                
#                 if max_chunks == 0:
#                     return {
#                         "status": "error",
#                         "message": "No valid text found in vector fields for chunking",
#                         "chunking_applied": True,
#                         "documents_inserted": 0
#                     }
                
#                 documents_to_insert = []
                
#                 for chunk_idx in range(max_chunks):
#                     chunk_doc = {}
                    
#                     for key, value in document.items():
#                         if key not in vector_fields and key != "_id":
#                             chunk_doc[key] = value
                    
#                     chunk_doc["chunk_index"] = chunk_idx
#                     chunk_doc["total_chunks"] = max_chunks
                    
#                     if "_id" in document:
#                         chunk_doc["_id"] = f"{document['_id']}_chunk_{chunk_idx}"
#                     else:
#                         chunk_doc["_id"] = f"{uuid.uuid4()}_chunk_{chunk_idx}"
                    
#                     for field in vector_fields:
#                         if field in field_chunks:
#                             chunks = field_chunks[field]
                            
#                             if chunk_idx < len(chunks):
#                                 chunk_text = chunks[chunk_idx]
#                                 chunk_doc[field] = chunk_text
                                
#                                 if generate_embeddings:
#                                     vector_field_name = f"{field}_vector"
#                                     try:
#                                         print(f"Generating embedding for chunk {chunk_idx} of field: {field}")
#                                         payload = {
#                                             "inputText": chunk_text,
#                                             "normalize": self.emb_config.normalize
#                                         }
#                                         embedding = await self.titan.generate_embedding(
#                                             model_id=self.emb_config.model_id,
#                                             payload=payload
#                                         )
#                                         body_content = embedding['body_content']
#                                         result = json.loads(body_content.decode('utf-8'))
#                                         embedding = result.get('embedding', [])
                                        
#                                         chunk_doc[vector_field_name] = embedding
#                                     except Exception as e:
#                                         print(f"✗ Error generating embedding for chunk {chunk_idx} of field '{field}': {str(e)}")
#                                         import traceback
#                                         traceback.print_exc()
                    
#                     documents_to_insert.append(chunk_doc)
                
#                 print(f"\nInserting {len(documents_to_insert)} chunked documents...")
#                 documents_to_insert = [normalize_numpy_types(doc) for doc in documents_to_insert]
#                 bulk_result = self.bulk_insert_documents(index_name, documents_to_insert)
                
#                 return {
#                     "status": "success",
#                     "chunking_applied": True,
#                     "chunking_method": chunking_method,
#                     "chunk_size": chunk_size,
#                     "chunk_overlap": chunk_overlap,
#                     "documents_inserted": len(documents_to_insert),
#                     "chunks_per_field": {field: len(chunks) for field, chunks in field_chunks.items()},
#                     "bulk_result": bulk_result
#                 }
        
#         except Exception as e:
#             print(f"✗ Error processing document: {str(e)}")
#             import traceback
#             traceback.print_exc()
#             return {
#                 "status": "error",
#                 "message": str(e),
#                 "chunking_applied": chunking_required,
#                 "documents_inserted": 0
#             }
    
#     def close(self):
#         """Close the OpenSearch client connection."""
#         self.os_client.close()





























# import json
# from opensearchpy import OpenSearch
# from opensearchpy.helpers import bulk
# from typing import Dict, List, Any, Optional, Literal
# import boto3
# from requests_aws4auth import AWS4Auth
# from opensearchpy import RequestsHttpConnection
# from pydantic import BaseModel, Field
# import uuid
# from CommonService.indexing.mapping import field_mapper, mapper_os
# from CommonService.indexing.titan_connect import connect_titan_model, generate_titan_embeddings
# from CommonService.chunking.chunking_strategies import universal_chunker

# # CONFIGURATION
# class OpenSearchSettings(BaseModel):
#     """
#     Configuration settings for OpenSearch connection.
#     Compatible with both AWS OpenSearch and OpenSearch Serverless (AOSS).
#     """
    
#     # Basic connection
#     os_endpoint: str = Field(
#         default="a3brd8mlqqwa2qa6ukm3.us-east-1.aoss.amazonaws.com",  
#         description="OpenSearch endpoint or domain"
#     )
#     os_port: int = Field(default=443, description="Port for OpenSearch endpoint")
    
#     # AWS service type: es (OpenSearch Service) or aoss (Serverless)
#     service: Literal["es", "aoss"] = Field(default="aoss")
    
#     # AWS region and local credentials
#     os_region: str = Field(default="us-east-1", description="AWS region, e.g., us-east-1")
#     profile_name: Optional[str] = Field(
#         default="Comm-Prop-Sandbox", 
#         description="AWS CLI profile name"
#     )
    
#     # Connection behavior
#     verify_certs: bool = Field(default=True)
#     timeout: int = Field(default=30)
#     max_retries: int = Field(default=3)
#     retry_on_timeout: bool = Field(default=True)
#     http_compress: bool = Field(default=True)


# # CLIENT BUILDER
# def build_client(settings: OpenSearchSettings) -> OpenSearch:
#     """
#     Create a synchronous OpenSearch client.
#     Works for both:
#     - AWS OpenSearch Service (managed)
#     - AWS OpenSearch Serverless (AOSS)
#     """
    
#     # Create AWS credentials if profile is provided
#     if settings.profile_name:
#         session = boto3.Session(profile_name=settings.profile_name)
#     else:
#         session = boto3.Session()
    
#     credentials = session.get_credentials().get_frozen_credentials()
    
#     # AWS SigV4 authentication
#     awsauth = AWS4Auth(
#         credentials.access_key,
#         credentials.secret_key,
#         settings.os_region,
#         settings.service,
#         session_token=credentials.token,
#     )
    
#     client = OpenSearch(
#         hosts=[{"host": settings.os_endpoint, "port": settings.os_port}],
#         http_auth=awsauth,
#         use_ssl=True,
#         verify_certs=settings.verify_certs,
#         http_compress=settings.http_compress,
#         timeout=settings.timeout,
#         connection_class=RequestsHttpConnection,
#         max_retries=settings.max_retries,
#         retry_on_timeout=settings.retry_on_timeout,
#     )
    
#     return client


# # INDEX MANAGER
# class OpenSearchIndexManager:
#     """
#     Manager class for OpenSearch index operations using AWS profile authentication.
#     """
    
#     def __init__(self, settings: OpenSearchSettings = None, profile_name: str = None):
#         """
#         Initialize OpenSearch client using AWS profile.
        
#         Args:
#             settings: OpenSearchSettings object with configuration
#             profile_name: AWS profile name (overrides settings if provided)
#         """
#         if settings is None:
#             settings = OpenSearchSettings()
        
#         # Override profile name if provided
#         if profile_name:
#             settings.profile_name = profile_name
        
#         self.settings = settings
#         self.client = build_client(settings)
#         print(f"Connected to OpenSearch at {settings.os_endpoint} using profile '{settings.profile_name}'")
    

#     def create_index(self, index_name: str, mapping: Dict[str, Any]) -> Dict[str, Any]:
#         """
#         Create an index with the specified mapping.
        
#         Args:
#             index_name: Name of the index to create
#             mapping: Mapping dictionary from mapper_os() function
        
#         Returns:
#             Response from OpenSearch
#         """
#         try:
#             # Check if index already exists
#             if self.client.indices.exists(index=index_name):
#                 print(f"Index '{index_name}' already exists.")
#                 return {"error": f"Index '{index_name}' already exists", "acknowledged": False}
            
#             # Create index
#             response = self.client.indices.create(
#                 index=index_name,
#                 body=mapping
#             )
#             print(f"✓ Index '{index_name}' created successfully.")
#             return response
        
#         except Exception as e:
#             print(f"✗ Error creating index: {str(e)}")
#             return {"error": str(e), "acknowledged": False}
    
#     def delete_index(self, index_name: str) -> Dict[str, Any]:
#         """
#         Delete an index.
        
#         Args:
#             index_name: Name of the index to delete
        
#         Returns:
#             Response from OpenSearch
#         """
#         try:
#             if not self.client.indices.exists(index=index_name):
#                 print(f"Index '{index_name}' does not exist.")
#                 return {"error": f"Index '{index_name}' does not exist"}
            
#             response = self.client.indices.delete(index=index_name)
#             print(f"✓ Index '{index_name}' deleted successfully.")
#             return response
        
#         except Exception as e:
#             print(f"✗ Error deleting index: {str(e)}")
#             return {"error": str(e)}
    
#     def index_exists(self, index_name: str) -> bool:
#         """
#         Check if an index exists.
        
#         Args:
#             index_name: Name of the index
        
#         Returns:
#             True if index exists, False otherwise
#         """
#         try:
#             return self.client.indices.exists(index=index_name)
#         except Exception as e:
#             print(f"✗ Error checking index existence: {str(e)}")
#             return False
    
#     def insert_document(self, index_name: str, document: Dict[str, Any], 
#                        doc_id: Optional[str] = None) -> Dict[str, Any]:
#         """
#         Insert a single document into the index.
        
#         Args:
#             index_name: Name of the index
#             document: Document to insert
#             doc_id: Optional document ID (if not provided, OpenSearch generates one)
        
#         Returns:
#             Response from OpenSearch
#         """
#         try:
#             response = self.client.index(
#                 index=index_name,
#                 body=document,
#                 id=doc_id,
#                 # refresh=True 
#             )
#             print(f"✓ Document inserted successfully with ID: {response['_id']}")
#             return response
        
#         except Exception as e:
#             print(f"✗ Error inserting document: {str(e)}")
#             return {"error": str(e)}
    
#     def bulk_insert_documents(self, index_name: str, 
#                              documents: List[Dict[str, Any]],
#                              use_custom_ids: bool = None) -> Dict[str, Any]:
#         """
#         Insert multiple documents in bulk.
        
#         Args:
#             index_name: Name of the index
#             documents: List of documents to insert. Each document can optionally 
#                       include '_id' key for custom ID
#             use_custom_ids: Whether to use custom IDs from documents. 
#                            If None, auto-detects based on service type (False for AOSS, True for ES)
        
#         Returns:
#             Response with bulk operation results
#         """
#         try:
#             # Auto-detect if custom IDs should be used based on service type
#             if use_custom_ids is None:
#                 use_custom_ids = (self.settings.service == "es")
#                 if not use_custom_ids:
#                     print("ℹ OpenSearch Serverless detected - custom IDs will be auto-generated")
            
#             # Prepare bulk actions
#             actions = []
#             for doc in documents:
#                 action = {
#                     "_index": index_name,
#                     "_source": {k: v for k, v in doc.items() if k != '_id'}
#                 }
                
#                 # Add custom ID only if allowed and provided
#                 if use_custom_ids and '_id' in doc:
#                     action['_id'] = doc['_id']
#                 elif '_id' in doc:
#                     # Store the custom ID as a field in the document for reference
#                     action['_source']['original_id'] = doc['_id']
                
#                 actions.append(action)
            
#             # Execute bulk operation
#             success, failed = bulk(self.client, actions, refresh=True)
            
#             result = {
#                 "success_count": success,
#                 "failed_count": len(failed) if failed else 0,
#                 "failed_items": failed if failed else []
#             }
            
#             print(f"✓ Bulk insert completed: {success} successful, {len(failed) if failed else 0} failed")
#             return result
        
#         except Exception as e:
#             print(f"✗ Error in bulk insert: {str(e)}")
#             return {"error": str(e)}
    
#     def update_document(self, index_name: str, doc_id: str, 
#                        document: Dict[str, Any]) -> Dict[str, Any]:
#         """
#         Update an existing document.
        
#         Args:
#             index_name: Name of the index
#             doc_id: Document ID to update
#             document: Updated document data
        
#         Returns:
#             Response from OpenSearch
#         """
#         try:
#             response = self.client.update(
#                 index=index_name,
#                 id=doc_id,
#                 body={"doc": document},
#                 refresh=True
#             )
#             print(f"✓ Document {doc_id} updated successfully.")
#             return response
        
#         except Exception as e:
#             print(f"✗ Error updating document: {str(e)}")
#             return {"error": str(e)}
    
#     def get_document(self, index_name: str, doc_id: str) -> Dict[str, Any]:
#         """
#         Retrieve a document by ID.
        
#         Args:
#             index_name: Name of the index
#             doc_id: Document ID
        
#         Returns:
#             Document data
#         """
#         try:
#             response = self.client.get(index=index_name, id=doc_id)
#             return response['_source']
        
#         except Exception as e:
#             print(f"✗ Error retrieving document: {str(e)}")
#             return {"error": str(e)}
    
#     def get_index_mapping(self, index_name: str) -> Dict[str, Any]:
#         """
#         Get the mapping of an index.
        
#         Args:
#             index_name: Name of the index
        
#         Returns:
#             Index mapping
#         """
#         try:
#             response = self.client.indices.get_mapping(index=index_name)
#             return response
#         except Exception as e:
#             print(f"✗ Error getting index mapping: {str(e)}")
#             return {"error": str(e)}
    
#     def get_vector_fields_from_index(self, index_name: str) -> List[str]:
#         """
#         Extract vector field names from the index mapping.
#         Returns field names without the _vector suffix.
        
#         Args:
#             index_name: Name of the index
        
#         Returns:
#             List of base field names that have vector mappings
#         """
#         try:
#             mapping = self.get_index_mapping(index_name)
            
#             if "error" in mapping:
#                 print(f"✗ Error getting mapping: {mapping['error']}")
#                 return []
            
#             # Extract properties from mapping
#             properties = mapping.get(index_name, {}).get("mappings", {}).get("properties", {})
            
#             vector_fields = []
#             for field_name, field_config in properties.items():
#                 # Check if this is a knn_vector field
#                 if field_config.get("type") == "knn_vector" and field_name.endswith("_vector"):
#                     # Remove the _vector suffix to get the base field name
#                     base_field_name = field_name[:-7]  # Remove "_vector"
#                     vector_fields.append(base_field_name)
            
#             if vector_fields:
#                 print(f"✓ Detected vector fields from index: {vector_fields}")
#             else:
#                 print("⚠ No vector fields found in index mapping")
            
#             return vector_fields
        
#         except Exception as e:
#             print(f"✗ Error extracting vector fields: {str(e)}")
#             return []
    
#     # def inject_document(
#     #     self,
#     #     index_name: str,
#     #     document: Dict[str, Any],
#     #     vector_fields: Optional[List[str]] = None,
#     #     chunking_required: bool = False,
#     #     chunking_method: Literal["recursive", "character"] = "recursive",
#     #     chunk_size: int = 1000,
#     #     chunk_overlap: int = 200,
#     #     separators: Optional[List[str]] = None,
#     #     separator: str = "\n\n",
#     #     generate_embeddings: bool = True
#     # ) -> Dict[str, Any]:
#     #     """
#     #     Process a document with optional chunking and insert into OpenSearch.
        
#     #     Args:
#     #         index_name: Name of the index to insert documents
#     #         document: Original document dictionary
#     #         vector_fields: List of field names that should be vectorized (without _vector suffix).
#     #                       If None, automatically detects from index mapping.
#     #         chunking_required: Whether to chunk the document (default: False)
#     #         chunking_method: Chunking strategy - 'recursive' or 'character' (default: 'recursive')
#     #         chunk_size: Maximum size of each chunk (default: 1000)
#     #         chunk_overlap: Overlap between consecutive chunks (default: 200)
#     #         separators: List of separators for recursive splitting (default: None)
#     #         separator: Separator for character splitting (default: "\n\n")
#     #         generate_embeddings: Whether to generate embeddings for vector fields (default: True)
        
#     #     Returns:
#     #         Dictionary with processing results
#     #     """
#     #     try:
#     #         # Auto-detect vector fields if not provided
#     #         if vector_fields is None:
#     #             print("Vector fields not provided, auto-detecting from index mapping...")
#     #             vector_fields = self.get_vector_fields_from_index(index_name)
                
#     #             if not vector_fields:
#     #                 return {
#     #                     "status": "error",
#     #                     "message": "No vector fields found in index mapping and none provided",
#     #                     "chunking_applied": False,
#     #                     "documents_inserted": 0
#     #                 }
#     #         if not chunking_required:
#     #             # No chunking - process single document
#     #             processed_doc = document.copy()
                
#     #             # Generate embeddings for vector fields if required
#     #             if generate_embeddings:
#     #                 for field in vector_fields:
#     #                     if field in document and document[field]:
#     #                         vector_field_name = f"{field}_vector"
#     #                         try:
#     #                             embedding = generate_titan_embeddings(document[field])
#     #                             processed_doc[vector_field_name] = embedding
#     #                         except Exception as e:
#     #                             print(f"✗ Error generating embedding for field '{field}': {str(e)}")
#     #                             # Continue without embedding for this field
                
#     #             # Insert single document
#     #             doc_id = document.get("_id")
#     #             result = self.insert_document(index_name, processed_doc, doc_id)
                
#     #             return {
#     #                 "status": "success",
#     #                 "chunking_applied": False,
#     #                 "documents_inserted": 1,
#     #                 "result": result
#     #             }
            
#     #         else:
#     #             # Chunking required - create multiple documents
#     #             # Collect all chunks for each vector field
#     #             field_chunks = {}
#     #             max_chunks = 0
                
#     #             for field in vector_fields:
#     #                 if field in document and document[field]:
#     #                     text_content = str(document[field])
                        
#     #                     # Apply chunking
#     #                     kwargs = {}
#     #                     if chunking_method == "recursive" and separators is not None:
#     #                         kwargs["separators"] = separators
#     #                     elif chunking_method == "character":
#     #                         kwargs["separator"] = separator
                        
#     #                     chunks = universal_chunker(
#     #                         text=text_content,
#     #                         method=chunking_method,
#     #                         chunk_size=chunk_size,
#     #                         chunk_overlap=chunk_overlap,
#     #                         **kwargs
#     #                     )
                        
#     #                     field_chunks[field] = chunks
#     #                     max_chunks = max(max_chunks, len(chunks))
#     #                     print(f"✓ Field '{field}' split into {len(chunks)} chunks")
                
#     #             if max_chunks == 0:
#     #                 return {
#     #                     "status": "error",
#     #                     "message": "No valid text found in vector fields for chunking",
#     #                     "chunking_applied": True,
#     #                     "documents_inserted": 0
#     #                 }
                
#     #             # Create documents for each chunk
#     #             documents_to_insert = []
                
#     #             for chunk_idx in range(max_chunks):
#     #                 chunk_doc = {}
                    
#     #                 # Copy all non-vector fields from original document
#     #                 for key, value in document.items():
#     #                     if key not in vector_fields and key != "_id":
#     #                         chunk_doc[key] = value
                    
#     #                 # Add chunk index metadata
#     #                 chunk_doc["chunk_index"] = chunk_idx
#     #                 chunk_doc["total_chunks"] = max_chunks
                    
#     #                 # For AOSS, store the custom ID as a field instead of _id
#     #                 # For ES, it will be used as the actual _id
#     #                 if "_id" in document:
#     #                     chunk_doc["_id"] = f"{document['_id']}_chunk_{chunk_idx}"
#     #                     chunk_doc["base_document_id"] = document["_id"]  # Store for easy querying
#     #                 else:
#     #                     chunk_doc["_id"] = f"{uuid.uuid4()}_chunk_{chunk_idx}"
#     #                     chunk_doc["base_document_id"] = str(uuid.uuid4())  # Generate base ID
                    
#     #                 # Add chunked text and generate embeddings for each vector field
#     #                 for field in vector_fields:
#     #                     if field in field_chunks:
#     #                         chunks = field_chunks[field]
                            
#     #                         # Use the chunk if available, otherwise use empty string
#     #                         if chunk_idx < len(chunks):
#     #                             chunk_text = chunks[chunk_idx]
#     #                             chunk_doc[field] = chunk_text
                                
#     #                             # Generate embedding for this chunk
#     #                             if generate_embeddings:
#     #                                 vector_field_name = f"{field}_vector"
#     #                                 try:
#     #                                     embedding = generate_titan_embeddings(chunk_text)
#     #                                     chunk_doc[vector_field_name] = embedding
#     #                                 except Exception as e:
#     #                                     print(f"✗ Error generating embedding for chunk {chunk_idx} of field '{field}': {str(e)}")
#     #                         else:
#     #                             # If this field has fewer chunks, use empty value
#     #                             chunk_doc[field] = ""
#     #                             if generate_embeddings:
#     #                                 chunk_doc[f"{field}_vector"] = []
                    
#     #                 documents_to_insert.append(chunk_doc)
                
#     #             # Bulk insert all chunk documents
#     #             print(f"\nInserting {len(documents_to_insert)} chunked documents...")
#     #             bulk_result = self.bulk_insert_documents(index_name, documents_to_insert)
                
#     #             return {
#     #                 "status": "success",
#     #                 "chunking_applied": True,
#     #                 "chunking_method": chunking_method,
#     #                 "chunk_size": chunk_size,
#     #                 "chunk_overlap": chunk_overlap,
#     #                 "documents_inserted": len(documents_to_insert),
#     #                 "chunks_per_field": {field: len(chunks) for field, chunks in field_chunks.items()},
#     #                 "bulk_result": bulk_result
#     #             }
        
#     #     except Exception as e:
#     #         print(f"✗ Error processing document: {str(e)}")
#     #         return {
#     #             "status": "error",
#     #             "message": str(e),
#     #             "chunking_applied": chunking_required,
#     #             "documents_inserted": 0
#     #         }
    

#     def inject_document(
#             self,
#             index_name: str,
#             document: Dict[str, Any],
#             vector_fields: Optional[List[str]] = None,
#             chunking_required: bool = False,
#             chunking_method: Literal["recursive", "character"] = "recursive",
#             chunk_size: int = 1000,
#             chunk_overlap: int = 200,
#             separators: Optional[List[str]] = None,
#             separator: str = "\n\n",
#             generate_embeddings: bool = True
#         ) -> Dict[str, Any]:
#         """
#         Process a document with optional chunking and insert into OpenSearch (AOSS).
        
#         Args:
#             index_name: Name of the index to insert documents
#             document: Original document dictionary
#             vector_fields: List of field names that should be vectorized (without _vector suffix).
#                         If None, automatically detects from index mapping.
#             chunking_required: Whether to chunk the document (default: False)
#             chunking_method: Chunking strategy - 'recursive' or 'character' (default: 'recursive')
#             chunk_size: Maximum size of each chunk (default: 1000)
#             chunk_overlap: Overlap between consecutive chunks (default: 200)
#             separators: List of separators for recursive splitting (default: None)
#             separator: Separator for character splitting (default: "\n\n")
#             generate_embeddings: Whether to generate embeddings for vector fields (default: True)
        
#         Returns:
#             Dictionary with processing results
#         """
#         try:
#             # Auto-detect vector fields if not provided
#             if vector_fields is None:
#                 print("Vector fields not provided, auto-detecting from index mapping...")
#                 vector_fields = self.get_vector_fields_from_index(index_name)
                
#                 if not vector_fields:
#                     return {
#                         "status": "error",
#                         "message": "No vector fields found in index mapping and none provided",
#                         "chunking_applied": False,
#                         "documents_inserted": 0
#                     }

#             # Ensure document has a base_document_id
#             base_id = document.get("_id", str(uuid.uuid4()))
#             document["base_document_id"] = base_id  # store for querying, not as _id

#             if not chunking_required:
#                 # No chunking - process single document
#                 processed_doc = document.copy()
                
#                 # Generate embeddings for vector fields if required
#                 if generate_embeddings:
#                     for field in vector_fields:
#                         if field in document and document[field]:
#                             vector_field_name = f"{field}_vector"
#                             try:
#                                 embedding = generate_titan_embeddings(document[field])
#                                 processed_doc[vector_field_name] = embedding
#                             except Exception as e:
#                                 print(f"✗ Error generating embedding for field '{field}': {str(e)}")
                
#                 # Insert single document, pass _id explicitly
#                 result = self.insert_document(index_name, processed_doc, base_id)
                
#                 return {
#                     "status": "success",
#                     "chunking_applied": False,
#                     "documents_inserted": 1,
#                     "result": result
#                 }
            
#             else:
#                 # Chunking required - create multiple documents
#                 field_chunks = {}
#                 max_chunks = 0
                
#                 # Chunk each vector field
#                 for field in vector_fields:
#                     if field in document and document[field]:
#                         text_content = str(document[field])
#                         kwargs = {}
#                         if chunking_method == "recursive" and separators is not None:
#                             kwargs["separators"] = separators
#                         elif chunking_method == "character":
#                             kwargs["separator"] = separator
                        
#                         chunks = universal_chunker(
#                             text=text_content,
#                             method=chunking_method,
#                             chunk_size=chunk_size,
#                             chunk_overlap=chunk_overlap,
#                             **kwargs
#                         )
                        
#                         field_chunks[field] = chunks
#                         max_chunks = max(max_chunks, len(chunks))
#                         print(f"✓ Field '{field}' split into {len(chunks)} chunks")
                
#                 if max_chunks == 0:
#                     return {
#                         "status": "error",
#                         "message": "No valid text found in vector fields for chunking",
#                         "chunking_applied": True,
#                         "documents_inserted": 0
#                     }
                
#                 # Create documents for each chunk
#                 documents_to_insert = []
                
#                 for chunk_idx in range(max_chunks):
#                     chunk_doc = {}
                    
#                     # Copy all non-vector fields except _id
#                     for key, value in document.items():
#                         if key not in vector_fields and key != "_id":
#                             chunk_doc[key] = value
                    
#                     # Add chunk metadata
#                     chunk_doc["chunk_index"] = chunk_idx
#                     chunk_doc["total_chunks"] = max_chunks
                    
#                     # Generate chunk-specific _id (not inside body)
#                     chunk_doc_id = f"{base_id}_chunk_{chunk_idx}"
                    
#                     # Add chunked text and embeddings
#                     for field in vector_fields:
#                         chunks = field_chunks.get(field, [])
#                         if chunk_idx < len(chunks):
#                             chunk_text = chunks[chunk_idx]
#                             chunk_doc[field] = chunk_text
                            
#                             if generate_embeddings:
#                                 vector_field_name = f"{field}_vector"
#                                 try:
#                                     embedding = generate_titan_embeddings(chunk_text)
#                                     chunk_doc[vector_field_name] = embedding
#                                 except Exception as e:
#                                     print(f"✗ Error generating embedding for chunk {chunk_idx} of field '{field}': {str(e)}")
#                         else:
#                             # Field has fewer chunks than max_chunks
#                             chunk_doc[field] = ""
#                             if generate_embeddings:
#                                 chunk_doc[f"{field}_vector"] = []
                    
#                     documents_to_insert.append((chunk_doc_id, chunk_doc))
                
#                 # Bulk insert
#                 print(f"\nInserting {len(documents_to_insert)} chunked documents...")
#                 bulk_result = self.bulk_insert_documents(index_name, documents_to_insert)
                
#                 return {
#                     "status": "success",
#                     "chunking_applied": True,
#                     "chunking_method": chunking_method,
#                     "chunk_size": chunk_size,
#                     "chunk_overlap": chunk_overlap,
#                     "documents_inserted": len(documents_to_insert),
#                     "chunks_per_field": {field: len(chunks) for field, chunks in field_chunks.items()},
#                     "bulk_result": bulk_result
#                 }
        
#         except Exception as e:
#             print(f"✗ Error processing document: {str(e)}")
#             return {
#                 "status": "error",
#                 "message": str(e),
#                 "chunking_applied": chunking_required,
#                 "documents_inserted": 0
#             }


#     def close(self):
#         """Close the OpenSearch client connection."""
#         self.client.close()
#         print("Connection closed.")


# # ============================================================================
# # EXAMPLE USAGE
# # ============================================================================
# if __name__ == "__main__":
#     print("="*80)
#     print("OpenSearch Index Manager - AWS Profile Authentication")
#     print("="*80 + "\n")
    
#     # ========== STEP 1: Define Field Configuration ==========
#     field_configuration = {
#         "text_fields": [
#             "Data",
#             "Description",
#             "ReasonIdentified",
#             "Title"
#         ],
#         "date_fields": [
#             "DateTime"
#         ],
#         "keyword_fields": [
#             "URL",
#             "Concerns",
#             "EmergingRiskName",
#             "Region",
#             "MiscTopics",
#             "NAICSCODE",
#             "NAICSDescription",
#             "Source",
#             "Tag",
#             "original_id",  # For storing custom IDs in AOSS
#             "base_document_id"  # For grouping chunks
#         ],
#         "int_fields": [
#             "chunk_index",
#             "total_chunks"
#         ],
#         "object_fields": {
#             "source_meta": ["rss_entry", "title"]
#         },
#         "vector_fields": [
#             "Data",
#             "Description",
#             "ReasonIdentified",
#             "Title"
#         ],
#         "vector_config": {
#             "dimension": 1536,
#             "method_name": "hnsw",
#             "space_type": "innerproduct",
#             "engine": "faiss"
#         }
#     }

#     # ========== STEP 2: Generate Mapping ==========
#     print("Generating mapping...")
#     mapping = mapper_os(field_configuration)
#     print(json.dumps(mapping, indent=2))
#     print("✓ Mapping generated\n")
    
#     # ========== STEP 3: Initialize OpenSearch Manager ==========
#     os_manager = OpenSearchIndexManager(profile_name="Comm-Prop-Sandbox")
#     print()
    
#     # ========== STEP 4: Create Index ==========
#     index_name = "ei_articles_index_sample"
#     print(f"Creating index '{index_name}'...")
#     create_response = os_manager.create_index(index_name, mapping)
#     print()
    
#     # ========== STEP 5: Sample Document ==========
#     # sample_document = {
#     #     "_id": "doc123",
#     #     "Title": "Climate Change Impact on Agriculture",
#     #     "Description": "This is a detailed description about how climate change affects agricultural practices worldwide. " * 50,
#     #     "Data": "Climate change is causing significant shifts in weather patterns, affecting crop yields and farming methods. " * 50,
#     #     "ReasonIdentified": "Identified through multiple environmental studies and agricultural reports.",
#     #     "URL": "https://example.com/article",
#     #     "Concerns": "Environmental",
#     #     "EmergingRiskName": "Climate Risk",
#     #     "Region": "Global",
#     #     "DateTime": "2025-01-15T10:30:00Z",
#     #     "Source": "Research Institute",
#     #     "Tag": "Agriculture",
#     #     "source_meta": {
#     #         "rss_entry": "entry_001",
#     #         "title": "Agriculture Report"
#     #     }
#     # }

#     sample_document = {
#         "original_id": "doc123",
#         "URL": "https://techxplore.com/news/2025-10-startup-sunlight-demand-dark.html",
#         "DateTime": "2025-10-13T14:09:48.853392",
#         "Concerns": ["property damage", "lawsuits", "liability", "new technology", "new research"],
#         "Data": "A US startup plans to deliver 'sunlight on demand' after dark. Can it work? Would we want it to? Topics Week's top Latest news Unread news Subscribe Science X Account Sign In Sign in with Forget Password? Not a member? Sign up Learn more Automotive Business Computer Sciences Consumer & Gadgets Electronics & Semiconductors Energy & Green Tech Engineering Hardware Hi Tech & Innovation Internet Machine learning & AI Other Robotics Security Software Telecom Discover more light Light Sciences lights Science Electronics electronics share this! 29 Tweet Share Email Home Energy & Green Tech October 11, 2025 The GIST A US startup plans to deliver 'sunlight on demand' after dark.Can it work? Would we want it to? by Michael J. I. Brown, Matthew Kenworthy, The Conversation edited by Gaby Clark , reviewed by Andrew Zinin Editors\\' notes This article has been reviewed according to Science X\\'s editorial process and policies . Editors have highlighted the following attributes while ensuring the content\\'s credibility: fact-checked trusted source written by researcher(s) proofread Credit: Unsplash/CC0 Public Domain A proposed constellation of satellites has astronomers very worried. Unlike satellites that reflect sunlight and produce light pollution as an unfortunate byproduct, the ones by US startup Reflect Orbital would produce light pollution by design. The company promises to produce \"sunlight on demand\" with mirrors that beam sunlight down to Earth so solar farms can operate after sunset . It plans to start with an 18-meter test satellite named Earendil-1 which the company has applied to launch in 2026 . It would eventually be followed by about 4,000 satellites in orbit by 2030, according to the latest reports . So how bad would the light pollution be? And perhaps more importantly, can Reflect Orbital\\'s satellites even work as advertised? Bouncing sunlight In the same way you can bounce sunlight off a watch face to produce a spot of light, Reflect Orbital\\'s satellites would use mirrors to beam light onto a patch of Earth. But the scale involved is vastly different. Reflect Orbital\\'s satellites would orbit about 625km above the ground, and would eventually have mirrors 54 meters across . When you bounce light off your watch onto a nearby wall, the spot of light can be very bright. But if you bounce it onto a distant wall, the spot becomes larger—and dimmer. This is because the sun is not a point of light, but spans half a degree in angle in the sky. This means that at large distances, a beam of sunlight reflected off a flat mirror spreads out with an angle of half a degree. What does that mean in practice? Let\\'s take a satellite reflecting sunlight over a distance of roughly 800km—because a 625km-high satellite won\\'t always be directly overhead, but beaming the sunlight at an angle. The illuminated patch of ground would be at least 7km across. Even a curved mirror or a lens can\\'t focus the sunlight into a tighter spot due to the distance and the half-degree angle of the sun in the sky. ",
#         "Description": "A proposed constellation of satellites has astronomers very worried. Unlike satellites that reflect sunlight and produce light pollution as an unfortunate byproduct, the ones by US startup Reflect Orbital would produce light ...",
#         "EmergingRiskName": ["Artificial Intelligence", "Climate Change"],
#         "Region": "",
#         "MiscTopics": ["Construction Industry"],
#         "NAICSCODE": ["221114", "334413", "334516"],
#         "NAICSDescription": ["Solar Electric Power Generation", "Semiconductor and Related Device Manufacturing", "Analytical Laboratory Instrument Manufacturing"],
#         "ReasonIdentified": "The proposed satellite constellation for beaming sunlight to Earth presents significant liability and regulatory concerns for insurers. The potential for severe light pollution poses risks to astronomy and ecosystems, while technical feasibility issues raise questions about business interruption coverage. Insurers should carefully assess the environmental impacts and compliance challenges associated with this emerging technology.",
#         "Source": "rss-feed",
#         "source_meta": {
#             "rss_entry": "A US startup plans to deliver 'sunlight on demand' after dark. Can it work? Would we want it to?",
#             "title": ""
#         },
#         "Tag": "Potential New Trend",
#         "Title": "A US startup plans to deliver 'sunlight on demand' after dark. Can it work? Would we want it to?"
#     }
    
    
#     # Vector fields (without _vector suffix)
#     vector_fields = ["Data", "Description", "ReasonIdentified", "Title"]
    
#     # ========== STEP 6: Process Document WITHOUT Chunking ==========
#     print("\n" + "="*80)
#     print("EXAMPLE 1: Process document WITH recursive chunking (auto-detect vector fields)")
#     print("="*80 + "\n")
    
#     sample_document["_id"] = "doc124"  # Different ID for chunked version
#     result2 = os_manager.inject_document(
#         index_name=index_name,
#         document=sample_document,
#         # vector_fields parameter is omitted - will auto-detect!
#         chunking_required=False,
#         # chunking_method="recursive",
#         # chunk_size=1500,
#         # chunk_overlap=100,
#         generate_embeddings=True
#     )
#     print(f"\nResult: {json.dumps(result2, indent=2)}")
    
    