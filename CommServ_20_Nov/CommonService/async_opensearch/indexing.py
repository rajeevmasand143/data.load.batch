"""
indexing.py — OpenSearch utilities for creating indices, inserting
documents (news articles) with chunking + embeddings, and performing
semantic + keyword hybrid search.
"""

import json
from typing import List, Dict, Any, Callable, Optional, Union
from opensearchpy import OpenSearch


# ---------- Helper: text chunking ----------

def chunk_text(text: str, chunk_size: int = 1024, chunk_overlap: int = 128) -> List[str]:
    """Split long text into overlapping chunks."""
    if not text:
        return []
    chunks = []
    start = 0
    text_length = len(text)
    while start < text_length:
        end = start + chunk_size
        chunk = text[start:end]
        chunks.append(chunk)
        if end >= text_length:
            break
        start += chunk_size - chunk_overlap
    return chunks


# ---------- Helper: embedding ----------

def default_embedder(model_name: str = "all-MiniLM-L6-v2") -> Callable[[List[str]], List[List[float]]]:
    """
    Return a function that embeds text using a SentenceTransformer model.
    The returned function takes a list of texts and returns a list of vectors.
    """
    try:
        from sentence_transformers import SentenceTransformer
    except ImportError as e:
        raise ImportError(
            "sentence-transformers not installed. Please install it via "
            "`pip install sentence-transformers` or provide your own embedder."
        ) from e

    model = SentenceTransformer(model_name)

    def embed(texts: List[str]) -> List[List[float]]:
        return model.encode(texts, show_progress_bar=False, convert_to_numpy=True).tolist()

    return embed


# ---------- Index creation ----------

def create_index(
    client: OpenSearch,
    index_name: str,
    dimension: int = 384,
    properties: Optional[Dict[str, Any]] = None,
    use_knn: bool = True,
) -> Dict[str, Any]:
    """
    Create an OpenSearch index for document storage with an embedding field.
    """
    exists = client.indices.exists(index=index_name)
    if exists:
        return {"message": f"Index '{index_name}' already exists."}

    if properties is None:
        if use_knn:
            properties = {
                "title": {"type": "text"},
                "content": {"type": "text"},
                "source": {"type": "keyword"},
                "published_at": {"type": "date"},
                # "embedding": {"type": "knn_vector", "dimension": dimension},
            }
        else:
            properties = {
                "title": {"type": "text"},
                "content": {"type": "text"},
                "source": {"type": "keyword"},
                "published_at": {"type": "date"},
                # "embedding": {"type": "dense_vector", "dims": dimension},
            }

    body = {
        # "settings": {"index": {"knn": use_knn}},
        "mappings": {"properties": properties},
    }

    resp = client.indices.create(index=index_name, body=body)
    return resp


# ---------- Document insertion ----------

def insert_documents(
    client: OpenSearch,
    index_name: str,
    documents: List[Dict[str, Any]],
    embedder: Optional[Callable[[List[str]], List[List[float]]]] = None,
    chunk_size: int = 1024,
    chunk_overlap: int = 128,
    batch_size: int = 100,
) -> Dict[str, Any]:
    """
    Insert documents into an OpenSearch index, chunking and embedding their content.
    """
    if embedder is None:
        embedder = default_embedder()

    total_chunks = 0
    indexed = 0
    errors = []

    for doc in documents:
        doc_id = doc.get("id")
        title = doc.get("title", "")
        content = doc.get("content", "")
        source = doc.get("source", "")
        published_at = doc.get("published_at")

        chunks = chunk_text(content, chunk_size, chunk_overlap)
        total_chunks += len(chunks)

        # Compute embeddings for chunks
        embeddings = embedder(chunks)
        if len(embeddings) != len(chunks):
            raise ValueError("Embedder returned mismatched number of embeddings")

        # Prepare bulk payload
        actions = []
        for i, (chunk, emb) in enumerate(zip(chunks, embeddings)):
            payload = {
                "title": title,
                "content": chunk,
                "source": source,
                "published_at": published_at,
                "embedding": emb,
                "doc_parent_id": doc_id,
                "chunk_index": i,
            }
            actions.append({"index": {"_index": index_name}})
            actions.append(payload)

            if len(actions) / 2 >= batch_size:
                ndjson = "\n".join(json.dumps(a) for a in actions) + "\n"
                resp = client.bulk(body=ndjson)
                if resp.get("errors"):
                    errors.append(resp)
                else:
                    indexed += len(actions) // 2
                actions.clear()

        # Final remaining batch
        if actions:
            ndjson = "\n".join(json.dumps(a) for a in actions) + "\n"
            resp = client.bulk(body=ndjson)
            if resp.get("errors"):
                errors.append(resp)
            else:
                indexed += len(actions) // 2

    return {
        "total_chunks": total_chunks,
        "indexed": indexed,
        "errors": len(errors),
    }


# ---------- Search (semantic + keyword) ----------

# def search_documents(
#     client: OpenSearch,
#     index_name: str,
#     query: str,
#     embedder: Optional[Callable[[List[str]], List[List[float]]]] = None,
#     top_k: int = 10,
#     alpha: float = 0.5,
#     use_knn: bool = True,
# ) -> List[Dict[str, Any]]:
#     """
#     Perform a hybrid search combining vector similarity and keyword match.

#     Args:
#         client: OpenSearch client
#         index_name: Target index name
#         query: Search query text
#         embedder: Function(texts)->vectors, defaults to SentenceTransformer
#         top_k: Number of results to return
#         alpha: Blend ratio between vector and text relevance (0=keyword only, 1=vector only)
#         use_knn: Whether the index uses knn_vector or dense_vector
#     """
#     if embedder is None:
#         embedder = default_embedder()
#     query_vec = embedder([query])[0]

#     # Vector part (semantic)
#     if use_knn:
#         vector_query = {
#             "knn": {
#                 "field": "embedding",
#                 "query_vector": query_vec,
#                 "k": top_k,
#                 "num_candidates": top_k * 3
#             }
#         }
#     else:
#         vector_query = {
#             "script_score": {
#                 "query": {"match_all": {}},
#                 "script": {
#                     "source": "cosineSimilarity(params.q, 'embedding') + 1.0",
#                     "params": {"q": query_vec}
#                 }
#             }
#         }

#     # Keyword part
#     keyword_query = {"multi_match": {"query": query, "fields": ["title^2", "content"]}}

#     # Hybrid query using rank_feature blending (OpenSearch 2.x compatible)
#     body = {
#         "size": top_k,
#         "query": {
#             "bool": {
#                 "should": [
#                     {"match": {"title": {"query": query, "boost": 2}}},
#                     {"match": {"content": {"query": query}}},
#                 ]
#             }
#         }
#     }

#     # If KNN supported, combine vector and text ranking
#     if use_knn:
#         knn_body = {
#             "size": top_k,
#             "query": {
#                 "knn": {
#                     "embedding": {
#                         "vector": query_vec,
#                         "k": top_k,
#                     }
#                 }
#             }
#         }

#         # Use OpenSearch "rank" fusion if available
#         # (simplify by doing a vector query and keyword query separately, then merging)
#         text_results = client.search(index=index_name, body=body)
#         vector_results = client.search(index=index_name, body=knn_body)

#         combined = {}
#         for res in text_results["hits"]["hits"]:
#             combined[res["_id"]] = res["_source"]
#             combined[res["_id"]]["score"] = res["_score"] * (1 - alpha)
#         for res in vector_results["hits"]["hits"]:
#             combined.setdefault(res["_id"], res["_source"])
#             combined[res["_id"]]["score"] = combined.get(res["_id"], {}).get("score", 0) + res["_score"] * alpha

#         # Sort by combined score
#         return sorted(combined.values(), key=lambda x: -x.get("score", 0))[:top_k]

#     # Otherwise, pure dense_vector search
#     else:
#         resp = client.search(index=index_name, body={"size": top_k, "query": vector_query})
#         hits = [
#             {"score": hit["_score"], **hit["_source"]}
#             for hit in resp["hits"]["hits"]
#         ]
#         return hits


def search_documents(client, index_name, query):
    # Use a simple match query for text search
    text_body = {
        "size": 5,
        "query": {
            "multi_match": {
                "query": query,
                "fields": ["title", "content"]
            }
        }
    }

    resp = client.search(index=index_name, body=text_body)
    hits = resp["hits"]["hits"]
    results = [
        {"title": h["_source"]["title"], "score": h["_score"]}
        for h in hits
    ]
    return results

