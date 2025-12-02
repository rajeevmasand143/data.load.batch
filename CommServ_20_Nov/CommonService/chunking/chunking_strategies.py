import json
import numpy as np
from typing import List, Optional
from pydantic import BaseModel
from langchain_text_splitters import (
    CharacterTextSplitter,
    RecursiveCharacterTextSplitter,
)
# from sklearn.metrics.pairwise import cosine_similarity
import logging
import boto3
# from bedrock_client import BedrockClient, BedrockConfig

logger = logging.getLogger(__name__)


def recursive_character_splitter(text: str, chunk_size: int = 1000, chunk_overlap: int = 200,
        separators: Optional[List[str]] = None) -> List[str]:
        """
        Split text recursively using character boundaries.
        Tries to split on separators in order: paragraphs, sentences, words, characters.

        Args:
            text: Text to split
            chunk_size: Max size of each chunk
            chunk_overlap: Overlap between consecutive chunks
            separators: List of separators to try (default: optimal for most texts)

        Returns:
            List of text chunks
        """
        try:
            if separators is None:
                separators = ["\n\n", "\n", ". ", " ", ""]

            splitter = RecursiveCharacterTextSplitter(
                chunk_size=chunk_size,
                chunk_overlap=chunk_overlap,
                separators=separators
            )
            chunks = splitter.split_text(text)
            logger.info(f"Recursive character splitting: {len(chunks)} chunks created")
            return [c for c in chunks if c.strip()]

        except Exception as e:
            logger.error(f"Error in recursive character splitting: {e}")
            raise


def character_splitter(text: str, chunk_size: int = 1000, chunk_overlap: int = 200, 
                separator: str = "") -> List[str]:
        """
        Split text by fixed character boundaries.

        Args:
            text: Text to split
            chunk_size: Max size of each chunk
            chunk_overlap: Overlap between consecutive chunks
            separator: Character separator (empty string splits at every character)

        Returns:
            List of text chunks
        """
        try:
            splitter = CharacterTextSplitter(
                chunk_size=chunk_size,
                chunk_overlap=chunk_overlap,
                separator=separator
            )
            chunks = splitter.split_text(text)
            logger.info(f"Character splitting: {len(chunks)} chunks created")
            return [c for c in chunks if c.strip()]

        except Exception as e:
            logger.error(f"Error in character splitting: {e}")
            raise


def universal_chunker(text: str, method: str = "recursive", chunk_size: int = 1000,
        chunk_overlap: int = 200, **kwargs) -> List[str]:
        """
        Universal chunking method supporting multiple strategies.

        Args:
            text: Text to split
            method: Chunking method ('recursive', 'character', or 'semantic')
            chunk_size: Max size of each chunk
            chunk_overlap: Overlap between consecutive chunks
            **kwargs: Additional arguments for specific methods

        Returns:
            List of text chunks
        """
        method = method.lower().strip()

        if method in ["recursive", "recursivecharactertextsplitter"]:
            return recursive_character_splitter(
                text,
                chunk_size=chunk_size,
                chunk_overlap=chunk_overlap,
                separators=kwargs.get("separators")
            )

        elif method in ["character", "charactertextsplitter"]:
            return character_splitter(
                text,
                chunk_size=chunk_size,
                chunk_overlap=chunk_overlap,
                separator=kwargs.get("separator", "")
            )

        else:
            raise ValueError(f"Unknown chunking method: {method}")





# class BedrockTextChunker:
#     """Text chunking utility using Bedrock Titan embeddings for semantic analysis."""

#     def __init__(
#         self,
#         bedrock_client: BedrockClient,
#         titan_embedding_model: str = "amazon.titan-embed-text-v1"
#     ):
#         """
#         Initialize the chunker with Bedrock client and Titan embedding model.

#         Args:
#             bedrock_client: Configured BedrockClient instance
#             titan_embedding_model: Model ID for Titan embeddings
#         """
#         self.bedrock_client = bedrock_client
#         self.titan_embedding_model = titan_embedding_model
#         self.embedding_cache = {}

#     def _get_titan_embeddings(self, texts: List[str]) -> np.ndarray:
#         """
#         Get embeddings from Amazon Titan model via Bedrock.

#         Args:
#             texts: List of text strings to embed

#         Returns:
#             numpy array of embeddings (shape: [n_texts, embedding_dim])
#         """
#         try:
#             embeddings = []
#             for text in texts:
#                 # Check cache first
#                 if text in self.embedding_cache:
#                     embeddings.append(self.embedding_cache[text])
#                     continue

#                 # Prepare request body for Titan embedding model
#                 body = {
#                     "inputText": text
#                 }

#                 response = self.bedrock_client.client.invoke_model(
#                     modelId=self.titan_embedding_model,
#                     contentType="application/json",
#                     accept="application/json",
#                     body=json.dumps(body)
#                 )

#                 response_body = json.loads(response["body"].read().decode("utf-8"))
#                 embedding = response_body.get("embedding", [])
                
#                 # Cache the embedding
#                 self.embedding_cache[text] = embedding
#                 embeddings.append(embedding)
                
#                 logger.info(f"Retrieved embedding for text of length {len(text)}")

#             return np.array(embeddings)

#         except Exception as e:
#             logger.error(f"Error getting Titan embeddings: {e}")
#             raise


#     def recursive_character_splitter(
#         self,
#         text: str,
#         chunk_size: int = 1000,
#         chunk_overlap: int = 200,
#         separators: Optional[List[str]] = None
#     ) -> List[str]:
#         """
#         Split text recursively using character boundaries.
#         Tries to split on separators in order: paragraphs, sentences, words, characters.

#         Args:
#             text: Text to split
#             chunk_size: Max size of each chunk
#             chunk_overlap: Overlap between consecutive chunks
#             separators: List of separators to try (default: optimal for most texts)

#         Returns:
#             List of text chunks
#         """
#         try:
#             if separators is None:
#                 separators = ["\n\n", "\n", ". ", " ", ""]

#             splitter = RecursiveCharacterTextSplitter(
#                 chunk_size=chunk_size,
#                 chunk_overlap=chunk_overlap,
#                 separators=separators
#             )
#             chunks = splitter.split_text(text)
#             logger.info(f"Recursive character splitting: {len(chunks)} chunks created")
#             return [c for c in chunks if c.strip()]

#         except Exception as e:
#             logger.error(f"Error in recursive character splitting: {e}")
#             raise


#     def character_splitter(
#         self,
#         text: str,
#         chunk_size: int = 1000,
#         chunk_overlap: int = 200,
#         separator: str = ""
#     ) -> List[str]:
#         """
#         Split text by fixed character boundaries.

#         Args:
#             text: Text to split
#             chunk_size: Max size of each chunk
#             chunk_overlap: Overlap between consecutive chunks
#             separator: Character separator (empty string splits at every character)

#         Returns:
#             List of text chunks
#         """
#         try:
#             splitter = CharacterTextSplitter(
#                 chunk_size=chunk_size,
#                 chunk_overlap=chunk_overlap,
#                 separator=separator
#             )
#             chunks = splitter.split_text(text)
#             logger.info(f"Character splitting: {len(chunks)} chunks created")
#             return [c for c in chunks if c.strip()]

#         except Exception as e:
#             logger.error(f"Error in character splitting: {e}")
#             raise

#     # def semantic_chunker(
#     #     self,
#     #     text: str,
#     #     chunk_size: int = 1000,
#     #     similarity_threshold: float = 0.6,
#     #     min_chunk_size: int = 100
#     # ) -> List[str]:
#     #     """
#     #     Split text using semantic similarity via Titan embeddings.
#     #     Groups semantically similar sentences together.

#     #     Args:
#     #         text: Text to split
#     #         chunk_size: Target size for chunks (soft limit for semantic chunks)
#     #         similarity_threshold: Cosine similarity threshold (0-1)
#     #         min_chunk_size: Minimum character size before forcing a break

#     #     Returns:
#     #         List of semantically coherent text chunks
#     #     """
#     #     try:
#     #         # Tokenize into sentences
#     #         sentences = nltk.sent_tokenize(text)
#     #         if not sentences:
#     #             return [text]

#     #         logger.info(f"Semantic chunking: processing {len(sentences)} sentences")

#     #         # Get embeddings for all sentences
#     #         embeddings = self._get_titan_embeddings(sentences)

#     #         chunks = []
#     #         current_chunk = sentences[0]
#     #         current_embedding = embeddings[0]

#     #         for i in range(1, len(sentences)):
#     #             # Calculate cosine similarity between consecutive sentences
#     #             similarity = cosine_similarity(
#     #                 [current_embedding],
#     #                 [embeddings[i]]
#     #             )[0][0]

#     #             # Decide whether to add to current chunk or start new one
#     #             should_break = (
#     #                 similarity < similarity_threshold or
#     #                 len(current_chunk) > chunk_size
#     #             )

#     #             if should_break and len(current_chunk) >= min_chunk_size:
#     #                 chunks.append(current_chunk.strip())
#     #                 current_chunk = sentences[i]
#     #                 current_embedding = embeddings[i]
#     #             else:
#     #                 current_chunk += " " + sentences[i]
#     #                 # Update embedding as moving average for chunk representation
#     #                 current_embedding = (current_embedding + embeddings[i]) / 2

#     #         if current_chunk.strip():
#     #             chunks.append(current_chunk.strip())

#     #         logger.info(f"Semantic chunking: {len(chunks)} chunks created")
#     #         return chunks

#     #     except Exception as e:
#     #         logger.error(f"Error in semantic chunking: {e}")
#     #         raise


#     def universal_chunker(
#         self,
#         text: str,
#         method: str = "recursive",
#         chunk_size: int = 1000,
#         chunk_overlap: int = 200,
#         **kwargs
#     ) -> List[str]:
#         """
#         Universal chunking method supporting multiple strategies.

#         Args:
#             text: Text to split
#             method: Chunking method ('recursive', 'character', or 'semantic')
#             chunk_size: Max size of each chunk
#             chunk_overlap: Overlap between consecutive chunks
#             **kwargs: Additional arguments for specific methods

#         Returns:
#             List of text chunks
#         """
#         method = method.lower().strip()

#         if method in ["recursive", "recursivecharactertextsplitter"]:
#             return self.recursive_character_splitter(
#                 text,
#                 chunk_size=chunk_size,
#                 chunk_overlap=chunk_overlap,
#                 separators=kwargs.get("separators")
#             )

#         elif method in ["character", "charactertextsplitter"]:
#             return self.character_splitter(
#                 text,
#                 chunk_size=chunk_size,
#                 chunk_overlap=chunk_overlap,
#                 separator=kwargs.get("separator", "")
#             )

#         elif method in ["semantic", "semantic_chunking"]:
#             return self.semantic_chunker(
#                 text,
#                 chunk_size=chunk_size,
#                 similarity_threshold=kwargs.get("similarity_threshold", 0.6),
#                 min_chunk_size=kwargs.get("min_chunk_size", 100)
#             )

#         else:
#             raise ValueError(f"Unknown chunking method: {method}")
