from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional
import aioboto3
import asyncio
import logging
import json
import time
from botocore.config import Config
from botocore.exceptions import ClientError, EndpointConnectionError
import numpy as np
from .config import ModelSettings
from CommonService.async_commonsession.commonsession import CommonSession

# -------------------- Logger --------------------
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

# -------------------- Base Class --------------------
class BedrockModelBase(ABC):
    """
    Abstract base class for all Bedrock model adapters.
    Defines the interface (call_model) for any Bedrock model.
    """

    # def __init__(self, model_id: str, region_name: str = "us-east-1", **kwargs):
    def __init__(self, **kwargs):
        self.model_id = kwargs.get("model_id", "")
        self.dimensions = kwargs.get("dimensions", "")
        self.normalize = kwargs.get("normalize", "")

        self.profile_name = kwargs.get("profile_name", "")
        self.region_name = kwargs.get("region_name", "")
        self.endpoint = kwargs.get("endpoint", "")

        self.boto_config = Config(
            connect_timeout=kwargs.get("connect_timeout", 600),
            read_timeout=kwargs.get("read_timeout", 600),
        )
        # self.connect_timeout = kwargs.get("connect_timeout", ModelSettings.connect_timeout)
        # self.read_timeout = kwargs.get("read_timeout", ModelSettings.read_timeout)
        self.verify = kwargs.get("verify", False)
        self.max_retries = kwargs.get("max_retries", 3)
        self.retry_delay = kwargs.get("retry_delay", 1.0)

    @abstractmethod
    async def generate_embedding(self, input_data: Any, **kwargs) -> Dict:
        """
        generate embedding.
        Must be implemented by concrete adapters.
        """
        pass

class InvokeAdapter(BedrockModelBase):
    """
    Adapter for Invoke API (embeddings, text generation, etc.)
    """

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        # if self.profile_name:
        #     self.session = aioboto3.Session(profile_name=self.profile_name)
        # else:
        #     self.session = aioboto3.Session()
        # with CommonSession(
        #     client_name="bedrock-runtime",
        #     region=self.region_name,
        #     profile_name=self.profile_name
        # ) as client:
        #     self.client = client
            # pass  # Just to validate the session creation

    async def generate_embedding(
        self,
        # input_text: str,
        payload: dict,
        model_id: str = None,
        # stream: bool = False,
        
        **kwargs
    ) -> Dict:
        self.model_id = model_id or self.model_id
        # self.normalize = payload.get("normalize", False)
        if model_id == "amazon.titan-embed-text-v1" and "normalize" in payload:
            self.normalize = payload.pop("normalize")
        # payload = {"inputText": input_text}
        # if self.normalize:
        #     payload["normalize"] = True
        # if self.dimensions:
        #     payload["dimensions"] = self.dimensions

        # if stream:
        #     return self._stream_response(payload, **kwargs)
        # else:
        return await self._invoke_with_retry(payload)
        
    def _normalise_vector(self, vector):
        if vector is None:
            return None
        norm = np.linalg.norm(vector)
        if norm == 0:
            return vector.tolist()
        return (vector / norm).tolist()

    async def _invoke_with_retry(self, payload: Dict) -> Dict:
        attempt = 0
        while attempt < self.max_retries:
            try:
                # async with self.session.client(
                #     "bedrock-runtime", 
                #     region_name=self.region_name,
                #     config=self.boto_config,
                #     endpoint_url=self.endpoint,
                #     verify=self.verify
                # ) as client:
                async with CommonSession(
                    client_name="bedrock-runtime",
                    region=self.region_name,
                    profile_name=self.profile_name
                ) as client:
                    logger.debug(f"Making bedrock call with payload: {payload}")
                    response = await client.invoke_model(
                        modelId=self.model_id,
                        body=json.dumps(payload),
                        contentType="application/json",
                        accept="application/json"
                    )
                    logger.info(f"Invoke called successfully: {payload}")
                    logger.debug(f"Response metadata: {response.get('ResponseMetadata', {})}")
                    
                    # Read the response body while connection is still open
                    if 'body' in response:
                        body_content = await response['body'].read()
                        if self.model_id == "amazon.titan-embed-text-v1" and getattr(self, "normalize", False):
                            result = json.loads(body_content.decode('utf-8'))
                            embedding_vector = result.get('embedding', [])

                            # if self.normalize:
                            embedding_vector = self._normalise_vector(np.array(embedding_vector))
                            result['embedding'] = embedding_vector
                            body_content = json.dumps(result).encode('utf-8')


                        response['body_content'] = body_content
                        logger.debug(f"Response body read successfully, size: {len(body_content)} bytes")
                    

                    return response
            except Exception as e:
                logger.warning(f"Attempt {attempt + 1} failed: {e}")
                attempt += 1
                if attempt < self.max_retries:
                    await asyncio.sleep(self.retry_delay * (2 ** (attempt - 1)))
        raise RuntimeError(f"Failed to invoke Invoke model {self.model_id} after {self.max_retries} attempts")

    async def _stream_response(self, payload: Dict, **kwargs):
        async with self.session.client(
            "bedrock-runtime", 
            region_name=self.region_name, 
            config=self.boto_config,
            endpoint_url=self.endpoint,
            verify=self.verify
        ) as client:
            # response_stream = await client.invoke_model_with_response_stream(**payload, **kwargs)
            response_stream = await client.invoke_model_with_response_stream(
                modelId=self.model_id,
                body=json.dumps(payload),
                contentType="application/json",
                accept="application/json"
            )
            async for event in response_stream['body']:
                yield event

# # -------------------- Concrete Adapters --------------------
# class ConverseAdapter(BedrockModelBase):
#     """
#     Adapter for Converse API.
#     """

#     def __init__(self, model_id: str, region_name: str = "us-east-1", max_retries: int = 3, retry_delay: float = 1.0, **kwargs):
#         super().__init__(model_id, region_name, **kwargs)
#         self.client = boto3.client("bedrock", region_name=self.region_name, **kwargs)
#         self.max_retries = max_retries
#         self.retry_delay = retry_delay

#     def call_model(
#         self,
#         messages: List[Dict[str, str]],
#         session_id: Optional[str] = None,
#         stream: bool = False,
#         **kwargs
#     ) -> Dict:
#         payload = {"modelId": self.model_id, "messages": messages}
#         if session_id:
#             payload["sessionId"] = session_id

#         if stream:
#             return self._stream_response(payload, **kwargs)
#         else:
#             return self._invoke_with_retry(payload)

#     def _invoke_with_retry(self, payload: Dict) -> Dict:
#         attempt = 0
#         while attempt < self.max_retries:
#             try:
#                 response = self.client.invoke_model(**payload)
#                 logger.info(f"Converse called: {payload}")
#                 return response
#             except (ClientError, EndpointConnectionError) as e:
#                 logger.warning(f"Attempt {attempt + 1} failed: {e}")
#                 attempt += 1
#                 time.sleep(self.retry_delay * (2 ** (attempt - 1)))
#         raise RuntimeError(f"Failed to invoke Converse model {self.model_id} after {self.max_retries} attempts")

#     def _stream_response(self, payload: Dict, **kwargs):
#         response_stream = self.client.invoke_model(**payload, **kwargs, response_stream=True)
#         for event in response_stream:
#             yield event




# # -------------------- Selector --------------------
# def BedrockAdapterFactory(model_id: str, region_name: str = "us-east-1", **kwargs) -> BedrockModelBase:
#     """
#     Factory to return the correct adapter based on model type.
#     Heuristic: 'converse' in model_id => Converse API, else Invoke API
#     """
#     if "converse" in model_id.lower():
#         return ConverseAdapter(model_id=model_id, region_name=region_name, **kwargs)
#     else:
#         return InvokeAdapter(model_id=model_id, region_name=region_name, **kwargs)
