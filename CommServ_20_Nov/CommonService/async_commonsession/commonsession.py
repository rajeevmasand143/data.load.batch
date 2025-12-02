import aioboto3

class CommonSession:
    def __init__(self, client_name: str, region: str, profile_name: str = None):
        if not isinstance(client_name, str) or not isinstance(region, str):
            raise ValueError("client_name and region must be strings")

        self.client_name = client_name
        self.region = region
        self.profile_name = profile_name
        self.client = None

        if self.profile_name:
            self.session = aioboto3.Session(profile_name=self.profile_name)
        else:
            self.session = aioboto3.Session()

    async def __aenter__(self):
        self.client = await self.session.client(
            service_name=self.client_name,
            region_name=self.region,
            verify=False
        ).__aenter__()
        return self.client

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self.client:
            await self.client.__aexit__(exc_type, exc_val, exc_tb)























# async def main():

#     async with CommonSession(client_name="s3", region="us-east-1", profile_name="Comm-Prop-Sandbox") as s3_client:
#         response = await s3_client.list_buckets()
#         print(response)
#     print("-"*50)

#     async with CommonSession(client_name="bedrock", region="us-east-1", profile_name="Comm-Prop-Sandbox") as bedrock_client:
#         models = await bedrock_client.list_foundation_models()
#         print(models)

# import asyncio

# asyncio.run(main())