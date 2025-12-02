from CommonService.async_commonsession.commonsession import CommonSession
import asyncio

TARGET_MODELS = ["amazon.titan-embed-text-v1", "amazon.titan-embed-text-v2:0"]

async def main():
    # Check S3
    async with CommonSession(client_name="s3", region="us-east-1", profile_name="Comm-Prop-Sandbox") as s3_client:
        response = await s3_client.list_buckets()
        print("S3 Buckets:", [b["Name"] for b in response["Buckets"]])
    print("-" * 60)

    # Check Bedrock Models
    async with CommonSession(client_name="bedrock", region="us-east-1", profile_name="Comm-Prop-Sandbox") as bedrock_client:
        response = await bedrock_client.list_foundation_models()
        models = [m["modelId"] for m in response["modelSummaries"]]

        print("Available Bedrock Models:")
        for model in models:
            print(f" - {model}")

        print("\nChecking for Titan models:")
        for target in TARGET_MODELS:
            if target in models:
                print(f"✅ {target} exists")
            else:
                print(f"❌ {target} not found")


    async with CommonSession(
            client_name="opensearchserverless",
            region="us-east-1",
            profile_name="Comm-Prop-Sandbox"
        ) as client:
            response = await client.list_collections()
            print(response)


asyncio.run(main())





















# from CommonService.async_commonsession.commonsession import CommonSession 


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