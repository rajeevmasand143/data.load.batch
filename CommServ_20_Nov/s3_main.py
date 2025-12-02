from CommonService.aws_resources.s3.s3_adapter import S3Adapter
import asyncio


async def list_objects_example():
    """List objects from S3 bucket"""
    print("Listing all objects...")
    
    s3 = S3Adapter(region="us-east-1", profile_name="Comm-Prop-Sandbox")
    
    # List objects (bucket name without s3:// prefix)
    objects = await s3.list_objects(
        bucket='ei-proquest-bucket',
        prefix='',  # Empty for all objects, or specify a folder like 'folder/'
        max_keys=5
    )
    
    print(f"\nFound {len(objects)} objects:")
    for obj in objects:
        print(f"  - {obj['Key']} (Size: {obj['Size']} bytes, Modified: {obj['LastModified']})")
    
    await s3.disconnect()
    return objects


async def read_object_example():
    """Read a text file from S3"""
    print("\nReading object...")
    
    s3 = S3Adapter(region="us-east-1", profile_name="Comm-Prop-Sandbox")
    
    # Read a text file
    content = await s3.read_object(
        bucket='ei-proquest-bucket',
        key='path/to/your/file.txt'  # Replace with actual file path
    )
    
    print(f"Content preview: {content[:200]}...")
    
    await s3.disconnect()
    return content


async def read_json_example():
    """Read a JSON file from S3"""
    import json
    
    print("\nReading JSON object...")
    
    s3 = S3Adapter(region="us-east-1", profile_name="Comm-Prop-Sandbox")
    
    # Read JSON file
    content = await s3.read_object(
        bucket='ei-proquest-bucket',
        key='2025-10-29/rss_feed_2025-10-29_13-43-00.json'  # Replace with actual file path
    )
    
    data = json.loads(content)
    print(f"JSON data: {data}")
    
    await s3.disconnect()
    return data


async def read_latest_object_example():
    """List and read the most recent file"""
    print("\nFinding and reading latest object...")
    
    s3 = S3Adapter(region="us-east-1", profile_name="Comm-Prop-Sandbox")
    
    # Get the latest file
    objects = await s3.list_objects(
        bucket='ei-proquest-bucket',
        prefix='',  # Specify folder if needed
        max_keys=1,
        sort_by_modified=True,
        reverse=True  # True = newest first
    )
    
    if objects:
        latest = objects[0]
        print(f"Latest file: {latest['Key']}")
        
        # Read it
        content = await s3.read_object(
            bucket='ei-proquest-bucket',
            key=latest['Key']
        )
        print(f"Content preview: {content[:200]}...")
    
    await s3.disconnect()


async def list_objects_for_day_example():
    s3 = S3Adapter(region="us-east-1", profile_name="Comm-Prop-Sandbox")
    
    # List objects for a specific date
    objects = await s3.list_objects_for_day(
        bucket="ei-proquest-bucket",
        base_prefix="",
        target_date="2025-10-29"
    )
    
    print(f"Found {len(objects)} objects:")
    for key in objects:
        print(f"  - {key}")
    
    await s3.disconnect()


if __name__ == "__main__":
    # Run the example you need:
    asyncio.run(list_objects_example())
    asyncio.run(list_objects_for_day_example())
    asyncio.run(read_json_example())
    
    # Or run multiple examples:
    # asyncio.run(read_object_example())
    # asyncio.run(read_json_example())
    # asyncio.run(read_latest_object_example())



