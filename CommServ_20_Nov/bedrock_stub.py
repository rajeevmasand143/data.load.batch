import asyncio
# from CommonService.async_bedrock.config import ModelSettings
# from CommonService.async_bedrock.base import InvokeAdapter
from CommonService.aws_resources.bedrock.config import ModelSettings
from CommonService.aws_resources.bedrock.base import InvokeAdapter
import json
import logging

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def time_taken(func):
    async def wrapper(*args, **kwargs):
        start_time = asyncio.get_event_loop().time()
        result = await func(*args, **kwargs)
        end_time = asyncio.get_event_loop().time()
        logger.info(f"Time taken for {func.__name__}: {end_time - start_time:.2f} seconds")
        return result
    return wrapper

@time_taken
async def main():
    # 1️⃣ Define Bedrock model settings
    settings = ModelSettings(
        model_id="amazon.titan-embed-text-v2",
        dimensions=1024,
        normalize=False,
        region_name="us-east-1",
        profile_name="Comm-Prop-Sandbox",
        endpoint="https://bedrock-runtime.us-east-1.amazonaws.com",
        connect_timeout=60,
        read_timeout=120,
        max_retries=3,
        retry_delay=1.0,
        verify=True
    )

    # 2️⃣ Create Bedrock client
    print("🚀 Initializing Bedrock client...")
    # bedrock_client = InvokeAdapter(
    #     model_id=settings.model_id,
    #     dimensions=settings.dimensions,  
    #     normalize=settings.normalize,
    #     region_name=settings.region_name,
    #     profile_name=settings.profile_name,
    #     endpoint=settings.endpoint,
    #     connect_timeout=settings.connect_timeout,
    #     read_timeout=settings.read_timeout,
    #     max_retries=settings.max_retries,
    #     retry_delay=settings.retry_delay,
    #     verify=settings.verify
    # )
    # bedrock_client = InvokeAdapter(**settings.dict())
    bedrock_client = InvokeAdapter(region_name="us-east-1",model_id="amazon.titan-embed-text-v2:0", dimensions=1024, profile_name="Comm-Prop-Sandbox",endpoint="https://bedrock-runtime.us-east-1.amazonaws.com")
    print("✅ Bedrock client initialized successfully!")

    # 3️⃣ Test sample texts for embedding generation
    test_texts = [
        "Artificial intelligence is revolutionizing the way we work and live.",
        "Machine learning algorithms can process vast amounts of data efficiently.",
        "Natural language processing helps computers understand human language.",
        "Deep learning models are inspired by the structure of the human brain.",
        "Computer vision enables machines to interpret and analyze visual information."
    ]

    # test_texts = [
    #     "A US startup plans to deliver 'sunlight on demand' after dark. Can it work? Would we want it to? Topics Week's top Latest news Unread news Subscribe Science X Account Sign In Sign in with Forget Password? Not a member? Sign up Learn more Automotive Business Computer Sciences Consumer & Gadgets Electronics & Semiconductors Energy & Green Tech Engineering Hardware Hi Tech & Innovation Internet Machine learning & AI Other Robotics Security Software Telecom Discover more light Light Sciences lights Science Electronics electronics share this! 29 Tweet Share Email Home Energy & Green Tech October 11, 2025 The GIST A US startup plans to deliver 'sunlight on demand' after dark.Can it work? Would we want it to? by Michael J. I. Brown, Matthew Kenworthy, The Conversation edited by Gaby Clark , reviewed by Andrew Zinin Editors\\' notes This article has been reviewed according to Science X\\'s editorial process and policies . Editors have highlighted the following attributes while ensuring the content\\'s credibility: fact-checked trusted source written by researcher(s) proofread Credit: Unsplash/CC0 Public Domain A proposed constellation of satellites has astronomers very worried. Unlike satellites that reflect sunlight and produce light pollution as an unfortunate byproduct, the ones by US startup Reflect Orbital would produce light pollution by design. The company promises to produce \"sunlight on demand\" with mirrors that beam sunlight down to Earth so solar farms can operate after sunset . It plans to start with an 18-meter test satellite named Earendil-1 which the company has applied to launch in 2026 . It would eventually be followed by about 4,000 satellites in orbit by 2030, according to the latest reports . So how bad would the light pollution be? And perhaps more importantly, can Reflect Orbital\\'s satellites even work as advertised? Bouncing sunlight In the same way you can bounce sunlight off a watch face to produce a spot of light, Reflect Orbital\\'s satellites would use mirrors to beam light onto a patch of Earth. But the scale involved is vastly different. Reflect Orbital\\'s satellites would orbit about 625km above the ground, and would eventually have mirrors 54 meters across . When you bounce light off your watch onto a nearby wall, the spot of light can be very bright. But if you bounce it onto a distant wall, the spot becomes larger—and dimmer. This is because the sun is not a point of light, but spans half a degree in angle in the sky. This means that at large distances, a beam of sunlight reflected off a flat mirror spreads out with an angle of half a degree. What does that mean in practice? Let\\'s take a satellite reflecting sunlight over a distance of roughly 800km—because a 625km-high satellite won\\'t always be directly overhead, but beaming the sunlight at an angle. The illuminated patch of ground would be at least 7km across. Even a curved mirror or a lens can\\'t focus the sunlight into a tighter spot due to the distance and the half-degree angle of the sun in the sky."
    # ]

    print("\n📝 Generating embeddings for sample texts...")
    
    # 4️⃣ Generate embeddings for each text
    embeddings_results = []
    
    for i, text in enumerate(test_texts, 1):
        try:
            print(f"\n🔄 Processing text {i}: {text[:50]}...")

            # payload = {"inputText": text, "dimensions": settings.dimensions, "normalize": settings.normalize}
            # payload = {"inputText": text, "normalize": True}
            payload = {"inputText": text, "normalize": False}
            model_id = settings.model_id
            # Generate embedding
            response = await bedrock_client.generate_embedding(
                model_id=model_id,
                payload=payload
            )
            
            # Parse the response (Bedrock returns JSON in the body)
            if 'body_content' in response:
                # Use pre-read body content (already read inside the context manager)
                body_content = response['body_content']
                result = json.loads(body_content.decode('utf-8'))
                
                embedding_vector = result.get('embedding', [])
                
                embeddings_results.append({
                    'text': text,
                    'embedding': embedding_vector,
                    'dimensions': len(embedding_vector)
                })
                
                print(f"✅ Generated embedding with {len(embedding_vector)} dimensions")
                print(f"   First 5 values: {embedding_vector[:5]}")
                
            else:
                print(f"❌ Unexpected response format: {response}")
                
        except Exception as e:
            print(f"❌ Error generating embedding for text {i}: {str(e)}")
            logger.error(f"Embedding generation failed: {e}")

    # 5️⃣ Summary
    print("\n📊 Summary:")
    print(f"   Total texts processed: {len(test_texts)}")
    print(f"   Successful embeddings: {len(embeddings_results)}")
    print(f"   Model used: {settings.model_id}")
    print(f"   Embedding dimensions: {settings.dimensions}")
    print(f"   Normalization: {settings.normalize}")

    # 6️⃣ Optional: Show similarity comparison
    if len(embeddings_results) >= 2:
        print("\n🔍 Computing similarity between first two texts...")
        try:
            import numpy as np
            
            emb1 = np.array(embeddings_results[0]['embedding'])
            emb2 = np.array(embeddings_results[1]['embedding'])
            
            # Cosine similarity
            similarity = np.dot(emb1, emb2) / (np.linalg.norm(emb1) * np.linalg.norm(emb2))
            
            print(f"   Text 1: {embeddings_results[0]['text'][:50]}...")
            print(f"   Text 2: {embeddings_results[1]['text'][:50]}...")
            print(f"   Cosine similarity: {similarity:.4f}")
            
        except ImportError:
            print("   (Install numpy to see similarity calculations)")
        except Exception as e:
            print(f"   Error calculating similarity: {e}")

    print("\n✅ Bedrock embedding generation completed!")

async def test_streaming():
    """
    Optional: Test streaming functionality (if supported by the model)
    """
    print("\n🌊 Testing streaming functionality...")
    
    settings = ModelSettings(
        model_id="amazon.titan-embed-text-v2:0",
        region_name="us-east-1",
        profile_name="sandbox"
    )
    
    bedrock_client = InvokeAdapter(**settings.model_dump())
    
    try:
        # This might not work for embedding models, but let's test
        async for chunk in await bedrock_client.generate_embedding(
            input_text="Test streaming with this text.",
            stream=True
        ):
            print(f"Received chunk: {chunk}")
            
    except Exception as e:
        print(f"Streaming not supported or failed: {e}")

if __name__ == "__main__":
    # Run the main async function
    try:
        asyncio.run(main())
        # asyncio.run(test_streaming())
        
        # Uncomment to test streaming
        # print("\n" + "="*50)
        # asyncio.run(test_streaming())
        
    except KeyboardInterrupt:
        print("\n👋 Process interrupted by user")
    except Exception as e:
        print(f"\n❌ Fatal error: {e}")
        logger.error(f"Application failed: {e}")
