from CommonService.async_opensearch.config import OpenSearchSettings
from CommonService.async_opensearch.client import build_client
from CommonService.async_opensearch import indexing


def main():
    # 1️⃣ Define settings (edit as per your setup)
    settings = OpenSearchSettings(
        # os_endpoint="mab9oebjshix9m9njfg8.us-east-1.aoss.amazonaws.com",   # or your domain endpoint
        os_endpoint ="tv9xe9sa7lpqtaqr5o9k.us-east-1.aoss.amazonaws.com",
        os_port=443,
        service='aoss',
        region='us-east-1',
        profile_name='Comm-Prop-Sandbox'
    )

    # 2️⃣ Connect to OpenSearch
    client = build_client(settings)
    # print("✅ Connected to OpenSearch:", client.info()["version"]["number"])
    print("✅ Connected to OpenSearch Serverless instance successfully!")

    index_name = "test-news-articles"

    # 3️⃣ Create index
    print("📦 Creating index ...")
    create_resp = indexing.create_index(client, index_name)
    print("Index creation response:", create_resp)

    # 4️⃣ Insert sample documents
    docs = [
        {
            "id": "1",
            "title": "AI Revolution 2025",
            "content": "Artificial intelligence continues to advance rapidly, reshaping industries.",
            "source": "Tech Times",
            "published_at": "2025-10-10"
        },
        {
            "id": "2",
            "title": "Economic Outlook",
            "content": "Global economy shows steady recovery after policy shifts and innovation.",
            "source": "Finance Daily",
            "published_at": "2025-10-09"
        },
    ]

    print("📝 Inserting documents ...")
    insert_resp = indexing.insert_documents(client, index_name, docs)
    print("Inserted:", insert_resp)

    # 5️⃣ Search using hybrid (semantic + keyword)
    print("🔍 Searching for 'AI economy' ...")
    results = indexing.search_documents(client, index_name, query="AI economy")
    for r in results:
        print(f"{r['title']} — score: {r.get('score'):.3f}")

    print("✅ Done!")


if __name__ == "__main__":
    main()
