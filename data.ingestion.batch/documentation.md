# S3 to OpenSearch Data Loader

## Overview

This tool loads JSON documents from AWS S3 into OpenSearch with automatic duplicate detection, chunking, and embedding generation. It uses the CommonService library for S3 and OpenSearch operations.

## Features

- ✅ **Duplicate Detection**: Checks existing documents by URL before insertion
- ✅ **Automatic Chunking**: Splits large documents into manageable chunks
- ✅ **Embedding Generation**: Creates vector embeddings for semantic search
- ✅ **Error Handling**: Tracks failed files and continues processing
- ✅ **Configurable**: All settings managed via YAML configuration
- ✅ **Date-based Processing**: Processes files for specific dates

## Project Structure

```
.
├── config.yaml                    # Configuration file
├── s3_to_opensearch_loader.py    # Main application
├── search_opensearch.py          # OpenSearch search utilities
├── failed_files.txt              # Generated - list of failed files
└── README.md                     # This file
```

## Requirements

### Dependencies

```bash
pip install pyyaml
```

### CommonService Library

The application depends on the following CommonService modules:

- `CommonService.aws_resources.s3.s3_adapter`
- `CommonService.indexing.new_indexing`
- `CommonService.indexing.new_mapping`

## Configuration

Edit `config.yaml` to customize your setup:

```yaml
# AWS Configuration
aws:
  profile: "Comm-Prop-Sandbox"
  region: "us-east-1"

# S3 Configuration
s3:
  bucket_name: "ei-proquest-bucket"
  base_prefix: "api"
  target_date: "2025-11-11"  # or "today"

# OpenSearch Configuration
opensearch:
  index_name: "ei_articles_index"
```

### Key Configuration Options

| Parameter | Description | Default |
|-----------|-------------|---------|
| `target_date` | Date to process (YYYY-MM-DD) or null for current date | null (current date) |
| `chunking_required` | Enable document chunking | true |
| `chunking_method` | Method for chunking | "recursive" |
| `chunk_size` | Size of each chunk | 1500 |
| `chunk_overlap` | Overlap between chunks | 100 |
| `generate_embeddings` | Generate vector embeddings | true |

## Usage

### Basic Usage

```bash
python s3_to_opensearch_loader.py
```

### Process Current Date

By default, the config uses `target_date: null` to automatically process files from the current date:

```yaml
s3:
  target_date: null  # Automatically uses current date
```

This is equivalent to:
```python
target_date = datetime.date.today().strftime("%Y-%m-%d")
```

### Process Specific Date

```yaml
s3:
  target_date: "2025-11-11"
```

## How It Works

### Workflow

1. **Initialize**: Connects to S3 and OpenSearch using configured credentials
2. **Setup Index**: Creates OpenSearch index with proper field mappings
3. **List Files**: Retrieves all JSON files from S3 for the target date
4. **Duplicate Check**: For each file, checks if URL already exists in OpenSearch
5. **Process**: If new, chunks document and generates embeddings
6. **Inject**: Inserts processed document into OpenSearch
7. **Report**: Saves failed files and displays summary

### Field Mapping

The tool automatically creates an OpenSearch index with the following field types:

- **Text Fields**: Full-text searchable fields (description, title, etc.)
- **Keyword Fields**: Exact-match fields (url, region, source, etc.)
- **Long Fields**: Numeric fields (doc_id)
- **Vector Fields**: Embedding fields for semantic search
- **Boolean Fields**: True/false fields (is_latest)
- **Object Fields**: Nested structured data (source_meta)

## Expected S3 File Structure

### S3 Path Format

```
s3://bucket-name/base-prefix/YYYY-MM-DD/file.json
```

Example:
```
s3://ei-proquest-bucket/api/2025-11-11/article_001.json
```

### JSON Document Format

```json
{
  "url": "https://example.com/article",
  "title": "Article Title",
  "data": "Article content goes here...",
  "description": "Brief description",
  "published_time": "2025-11-11T10:00:00Z",
  "source": "ProQuest",
  "region": "US",
  "naicscode": "123456",
  "tag": "technology",
  "is_latest": true,
  "doc_id": 12345,
  "source_meta": {
    "rss_entry": "feed-001",
    "title": "Source Title"
  }
}
```

## Output

### Console Output

```
================================================================================
📦  BATCH DATA LOAD: S3 → OpenSearch
================================================================================

Configuration:
  - S3 Bucket: ei-proquest-bucket
  - Target Date: 2025-11-11
  - Index: ei_articles_index
  - Region: us-east-1

===== INITIALIZING ADAPTERS =====
✓ S3 Adapter initialized
✓ OpenSearch Manager initialized

===== SETTING UP INDEX =====
Generated mapping structure
✓ Index 'ei_articles_index' ready

===== LISTING FILES FOR DATE: 2025-11-11 =====
Found 150 files

===== PROCESSING FILES =====

[1/150] Processing file: api/2025-11-11/article_001.json
   URL: https://example.com/article1
   ✨ New article - processing...
   ✓ Successfully processed: api/2025-11-11/article_001.json

[2/150] Processing file: api/2025-11-11/article_002.json
   URL: https://example.com/article2
   ⏭️  Skipping - document already exists in OpenSearch

...

================================================================================
📊 EXECUTION SUMMARY
================================================================================
Total files found: 150
Failed files: 2
Successfully processed: 148

✅ All files processed successfully!
================================================================================

⏱️  Total Execution Time: 0:05:23.456789
```

### Failed Files Output

If any files fail, they're saved to `failed_files.txt`:

```
api/2025-11-11/corrupt_file.json
api/2025-11-11/missing_url.json
```

## Error Handling

The loader handles various error scenarios:

- **Invalid JSON**: Skips files with malformed JSON
- **Missing URL**: Skips documents without URL field
- **Connection Errors**: Reports and continues processing
- **Duplicate Documents**: Silently skips existing documents

## CommonService Functions Used

### S3Adapter

```python
# Initialize S3 adapter
s3 = S3Adapter(region="us-east-1", profile_name="profile-name")

# List objects for a specific day
objects = await s3.list_objects_for_day(
    bucket_name="bucket",
    target_date="2025-11-11",
    base_prefix="api"
)

# Read object content
content = await s3.read_object(bucket_name, key)

# Disconnect
await s3.disconnect()
```

### OpenSearchIndexManager

```python
# Initialize OpenSearch manager
os_manager = OpenSearchIndexManager()

# Create index with mapping
await os_manager.create_index(index_name, mapping)

# Inject document with chunking and embeddings
await os_manager.inject_document(
    index_name="index",
    document=data,
    chunking_required=True,
    chunking_method="recursive",
    chunk_size=1500,
    chunk_overlap=100,
    generate_embeddings=True
)
```

### mapper_os

```python
from CommonService.indexing.new_mapping import mapper_os

# Generate OpenSearch mapping from field configuration
mapping = mapper_os(field_configuration)
```

## Troubleshooting

### Issue: No files found

**Solution**: Check the following:
- Verify S3 bucket name and prefix
- Confirm target date has files in S3
- Check AWS credentials and permissions

### Issue: Connection timeout

**Solution**: 
- Verify AWS profile configuration
- Check network connectivity
- Ensure correct region setting

### Issue: Index creation fails

**Solution**:
- Verify OpenSearch endpoint connectivity
- Check OpenSearch credentials
- Ensure sufficient permissions

### Issue: High failure rate

**Solution**:
- Check `failed_files.txt` for patterns
- Validate JSON file format in S3
- Review error messages in console output

## Performance Considerations

- **Batch Size**: Processes files sequentially to manage memory
- **Chunking**: Large documents are split for better indexing
- **Duplicate Check**: Queries OpenSearch before each insert
- **Rate Limiting**: Respects OpenSearch rate limits

## Best Practices

1. **Test with Small Batches**: Use a single day initially
2. **Monitor Failed Files**: Review `failed_files.txt` regularly
3. **Backup Data**: Ensure S3 data is backed up before processing
4. **Index Management**: Monitor OpenSearch cluster health
5. **Credential Security**: Use AWS profiles, never hardcode credentials

## License

Internal use only.

## Support

For issues or questions, contact the development team.