import asyncio
import json
import yaml
from datetime import datetime, date
from pathlib import Path
from typing import List, Dict, Set, Any
from collections import defaultdict
from CommonService.aws_resources.s3.s3_adapter import S3Adapter
from CommonService.indexing.new_indexing import OpenSearchIndexManager
from CommonService.indexing.new_mapping import mapper_os
from search_opensearch import search_documents


class S3ToOpenSearchLoader:
    """Loads data from S3 to OpenSearch with duplicate checking and error handling."""
    
    def __init__(self, config_path: str = "config.yaml", max_concurrent: int = 10, batch_size: int = 50):
        """
        Initialize loader with configuration file.
        
        Args:
            config_path: Path to configuration file
            max_concurrent: Maximum number of concurrent file processing tasks
            batch_size: Number of documents to batch before duplicate checking
        """
        self.config = self._load_config(config_path)
        self.failed_files = []
        self.max_concurrent = max_concurrent
        self.batch_size = batch_size
        self.existing_urls: Set[str] = set()
        self.processed_count = 0
        self.duplicate_count = 0
        
    def _load_config(self, config_path: str) -> dict:
        """Load configuration from YAML file."""
        with open(config_path, 'r') as f:
            config = yaml.safe_load(f)
        
        # Use current date if target_date is not specified
        if not config['s3'].get('target_date'):
            config['s3']['target_date'] = date.today().strftime("%Y-%m-%d")
            
        return config
    
    async def _load_existing_urls(self) -> Set[str]:
        """Pre-load all existing URLs from OpenSearch to avoid individual queries."""
        print("Loading existing URLs from OpenSearch...")
        try:
            from search_opensearch import client
            from opensearchpy.helpers import scan
            import asyncio
            
            index_name = self.config['opensearch']['index_name']
            url_field = self.config['search']['url_field']
            
            # Use scan to get all URLs (run in executor to avoid blocking)
            loop = asyncio.get_event_loop()
            existing_urls = set()
            
            def scan_urls():
                urls = set()
                query = {
                    "query": {"match_all": {}},
                    "_source": [url_field]
                }
                for doc in scan(client, index=index_name, query=query, size=1000):
                    url = doc.get('_source', {}).get(url_field)
                    if url:
                        urls.add(url)
                return urls
            
            existing_urls = await loop.run_in_executor(None, scan_urls)
            print(f"Loaded {len(existing_urls)} existing URLs")
            return existing_urls
        except Exception as e:
            print(f"⚠️  Could not pre-load URLs: {e}. Will check in batches.")
            return set()
    
    async def _check_documents_exist_batch(self, urls: List[str]) -> Set[str]:
        """Check multiple URLs at once using terms query."""
        if not urls:
            return set()
        
        try:
            from search_opensearch import client
            import asyncio
            
            index_name = self.config['opensearch']['index_name']
            url_field = self.config['search']['url_field']
            
            # Use terms query for batch checking
            query = {
                "query": {
                    "terms": {
                        url_field: urls
                    }
                },
                "_source": [url_field],
                "size": len(urls)
            }
            
            # Run in executor to avoid blocking
            loop = asyncio.get_event_loop()
            
            def search_urls():
                response = client.search(index=index_name, body=query, size=len(urls))
                existing = set()
                for hit in response.get('hits', {}).get('hits', []):
                    url = hit.get('_source', {}).get(url_field)
                    if url:
                        existing.add(url)
                return existing
            
            existing = await loop.run_in_executor(None, search_urls)
            return existing
        except Exception as e:
            print(f"⚠️  Batch check failed: {e}")
            return set()
    
    def _update_tag_if_needed(self, data: dict) -> bool:
        """
        Update tag from 'untagged' to 'concern' if concern field is not empty.
        
        Args:
            data: Document data dictionary
            
        Returns:
            True if tag was updated, False otherwise
        """
        # Get current tag value (case-insensitive check)
        current_tag = data.get("tag", "").strip().lower() if data.get("tag") else ""
        
        # Check if tag is 'untagged' (case-insensitive)
        if current_tag != "untagged":
            return False
        
        # Check if concern or concerns field exists and is not empty
        concern_value = data.get("concern") or data.get("concerns")
        
        # Check if concern is not empty (handle None, empty string, empty list, etc.)
        if concern_value:
            if isinstance(concern_value, str) and concern_value.strip():
                data["tag"] = "concern"
                print(f"   🏷️  Updated tag from 'untagged' to 'concern' (concern field has content)")
                return True
            elif isinstance(concern_value, (list, dict)) and concern_value:
                data["tag"] = "concern"
                print(f"   🏷️  Updated tag from 'untagged' to 'concern' (concern field has content)")
                return True
        
        return False
    
    async def _process_file(self, s3: S3Adapter, key: str) -> Dict[str, Any]:
        """
        Process a single file from S3 and return document data.
        
        Returns:
            Dict with 'key', 'data', 'url', 'error' keys
        """
        try:
            # Read content from S3
            content = await s3.read_object(self.config['s3']['bucket_name'], key)
            
            # Parse JSON
            try:
                data = json.loads(content)
            except json.JSONDecodeError:
                return {'key': key, 'error': 'Invalid JSON format'}
            
            # Extract URL
            url = data.get("url")
            if not url:
                return {'key': key, 'error': 'Missing URL field'}
            
            # Update tag if needed
            self._update_tag_if_needed(data)
            
            return {'key': key, 'data': data, 'url': url}
            
        except Exception as e:
            return {'key': key, 'error': str(e)}
    
    async def _process_files_batch(self, s3: S3Adapter, keys: List[str], semaphore: asyncio.Semaphore) -> List[Dict[str, Any]]:
        """Process multiple files in parallel with concurrency control."""
        async def process_with_semaphore(key: str):
            async with semaphore:
                return await self._process_file(s3, key)
        
        tasks = [process_with_semaphore(key) for key in keys]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        # Handle exceptions
        processed_results = []
        for i, result in enumerate(results):
            if isinstance(result, Exception):
                processed_results.append({'key': keys[i], 'error': str(result)})
            else:
                processed_results.append(result)
        
        return processed_results
    
    async def load_data(self):
        """Main pipeline to load data from S3 to OpenSearch."""
        print("\n" + "=" * 80)
        print("📦  BATCH DATA LOAD: S3 → OpenSearch")
        print("=" * 80)
        print(f"\nConfiguration:")
        print(f"  - S3 Bucket: {self.config['s3']['bucket_name']}")
        print(f"  - Target Date: {self.config['s3']['target_date']}")
        print(f"  - Index: {self.config['opensearch']['index_name']}")
        print(f"  - Region: {self.config['aws']['region']}")
        
        # Initialize adapters
        print("\n===== INITIALIZING ADAPTERS =====")
        s3 = S3Adapter(
            region=self.config['aws']['region'],
            profile_name=self.config['aws']['profile']
        )
        os_manager = OpenSearchIndexManager()
        
        # Generate and create index mapping
        print("\n===== SETTING UP INDEX =====")
        FIELD_CONFIGURATION = {
            "text_fields": ["data", "description", "reason_identified", "title",
                            "misc_topics", "naics_description",
                            "concerns", "emerging_risk_name", "case_name", "assigned_to", "cause", "court", "doc_id"],
            "long_fields":[ "docket_id", "document_id"],
            "date_fields": ["published_timestamp", "last_updated_timestamp", "ingestion_timestamp"],
            "keyword_fields": [
                "url", "region", "naicscode", "source", "tag","docket_number"
            ],
            # "object_fields": {"source_meta": ["rss_entry", "title"]},
            "vector_fields": ["data", "reason_identified", "title"],
            "vector_config": {
                "dimension": 1024,
                "method_name": "hnsw",
                "space_type": "innerproduct"
            },
            "bool_fields": ["is_latest"]
        }
        # print(self.config['field_configuration'])
        mapping = mapper_os(FIELD_CONFIGURATION)
        print("Generated mapping structure")
        
        await os_manager.create_index(
            self.config['opensearch']['index_name'],
            mapping
        )
        # print(f"✓ Index '{self.config['opensearch']['index_name']}' ready")
        
        # List files from S3
        print(f"\n===== LISTING FILES FOR DATE: {self.config['s3']['target_date']} =====")
        objects = await s3.list_objects_for_day(
            self.config['s3']['bucket_name'],
            target_date=self.config['s3']['target_date'],
            base_prefix=self.config['s3']['base_prefix']
        )
        
        if not objects:
            print("⚠️  No files found for given date.")
            await s3.disconnect()
            return
        
        print(f"Found {len(objects)} files\n")
        
        # Pre-load existing URLs for faster duplicate checking
        self.existing_urls = await self._load_existing_urls()
        
        # Process files in parallel batches
        print("===== PROCESSING FILES (PARALLEL) =====")
        print(f"Concurrency: {self.max_concurrent} files at a time\n")
        
        semaphore = asyncio.Semaphore(self.max_concurrent)
        documents_to_insert = []
        
        # Process files in batches
        for batch_start in range(0, len(objects), self.batch_size):
            batch_end = min(batch_start + self.batch_size, len(objects))
            batch_keys = objects[batch_start:batch_end]
            
            print(f"Processing batch {batch_start//self.batch_size + 1}: files {batch_start+1}-{batch_end}/{len(objects)}")
            
            # Process files in parallel
            results = await self._process_files_batch(s3, batch_keys, semaphore)
            
            # Extract URLs and filter out already known duplicates
            urls_to_check = []
            for result in results:
                if 'url' in result and 'error' not in result:
                    url = result['url']
                    # Check against pre-loaded URLs first
                    if url not in self.existing_urls:
                        urls_to_check.append(url)
            
            # Batch check for new duplicates (only URLs not in cache)
            if urls_to_check:
                existing_batch = await self._check_documents_exist_batch(urls_to_check)
                self.existing_urls.update(existing_batch)
            
            # Filter out duplicates and errors
            for result in results:
                if 'error' in result:
                    print(f"   ❌ {result['key']}: {result['error']}")
                    self.failed_files.append(result['key'])
                elif result.get('url') in self.existing_urls:
                    self.duplicate_count += 1
                    if self.duplicate_count % 10 == 0:
                        print(f"   ⏭️  Skipped {self.duplicate_count} duplicates so far...")
                else:
                    # Add to batch for insertion
                    documents_to_insert.append(result['data'])
                    self.existing_urls.add(result['url'])
            
            # Insert documents in batches
            if documents_to_insert:
                await self._batch_insert_documents(os_manager, documents_to_insert)
                self.processed_count += len(documents_to_insert)
                documents_to_insert = []
                print(f"   ✓ Processed {self.processed_count} new documents so far\n")
        
        # Insert any remaining documents
        if documents_to_insert:
            await self._batch_insert_documents(os_manager, documents_to_insert)
            self.processed_count += len(documents_to_insert)
        
        # Cleanup
        await s3.disconnect()
        
        # Report results
        self._save_failed_files()
        self._print_summary(len(objects))
    
    def _save_failed_files(self):
        """Save list of failed files to output file."""
        if self.failed_files:
            output_path = self.config['output']['failed_files_path']
            print(f"\n===== SAVING FAILED FILES ({len(self.failed_files)}) =====")
            with open(output_path, "w") as f:
                for fname in self.failed_files:
                    f.write(fname + "\n")
            print(f"Saved failed file list to {output_path}")
    
    async def _batch_insert_documents(self, os_manager: OpenSearchIndexManager, documents: List[Dict[str, Any]]):
        """Insert multiple documents in parallel."""
        if not documents:
            return
        
        processing_config = self.config['processing']
        
        # Process documents in parallel
        tasks = [
            os_manager.inject_document(
                index_name=self.config['opensearch']['index_name'],
                document=doc,
                chunking_required=processing_config['chunking_required'],
                chunking_method=processing_config['chunking_method'],
                chunk_size=processing_config['chunk_size'],
                chunk_overlap=processing_config['chunk_overlap'],
                generate_embeddings=processing_config['generate_embeddings']
            )
            for doc in documents
        ]
        
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        # Track failures
        for i, result in enumerate(results):
            if isinstance(result, Exception):
                print(f"   ⚠️  Failed to insert document: {result}")
    
    def _print_summary(self, total_files: int):
        """Print execution summary."""
        print("\n" + "=" * 80)
        print("📊 EXECUTION SUMMARY")
        print("=" * 80)
        print(f"Total files found: {total_files}")
        print(f"Successfully processed: {self.processed_count}")
        print(f"Duplicates skipped: {self.duplicate_count}")
        print(f"Failed files: {len(self.failed_files)}")
        
        if self.failed_files:
            print("\n⚠️  Some files failed to process. Check failed_files.txt for details.")
        else:
            print("\n✅ All files processed successfully!")
        print("=" * 80)


async def main():
    """Entry point for the data loading pipeline."""
    start_time = datetime.now()
    
    # Initialize and run loader with optimized settings
    # Adjust max_concurrent based on your system (10-20 is usually good)
    loader = S3ToOpenSearchLoader(
        config_path="config.yaml",
        max_concurrent=15,  # Process 15 files in parallel
        batch_size=50       # Check duplicates in batches of 50
    )
    await loader.load_data()
    
    end_time = datetime.now()
    duration = end_time - start_time
    print(f"\n⏱️  Total Execution Time: {duration}")
    print(f"   Average: {duration.total_seconds() / max(loader.processed_count, 1):.2f} seconds per document")


if __name__ == "__main__":
    asyncio.run(main())





















# import asyncio
# import json
# import yaml
# import logging
# from datetime import datetime
# from pathlib import Path
# from typing import List, Dict, Any

# from CommonService.aws_resources.s3.s3_adapter import S3Adapter
# from CommonService.indexing.new_indexing import OpenSearchIndexManager
# from CommonService.indexing.new_mapping import mapper_os
# from search_opensearch import search_documents


# class S3ToOpenSearchPipeline:
#     """Pipeline to load data from S3 to OpenSearch with duplicate checking."""
    
#     def __init__(self, config_path: str = "config.yaml"):
#         """
#         Initialize pipeline with configuration.
        
#         Args:
#             config_path: Path to YAML configuration file
#         """
#         self.config = self._load_config(config_path)
#         self.failed_files: List[str] = []
#         self._setup_logging()
        
#     def _load_config(self, config_path: str) -> Dict[str, Any]:
#         """Load configuration from YAML file."""
#         with open(config_path, 'r') as f:
#             return yaml.safe_load(f)
    
#     def _setup_logging(self):
#         """Setup logging configuration."""
#         log_config = self.config.get('logging', {})
#         logging.basicConfig(
#             level=getattr(logging, log_config.get('level', 'INFO')),
#             format=log_config.get('format', '%(asctime)s - %(levelname)s - %(message)s')
#         )
#         self.logger = logging.getLogger(__name__)
    
#     def _get_target_date(self) -> str:
#         """Get target date from config or use today's date."""
#         target = self.config['processing']['target_date']
#         if target.lower() == 'today':
#             return datetime.today().strftime("%Y-%m-%d")
#         return target
    
#     async def _check_duplicate(self, url: str, index_name: str) -> bool:
#         """
#         Check if document already exists in OpenSearch.
        
#         Args:
#             url: URL to check
#             index_name: OpenSearch index name
            
#         Returns:
#             True if duplicate exists, False otherwise
#         """
#         if not self.config['processing']['duplicate_check']['enabled']:
#             return False
        
#         search_query = {
#             "query": {
#                 "term": {
#                     self.config['processing']['duplicate_check']['field']: {
#                         "value": url
#                     }
#                 }
#             }
#         }
        
#         try:
#             search_results = search_documents(
#                 index_name,
#                 search_query,
#                 size=self.config['processing']['duplicate_check']['search_size']
#             )
#             return search_results > 0
#         except Exception as e:
#             self.logger.warning(f"Error checking duplicate for {url}: {e}")
#             return False
    
#     async def _process_file(
#         self,
#         s3: S3Adapter,
#         os_manager: OpenSearchIndexManager,
#         bucket_name: str,
#         key: str,
#         index_name: str
#     ) -> bool:
#         """
#         Process a single file from S3.
        
#         Args:
#             s3: S3Adapter instance
#             os_manager: OpenSearchIndexManager instance
#             bucket_name: S3 bucket name
#             key: S3 object key
#             index_name: OpenSearch index name
            
#         Returns:
#             True if successful, False otherwise
#         """
#         self.logger.info(f"Processing file: {key}")
        
#         try:
#             # Read content from S3
#             content = await s3.read_object(bucket_name, key)
            
#             try:
#                 data = json.loads(content)
#             except json.JSONDecodeError:
#                 self.logger.warning(f"Skipping {key} - invalid JSON format")
#                 return False
            
#             # Extract URL and check for duplicates
#             url = data.get("url")
#             if not url:
#                 self.logger.warning(f"Skipping {key} - no URL field found")
#                 return False
            
#             self.logger.info(f"Checking URL: {url}")
            
#             if await self._check_duplicate(url, index_name):
#                 self.logger.info(f"Skipping {key} - article already exists in OpenSearch")
#                 return True  # Not a failure, just a duplicate
            
#             self.logger.info(f"New article detected, processing: {key}")
            
#             # Get chunking and embedding config
#             chunking_config = self.config['processing']['chunking']
#             embedding_config = self.config['processing']['embeddings']
            
#             # Inject document into OpenSearch
#             await os_manager.inject_document(
#                 index_name=index_name,
#                 document=data,
#                 chunking_required=chunking_config['enabled'],
#                 chunking_method=chunking_config['method'],
#                 chunk_size=chunking_config['chunk_size'],
#                 chunk_overlap=chunking_config['chunk_overlap'],
#                 generate_embeddings=embedding_config['enabled']
#             )
            
#             self.logger.info(f"✓ Successfully processed: {key}")
#             return True
            
#         except Exception as e:
#             self.logger.error(f"❌ Failed to process {key}: {e}")
#             return False
    
#     async def run(self):
#         """Execute the main pipeline."""
#         self.logger.info("=" * 80)
#         self.logger.info("📦  BATCH DATA LOAD: S3 → OpenSearch")
#         self.logger.info("=" * 80)
        
#         start_time = datetime.now()
        
#         # Extract configuration
#         s3_config = self.config['s3']
#         os_config = self.config['opensearch']
#         target_date = self._get_target_date()
        
#         self.logger.info("\n===== INITIALIZING ADAPTERS =====")
#         s3 = S3Adapter(
#             region=s3_config['region'],
#             profile_name=s3_config['aws_profile']
#         )
#         os_manager = OpenSearchIndexManager()
        
#         self.logger.info("\n===== GENERATING MAPPING =====")
#         mapping = mapper_os(os_config['field_configuration'])
#         self.logger.debug(f"Mapping: {mapping}")
        
#         self.logger.info("\n===== ENSURING INDEX EXISTS =====")
#         await os_manager.create_index(os_config['index_name'], mapping)
        
#         self.logger.info(f"\n===== LISTING FILES FOR DATE: {target_date} =====")
#         objects = await s3.list_objects_for_day(
#             s3_config['bucket_name'],
#             target_date=target_date,
#             base_prefix=s3_config['base_prefix']
#         )
        
#         if not objects:
#             self.logger.warning("No files found for given date.")
#             await s3.disconnect()
#             return
        
#         self.logger.info(f"Found {len(objects)} files.\n")
        
#         # Process each file
#         for key in objects:
#             success = await self._process_file(
#                 s3,
#                 os_manager,
#                 s3_config['bucket_name'],
#                 key,
#                 os_config['index_name']
#             )
            
#             if not success:
#                 self.failed_files.append(key)
        
#         # Cleanup
#         await s3.disconnect()
        
#         # Save failed files
#         if self.failed_files:
#             failed_path = self.config['processing']['failed_files_path']
#             self.logger.info(f"\n===== WRITING FAILED FILES ({len(self.failed_files)}) =====")
#             with open(failed_path, "w") as f:
#                 for fname in self.failed_files:
#                     f.write(fname + "\n")
#             self.logger.info(f"Saved failed file list to {failed_path}")
#         else:
#             self.logger.info("\nAll files processed successfully ✅")
        
#         end_time = datetime.now()
#         self.logger.info(f"\nTotal Execution Time: {end_time - start_time}")
#         self.logger.info(f"Total Files: {len(objects)}")
#         self.logger.info(f"Failed Files: {len(self.failed_files)}")
#         self.logger.info(f"Success Rate: {((len(objects) - len(self.failed_files)) / len(objects) * 100):.2f}%")


# # ================================
# # ENTRY POINT
# # ================================
# async def main():
#     """Main entry point."""
#     pipeline = S3ToOpenSearchPipeline(config_path="config.yaml")
#     await pipeline.run()


# if __name__ == "__main__":
#     asyncio.run(main())