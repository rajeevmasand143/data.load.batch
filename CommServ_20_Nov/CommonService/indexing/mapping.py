import json


def field_mapper(field_list, field_type, config=None):
    """
    Generate field mappings based on field type.
    """
    base_structure = {}
    config = config or {}

    if field_type == "bool":
        base_structure["type"] = "boolean"
    elif field_type == "text":
        base_structure["type"] = "text"
    elif field_type == "keyword":
        base_structure["type"] = "keyword"
    elif field_type == "date":
        base_structure["type"] = "date"
        base_structure["format"] = config.get("format", "strict_date_optional_time||epoch_millis")
    elif field_type == "int":
        base_structure["type"] = "integer"
    elif field_type == "long":
        base_structure["type"] = "long"
    elif field_type == "vector":
        base_structure["type"] = "knn_vector"
        base_structure["dimension"] = config.get("dimension", 1536)
        base_structure["method"] = {
            "name": config.get("method_name", "hnsw"),
            "space_type": config.get("space_type", "innerproduct"),
        }
    elif field_type == "text_key":
        base_structure["type"] = "text"
        base_structure["fields"] = {"keyword": {"type": "keyword"}}
    elif field_type == "object":
        nested_properties = {}
        for sub_field, sub_config in field_list.items():
            if isinstance(sub_config, list):
                for f in sub_config:
                    nested_properties[f] = {"type": "text"}
            elif isinstance(sub_config, dict):
                sub_type = sub_config.get("type", "text")
                sub_conf = sub_config.get("config", {})
                nested_properties.update(field_mapper([sub_field], sub_type, sub_conf))
        base_structure["type"] = "object"
        base_structure["properties"] = nested_properties

    # Return mappings for list of fields
    if isinstance(field_list, list):
        return {field: base_structure.copy() for field in field_list}
    elif isinstance(field_list, dict) and field_type == "object":
        # For object fields, field_list is a dict with field_name as key
        # We need to return {field_name: base_structure} for each field
        result = {}
        for field_name in field_list.keys():
            result[field_name] = base_structure.copy()
        return result
    else:
        # This shouldn't happen in normal usage, but return empty dict as fallback
        return {}


def mapper_os(field_config, index_settings=None):
    """
    Generate OpenSearch mapping from field configuration.
    Also validates that all vector fields exist in text_fields.
    """
    # Default index settings
    default_settings = {
        "analysis": {
            "filter": {
                "auto_complete_filt": {"type": "edge_ngram", "min_gram": 1, "max_gram": 3}
            },
            "analyzer": {"autocomplete": {"type": "custom", "tokenizer": "standard", "filter": ["lowercase", "auto_complete_filt"]}},
        },
        "index": {"number_of_replicas": 1, "number_of_shards": 2, "knn": True},
    }

    if index_settings:
        default_settings.update(index_settings)

    base_map = {"settings": default_settings, "mappings": {"properties": {}}}
    properties = {}

    vector_config = field_config.get("vector_config", {})

    # Validate vector fields exist in text_fields
    text_fields_set = set(field_config.get("text_fields", []))
    for vec_field in field_config.get("vector_fields", []):
        if vec_field not in text_fields_set:
            raise ValueError(f"Vector field '{vec_field}' does not exist in text_fields")
    

    # Append _vector suffix for mapping
    vector_fields_with_suffix = [
        f if f.endswith("_vector") else f"{f}_vector"
        for f in field_config.get("vector_fields", [])
    ]

    # Map of field types
    field_type_mapping = {
        "text_fields": ("text", None),
        "bool_fields": ("bool", None),
        "keyword_fields": ("keyword", None),
        "date_fields": ("date", None),
        "int_fields": ("int", None),
        "long_fields": ("long", None),
        "vector_fields": ("vector", vector_config),
        "text_key_fields": ("text_key", None),
        "object_fields": ("object", None),
    }

    for config_key, (field_type, config) in field_type_mapping.items():
        if config_key in field_config and field_config[config_key]:
            if config_key == "vector_fields":
                # Use the _vector suffixed names
                properties.update(field_mapper(vector_fields_with_suffix, field_type, config))
            else:
                properties.update(field_mapper(field_config[config_key], field_type, config))

    base_map["mappings"]["properties"] = properties
    return base_map



FIELD_CONFIGURATION = {
            "text_fields": ["data", "description", "reason_identified", "title", "published_time",
                            "miscTopics", "naics_description", "last_updated_time", "ingestion_time",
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
      
print(mapper_os(FIELD_CONFIGURATION))


# def field_mapper(field_list, field_type, config=None):
#     """
#     Generate field mappings based on field type.

#     Args:
#         field_list: List of field names OR dict for object type
#         field_type: Type of field (text, bool, keyword, date, int, vector, text_key, object)
#         config: Optional configuration dict for custom field settings (including nested fields)

#     Returns:
#         Dictionary of field mappings
#     """
#     base_structure = {}
#     config = config or {}

#     if field_type == "bool":
#         base_structure["type"] = "boolean"
#     elif field_type == "text":
#         base_structure["type"] = "text"
#     elif field_type == "keyword":
#         base_structure["type"] = "keyword"
#     elif field_type == "date":
#         base_structure["type"] = "date"
#         base_structure["format"] = config.get("format", "strict_date_optional_time||epoch_millis")
#     elif field_type == "int":
#         base_structure["type"] = "integer"
#     elif field_type == "vector":
#         base_structure["type"] = "knn_vector"
#         base_structure["dims"] = config.get("dimension", 1536)
#         base_structure["method"] = {
#             "name": config.get("method_name", "hnsw"),
#             "space_type": config.get("space_type", "innerproduct"),
#             # "engine": config.get("engine", "faiss")  # Optional, depending on OpenSearch setup
#         }
#     elif field_type == "text_key":
#         base_structure["type"] = "text"
#         base_structure["fields"] = {"keyword": {"type": "keyword"}}
#     elif field_type == "object":
#         # Nested object: field_list is a dict with its own fields
#         nested_properties = {}
#         for sub_field, sub_config in field_list.items():
#             sub_type = sub_config.get("type")
#             sub_conf = sub_config.get("config", {})
#             nested_properties.update(field_mapper({sub_field}, sub_type, sub_conf))
#         base_structure["type"] = "object"
#         base_structure["properties"] = nested_properties

#     # If field_list is a list of field names
#     if isinstance(field_list, list):
#         return {field: base_structure.copy() for field in field_list}
#     else:
#         return base_structure.copy()


# def field_mapper(field_list, field_type, config=None):
#     """
#     Generate field mappings based on field type.
#     """
#     base_structure = {}
#     config = config or {}

#     if field_type == "bool":
#         base_structure["type"] = "boolean"
#     elif field_type == "text":
#         base_structure["type"] = "text"
#     elif field_type == "keyword":
#         base_structure["type"] = "keyword"
#     elif field_type == "date":
#         base_structure["type"] = "date"
#         base_structure["format"] = config.get("format", "strict_date_optional_time||epoch_millis")
#     elif field_type == "int":
#         base_structure["type"] = "integer"
#     elif field_type == "vector":
#         base_structure["type"] = "knn_vector"
#         base_structure["dims"] = config.get("dimension", 1536)
#         base_structure["method"] = {
#             "name": config.get("method_name", "hnsw"),
#             "space_type": config.get("space_type", "innerproduct"),
#         }
#     elif field_type == "text_key":
#         base_structure["type"] = "text"
#         base_structure["fields"] = {"keyword": {"type": "keyword"}}
#     elif field_type == "object":
#         # Handle nested object
#         nested_properties = {}
#         for sub_field, sub_config in field_list.items():
#             if isinstance(sub_config, list):
#                 # Example: "source_meta": ["rss_entry", "title"]
#                 for f in sub_config:
#                     nested_properties[f] = {"type": "text"}
#             elif isinstance(sub_config, dict):
#                 # Example: "source_meta": {"rss_entry": {"type": "text"}}
#                 sub_type = sub_config.get("type", "text")
#                 sub_conf = sub_config.get("config", {})
#                 nested_properties.update(field_mapper([sub_field], sub_type, sub_conf))
#         base_structure["type"] = "object"
#         base_structure["properties"] = nested_properties

#     # Return mappings for list of fields
#     if isinstance(field_list, list):
#         return {field: base_structure.copy() for field in field_list}
#     else:
#         return base_structure.copy()


# def mapper_os(field_config, index_settings=None):
#     """
#     Generate OpenSearch mapping from field configuration.

#     Args:
#         field_config: Dictionary containing field definitions
#         index_settings: Optional custom index settings

#     Returns:
#         Complete OpenSearch mapping dictionary
#     """
#     # Default index settings
#     default_settings = {
#         "analysis": {
#             "filter": {
#                 "auto_complete_filt": {"type": "edge_ngram", "min_gram": 1, "max_gram": 3}
#             },
#             "analyzer": {"autocomplete": {"type": "custom", "tokenizer": "standard", "filter": ["lowercase", "auto_complete_filt"]}},
#         },
#         "index": {"number_of_replicas": 1, "number_of_shards": 2, "knn": True},
#     }

#     if index_settings:
#         default_settings.update(index_settings)

#     base_map = {"settings": default_settings, "mappings": {"properties": {}}}
#     properties = {}

#     # Map of field types to their processor function calls
#     field_type_mapping = {
#         "text_fields": ("text", None),
#         "bool_fields": ("bool", None),
#         "keyword_fields": ("keyword", None),
#         "date_fields": ("date", None),
#         "int_fields": ("int", None),
#         "vector_fields": ("vector", field_config.get("vector_config", {})),
#         "text_key_fields": ("text_key", None),
#         "object_fields": ("object", None),  # for nested objects
#     }

#     for config_key, (field_type, config) in field_type_mapping.items():
#         if config_key in field_config and field_config[config_key]:
#             properties.update(field_mapper(field_config[config_key], field_type, config))

#     base_map["mappings"]["properties"] = properties
#     return base_map



# def field_mapper(field_list, field_type, config=None):
#     """
#     Generate field mappings based on field type.
#     """
#     base_structure = {}
#     config = config or {}

#     if field_type == "bool":
#         base_structure["type"] = "boolean"
#     elif field_type == "text":
#         base_structure["type"] = "text"
#     elif field_type == "keyword":
#         base_structure["type"] = "keyword"
#     elif field_type == "date":
#         base_structure["type"] = "date"
#         base_structure["format"] = config.get("format", "strict_date_optional_time||epoch_millis")
#     elif field_type == "int":
#         base_structure["type"] = "integer"
#     elif field_type == "vector":
#         base_structure["type"] = "knn_vector"
#         base_structure["dimension"] = config.get("dimension", 1536)
#         base_structure["method"] = {
#             "name": config.get("method_name", "hnsw"),
#             "space_type": config.get("space_type", "innerproduct"),
#         }
#     elif field_type == "text_key":
#         base_structure["type"] = "text"
#         base_structure["fields"] = {"keyword": {"type": "keyword"}}
#     elif field_type == "object":
#         nested_properties = {}
#         for sub_field, sub_config in field_list.items():
#             if isinstance(sub_config, list):
#                 for f in sub_config:
#                     nested_properties[f] = {"type": "text"}
#             elif isinstance(sub_config, dict):
#                 sub_type = sub_config.get("type", "text")
#                 sub_conf = sub_config.get("config", {})
#                 nested_properties.update(field_mapper([sub_field], sub_type, sub_conf))
#         base_structure["type"] = "object"
#         base_structure["properties"] = nested_properties

#     # Return mappings for list of fields
#     if isinstance(field_list, list):
#         return {field: base_structure.copy() for field in field_list}
#     else:
#         return base_structure.copy()


# def mapper_os(field_config, index_settings=None):
#     """
#     Generate OpenSearch mapping from field configuration.
#     Also validates that all vector fields exist in text_fields.
#     """
#     # Default index settings
#     default_settings = {
#         "analysis": {
#             "filter": {
#                 "auto_complete_filt": {"type": "edge_ngram", "min_gram": 1, "max_gram": 3}
#             },
#             "analyzer": {"autocomplete": {"type": "custom", "tokenizer": "standard", "filter": ["lowercase", "auto_complete_filt"]}},
#         },
#         "index": {"number_of_replicas": 1, "number_of_shards": 2, "knn": True},
#     }

#     if index_settings:
#         default_settings.update(index_settings)

#     base_map = {"settings": default_settings, "mappings": {"properties": {}}}
#     properties = {}

#     vector_config = field_config.get("vector_config", {})

#     # Validate vector fields exist in text_fields
#     text_fields_set = set(field_config.get("text_fields", []))
#     for vec_field in field_config.get("vector_fields", []):
#         if vec_field not in text_fields_set:
#             raise ValueError(f"Vector field '{vec_field}' does not exist in text_fields")

#     # Append _vector suffix for mapping
#     vector_fields_with_suffix = [
#         f if f.endswith("_vector") else f"{f}_vector"
#         for f in field_config.get("vector_fields", [])
#     ]

#     # Map of field types
#     field_type_mapping = {
#         "text_fields": ("text", None),
#         "bool_fields": ("bool", None),
#         "keyword_fields": ("keyword", None),
#         "date_fields": ("date", None),
#         "int_fields": ("int", None),
#         "vector_fields": ("vector", vector_config),
#         "text_key_fields": ("text_key", None),
#         "object_fields": ("object", None),
#     }

#     for config_key, (field_type, config) in field_type_mapping.items():
#         if config_key in field_config and field_config[config_key]:
#             if config_key == "vector_fields":
#                 # Use the _vector suffixed names
#                 properties.update(field_mapper(vector_fields_with_suffix, field_type, config))
#             else:
#                 properties.update(field_mapper(field_config[config_key], field_type, config))

#     base_map["mappings"]["properties"] = properties
#     return base_map


# ===========================
# Example Usage
# ===========================
if __name__ == "__main__":
    # field_configuration = {
    #     "text_fields": ["Title", "Description", "Data", "ReasonIdentified"],
    #     "keyword_fields": ["URL", "Concerns", "EmergingRiskName", "Region", "MiscTopics", "NAICSCODE", "NAICSDescription", "Source", "Tag"],
    #     "date_fields": ["DateTime"],
    #     "vector_fields": ["Data_vector", "ReasonIdentified_vector", "Title_vector"],
    #     "object_fields": {
    #         "source_meta": {
    #             "rss_entry": {"type": "text"},
    #             "title": {"type": "text"}
    #         }
    #     },
    #     "vector_config": {"dimension": 1536, "method_name": "hnsw", "space_type": "innerproduct"}
    # }
    field_configuration = {
    "text_fields": [
        "Data",
        "Description",
        "ReasonIdentified",
        "Title"
    ],
    "date_fields": [
        "DateTime"
    ],
    "keyword_fields": [
        "URL",
        "Concerns",
        "EmergingRiskName",
        "Region",
        "MiscTopics",
        "NAICSCODE",
        "NAICSDescription",
        "Source",
        "Tag"
    ],
    "object_fields": {
        "source_meta": ["rss_entry", "title"]
    },
    "vector_fields": [
        "Data",
        "Description",
        "ReasonIdentified",
        "Title"
    ],
    "vector_config": {
        "dimension": 1536,
        "method_name": "hnsw",
        "space_type": "innerproduct",
        "engine": "faiss"
    }
    }


    mapping = mapper_os(field_configuration)
    print(json.dumps(mapping, indent=2))


























# import json


# def field_mapper(field_list, field_type, config=None):
#     """
#     Generate field mappings based on field type.
    
#     Args:
#         field_list: List of field names
#         field_type: Type of field (text, bool, keyword, date, int, vector, text_key)
#         config: Optional configuration dict for custom field settings
    
#     Returns:
#         Dictionary of field mappings
#     """
#     base_structure = {}
#     config = config or {}
    
#     if field_type == "bool":
#         base_structure["type"] = "boolean"
    
#     elif field_type == "text":
#         base_structure["type"] = "text"
    
#     elif field_type == "keyword":
#         base_structure["type"] = "keyword"
    
#     elif field_type == "date":
#         base_structure["type"] = "date"
    
#     elif field_type == "int":
#         base_structure["type"] = "integer"
    
#     elif field_type == "vector":
#         base_structure["type"] = "knn_vector"
#         base_structure["dimension"] = config.get("dimension", 1536)
#         base_structure["method"] = {
#             "name": config.get("method_name", "hnsw"),
#             "space_type": config.get("space_type", "innerproduct"),
#             # "engine": config.get("engine", "faiss"),
#         }
    
#     elif field_type == "text_key":
#         base_structure["type"] = "text"
#         base_structure["fields"] = {"keyword": {"type": "keyword"}}
    
#     return {field: base_structure.copy() for field in field_list}


# def mapper_os(field_config, index_settings=None):
#     """
#     Generate OpenSearch mapping from field configuration.
    
#     Args:
#         field_config: Dictionary containing field definitions
#             Example:
#             {
#                 "text_fields": ["name", "title", "content"],
#                 "bool_fields": ["active", "published"],
#                 "keyword_fields": ["id", "category"],
#                 "date_fields": ["created_at", "updated_at"],
#                 "int_fields": ["count", "version"],
#                 "vector_fields": ["embedding"],
#                 "text_key_fields": ["author", "tags"]
#             }
#         index_settings: Optional custom index settings
    
#     Returns:
#         Complete OpenSearch mapping dictionary
#     """
#     # Default index settings
#     default_settings = {
#         "analysis": {
#             "filter": {
#                 "auto_complete_filt": {
#                     "type": "edge_ngram",
#                     "min_gram": 1,
#                     "max_gram": 3,
#                 }
#             },
#             "analyzer": {
#                 "autocomplete": {
#                     "type": "custom",
#                     "tokenizer": "standard",
#                     "filter": ["lowercase", "auto_complete_filt"],
#                 }
#             },
#         },
#         "index": {
#             "number_of_replicas": 1,
#             "number_of_shards": 2,
#             "knn": True
#         },
#     }
    
#     # Merge with custom settings if provided
#     if index_settings:
#         default_settings.update(index_settings)
    
#     base_map = {
#         "settings": default_settings,
#         "mappings": {"properties": {}},
#     }
    
#     # Process all field types from config
#     properties = {}
    
#     # Get vector config if provided
#     vector_config = field_config.get("vector_config", {})
    
#     # Map of field types to their processor function calls
#     field_type_mapping = {
#         "text_fields": ("text", None),
#         "bool_fields": ("bool", None),
#         "keyword_fields": ("keyword", None),
#         "date_fields": ("date", None),
#         "int_fields": ("int", None),
#         "vector_fields": ("vector", vector_config),
#         "text_key_fields": ("text_key", None),
#     }
    
#     # Process each field type
#     for config_key, (field_type, config) in field_type_mapping.items():
#         if config_key in field_config and field_config[config_key]:
#             properties.update(field_mapper(field_config[config_key], field_type, config))
    
#     base_map["mappings"]["properties"] = properties
#     return base_map


# # # Example usage
# # if __name__ == "__main__":
# #     # Define your fields in a JSON-like structure
# field_configuration = {
#         "text_fields": [
#             "name",
#             "title_t_en",
#             "content_t",
#             "shortdescription_t",
#             "content_t_key_takeaways",
#             "gated_content"
#         ],
#         "bool_fields": ["latestversion", "is_active"],
#         "text_key_fields": ["article_authorsnames_s", "article_topicnames_t"],
#         "date_fields": [
#             "__smallupdateddate_tdt",
#             "__smallcreateddate_tdt",
#             "indextimestamp",
#             "bannerdate_tdt",
#         ],
#         "keyword_fields": [
#             "uniqueid",
#             "uniqueid_key_takeaways",
#             "_fullpath",
#             "page_category_s",
#             "product_link",
#             "category",
#             "version",
#         ],
#         "vector_fields": [
#             "content_t_vector",
#             "title_t_en_vector",
#             "content_t_key_takeaways_vector",
#             "gated_content_vector"
#         ],
#         "int_fields": ["_version", "rating"],
#         # Optional: Custom vector configuration
#         "vector_config": {
#             "dimension": 1536,
#             "method_name": "hnsw",
#             "space_type": "innerproduct",
#             "engine": "faiss"
#         }
#     }
    
#     # Generate mapping
#     # mapping = mapper_os(field_configuration)
    
#     # Print formatted JSON
#     # print(json.dumps(mapping, indent=2))
    
#     # Or read from a JSON file:
#     # with open('field_config.json', 'r') as f:
#     #     field_config = json.load(f)
#     # mapping = mapper_os(field_config)
#     # print(json.dumps(mapping, indent=2))