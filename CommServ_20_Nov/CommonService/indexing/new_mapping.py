import json

vector_fields = []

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
        base_structure["dimension"] = config.get("dimension", 1024)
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
    Stores vector fields in global vector_fields list and creates standardized chunking structure.
    """
    global vector_fields
    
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
    
    # Store vector fields in global list (without _vector suffix)
    vector_fields = field_config.get("vector_fields", [])

    # Map of field types (excluding vector_fields from mapping creation)
    field_type_mapping = {
        "text_fields": ("text", None),
        "bool_fields": ("bool", None),
        "keyword_fields": ("keyword", None),
        "date_fields": ("date", None),
        "int_fields": ("int", None),
        "long_fields": ("long", None),
        "text_key_fields": ("text_key", None),
        "object_fields": ("object", None),
    }

    for config_key, (field_type, config) in field_type_mapping.items():
        if config_key in field_config and field_config[config_key]:
            properties.update(field_mapper(field_config[config_key], field_type, config))

    # Add standardized chunking structure
    properties["chunk_id"] = {"type": "integer"}
    properties["chunk_text"] = {"type": "text"}
    properties["field"] = {"type": "text"}
    properties["chunk_vector"] = {
        "type": "knn_vector",
        "dimension": vector_config.get("dimension", 1024),
        "method": {
            "name": vector_config.get("method_name", "hnsw"),
            "space_type": vector_config.get("space_type", "innerproduct"),
        }
    }

    base_map["mappings"]["properties"] = properties
    return base_map




# FIELD_CONFIGURATION = {
#     "text_fields": ["data", "description", "reason_identified", "title","date_time"],
#     "long_fields":["doc_id"],
#     # "date_fields": ["DateTime"],
#     "keyword_fields": [
#         "url", "concerns", "emerging_risk_name", "region",
#         "miscTopics", "naicscode", "naics_description", "source", "tag"
#     ],
#     "object_fields": {"source_meta": ["rss_entry", "title"]},
#     "vector_fields": ["data", "description", "reason_identified", "title"],
#     "vector_config": {
#         "dimension": 1024,
#         "method_name": "hnsw",
#         "space_type": "innerproduct"
#     },
#     "bool_fields": ["is_latest"]
# }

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
 
# "creation_time": timenow,
# "last_update_time": timenow,
# "injection_time": timenow,


mapper = mapper_os(field_config=FIELD_CONFIGURATION)
print(mapper)
# print(vector_fields)