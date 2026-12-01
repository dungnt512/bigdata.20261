"""Schema definitions and typed ID expressions shared by the versioned pipeline."""
from pyspark.sql import functions as F

WORK_SCHEMA = """id STRING, title STRING, publication_year INT, updated_date STRING,
cited_by_count BIGINT, open_access STRUCT<is_oa:BOOLEAN>,
primary_location STRUCT<source:STRUCT<id:STRING>>,
primary_topic STRUCT<id:STRING>,
authorships ARRAY<STRUCT<author:STRUCT<id:STRING>,institutions:ARRAY<STRUCT<id:STRING>>>>,
topics ARRAY<STRUCT<id:STRING>>, referenced_works ARRAY<STRING>, _corrupt_record STRING"""
DIM_SCHEMAS = {
    "authors": "id STRING, display_name STRING, updated_date STRING, _corrupt_record STRING",
    "institutions": "id STRING, display_name STRING, country_code STRING, updated_date STRING, _corrupt_record STRING",
    "topics": "id STRING, display_name STRING, field STRUCT<id:STRING,display_name:STRING>, updated_date STRING, _corrupt_record STRING",
}


def oid(column, prefix):
    value=F.regexp_extract(column, r"^(?:https://openalex\.org/)?("+prefix+r"[1-9][0-9]*)$", 1)
    return F.when(value != "", value)
