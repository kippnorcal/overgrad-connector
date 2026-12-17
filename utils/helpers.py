from io import BytesIO
import json
import os
from typing import Set

from gbq_connector import CloudStorageClient

from utils.config import GCS_PREFIX

# Universities are stored as one ndjson file per university, read by an external table:
# overgrad/universities/university__<id>.ndjson
UNIVERSITY_FILE_PREFIX = "university"
UNIVERSITY_FILE_EXTENSION = ".ndjson"

cloud_storage = CloudStorageClient()


def clean_record_fields(record, endpoint):
    """Fill out missing expected fields; Filters out unwanted fields"""
    missing_record_fields = [field for field in endpoint.fields if field not in record.keys()]
    for field in missing_record_fields:
        record[field] = None
    return {k: v for k, v in record.items() if k in endpoint.fields}


def university_folder(gcs_folder: str) -> str:
    return f"{GCS_PREFIX}{gcs_folder}"


def existing_university_ids(gcs_folder: str) -> Set[str]:
    """IDs of the universities that already have an ndjson file in GCS, as strings."""
    folder = university_folder(gcs_folder) + "/"
    name_prefix = f"{folder}{UNIVERSITY_FILE_PREFIX}__"
    ids = set()
    for blob in cloud_storage.list_blobs(os.getenv("BUCKET"), folder, UNIVERSITY_FILE_EXTENSION):
        # Only files directly in the folder, named university__<id>.ndjson
        if blob.name.startswith(name_prefix) and "/" not in blob.name[len(folder):]:
            ids.add(blob.name[len(name_prefix):-len(UNIVERSITY_FILE_EXTENSION)])
    return ids


def write_university_ndjson(record: dict, gcs_folder: str) -> str:
    """Write one university as a single-line ndjson file; returns the blob name."""
    blob_name = f"{university_folder(gcs_folder)}/{UNIVERSITY_FILE_PREFIX}__{record['id']}{UNIVERSITY_FILE_EXTENSION}"
    file_obj = BytesIO(json.dumps(record).encode("utf-8"))
    cloud_storage.load_in_memory_file_to_cloud(os.getenv("BUCKET"), blob_name, file_obj)
    return blob_name
