import logging
from typing import List, Union

from entities.endpoints import Endpoint
from entities.overgrad_api import OvergradAPIPaginator
from utils import helpers
from entities.parquet_writer import ParquetBuffer


def _flatten_custom_fields(record: dict, endpoint: Endpoint) -> List[dict]:
    custom_fields = record.pop(endpoint.custom_field.field_name, [])
    parent_id = record.get("id")
    flattened = []

    for item in custom_fields:
        field_id = item["custom_field_id"]
        for key, value in item.items():
            if key == "custom_field_id":
                continue # Do nothing with this

            if key == "multiselect":
                for val in value:
                    flattened.append({
                        "id": parent_id,
                        "custom_field_id": field_id,
                        "value_type": key,
                        "value": val
                    })
            else:
                if endpoint.custom_field.field_name != "custom_field_options":
                    flattened.append({
                        "id": parent_id,
                        "custom_field_id": field_id,
                        "value_type": key,
                        "value": value
                    })
                else:
                    flattened.append(item)
    return flattened


def _process_custom_fields(record: dict, endpoint: Endpoint, custom_field_buffer: ParquetBuffer) -> int:
    custom_field_records = _flatten_custom_fields(record, endpoint)
    for custom_field in custom_field_records:
        custom_field_buffer.add(custom_field)
    return len(custom_field_records)


def _flatten_nested_fields(parent_field_name: str, child_fields: dict) -> dict:
    flattened_dict = {}
    for field, value in child_fields.items():
        flattened_name = f"{parent_field_name}_{field}"
        flattened_dict[flattened_name] = value
    return flattened_dict


def _process_nested_fields(record: dict, endpoint: Endpoint) -> None:
    for nested_field in endpoint.nested_fields:
        child_fields = record.pop(nested_field)
        if child_fields:
            flattened_fields = _flatten_nested_fields(nested_field, child_fields)
            record.update(flattened_fields)


def run_record_processing(
        endpoint: Endpoint,
        api: OvergradAPIPaginator,
        university_id_queue: set,
        buffer: ParquetBuffer,
        custom_field_buffer: Union[ParquetBuffer, None] = None,
) -> None:
    custom_field_count = 0
    for record in api.call_endpoint():
        if endpoint.nested_fields is not None:
            _process_nested_fields(record, endpoint)
        if endpoint.has_university_id:
            uni_id = record.get("university_id")
            if uni_id is not None:
                university_id_queue.add(uni_id)
        if custom_field_buffer is not None:
            custom_field_count += _process_custom_fields(record, endpoint, custom_field_buffer)
        buffer.add(helpers.clean_record_fields(record, endpoint))

    buffer.flush()
    logging.info(f"Loaded {api.record_count} records from {endpoint.name}")
    if custom_field_buffer is not None:
        custom_field_buffer.flush()
        logging.info(f"Loaded {custom_field_count} custom field rows from {endpoint.name}")
