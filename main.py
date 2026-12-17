import argparse
import logging
import sys
import traceback
from datetime import datetime, timezone
from typing import List

from job_notifications import create_notifications

from entities.endpoints import create_endpoint_object
from entities.endpoints import Endpoint
from entities.overgrad_api import OvergradAPIPaginator
from entities.overgrad_api import OvergradAPIFetchRecord
from entities.parquet_writer import ParquetBuffer
from utils.config import OVERGRAD_ENDPOINT_CONFIGS
from utils import helpers
from workflows.publish_data_load import publish_loads
from workflows.process_paginated_records import run_record_processing


notifications = create_notifications("overgrad-connector", "mailgun", logs="app.log")


logging.basicConfig(
    handlers=[
        logging.FileHandler(filename="app.log", mode="w+"),
        logging.StreamHandler(sys.stdout),
    ],
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s: %(message)s",
    datefmt="%Y-%m-%d %I:%M:%S%p %Z",
)


parser = argparse.ArgumentParser(
    description="Load all Overgrad records for a grad year to Google Cloud Storage as Parquet"
)
parser.add_argument(
    "--grad-year",
    help="Required - The grad year to load, in YYYY format. All records for that year are fetched and replace "
         "the previous load.",
    required=True,
    dest="grad_year",
)

args = parser.parse_args()


def _process_university_records(
        endpoint: Endpoint,
        api: OvergradAPIFetchRecord,
        university_id_queue: set,
) -> None:
    """Write an ndjson file for each queued university that doesn't have one yet; existing files are left as is."""
    existing_ids = helpers.existing_university_ids(endpoint.gcs_folder)
    new_ids = sorted({str(uni_id) for uni_id in university_id_queue} - existing_ids)
    logging.info(
        f"{len(university_id_queue)} universities referenced, {len(university_id_queue) - len(new_ids)} already "
        f"stored, {len(new_ids)} to fetch."
    )
    for uni_id in new_ids:
        data = api.fetch_record(uni_id)
        data = data.get("data")
        cleaned_record = helpers.clean_record_fields(data, endpoint)
        helpers.write_university_ndjson(cleaned_record, endpoint.gcs_folder)
    logging.info(f"Loaded {len(new_ids)} new records from {endpoint.name}")


def _setup_endpoints() -> List[Endpoint]:
    """
    Set up and return list of endpoint objects; adds university to the end of the list as it needs to be processed last
    once the university_id_queue is populated
    """
    university_endpoint = None
    endpoints = []
    for endpoint in OVERGRAD_ENDPOINT_CONFIGS:
        if endpoint["name"] != "universities":
            endpoints.append(create_endpoint_object(endpoint))
        else:
            university_endpoint = create_endpoint_object(endpoint)
    if university_endpoint is not None:
        endpoints.append(university_endpoint)
    return endpoints


def _load_records(endpoints: List[Endpoint], load_id: str) -> List[ParquetBuffer]:
    """
    Fetch every endpoint and write it to GCS as Parquet; returns the buffers written, for publishing.
    Universities are the exception: new ones are written as ndjson and are not returned.
    """
    university_id_queue = set()
    buffers = []

    for endpoint in endpoints:
        logging.info(f"Loading data from {endpoint.name}")
        if endpoint.name == "universities":
            # Universities stay as one ndjson file per university (external table), not Parquet, so they are
            # not published with the other endpoints
            logging.info(f"Loading {len(university_id_queue)} university IDs from queue.")
            api = OvergradAPIFetchRecord(endpoint.name)
            _process_university_records(endpoint, api, university_id_queue)
        else:
            buffer = ParquetBuffer(endpoint, args.grad_year, load_id)
            buffers.append(buffer)
            custom_field_buffer = None
            if endpoint.custom_field is not None:
                custom_field_buffer = ParquetBuffer(endpoint.custom_field, args.grad_year, load_id)
                buffers.append(custom_field_buffer)
            if endpoint.has_grad_year:
                api = OvergradAPIPaginator(endpoint.name, args.grad_year)
            else:
                api = OvergradAPIPaginator(endpoint.name)
            run_record_processing(endpoint, api, university_id_queue, buffer, custom_field_buffer)

    return buffers


def main():
    notifications.extend_job_name(f" - {args.grad_year}")
    load_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    logging.info(f"Starting load {load_id} for grad year {args.grad_year}")
    endpoints = _setup_endpoints()
    # Publish only after every endpoint is written, so a failed run never publishes a partial snapshot
    buffers = _load_records(endpoints, load_id)
    publish_loads(buffers)


if __name__ == "__main__":
    try:
        main()
        notifications.notify()
    except Exception as e:
        logging.exception(e)
        stack_trace = traceback.format_exc()
        notifications.notify(error_message=stack_trace)
