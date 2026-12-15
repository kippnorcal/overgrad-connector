import logging
import os
import re
from typing import List

from gbq_connector import CloudStorageClient
from gbq_connector import PromotionError
from gbq_connector import promote_parquet_load

from utils.parquet_writer import ParquetBuffer

# Number of load_id folders kept per endpoint and grad year; older ones are deleted after a successful publish
LOADS_TO_KEEP = 7

_LOAD_ID_PATTERN = re.compile(r"load_id=([A-Za-z0-9_]+)/")

cloud_storage = CloudStorageClient()


def _table_name(buffer: ParquetBuffer) -> str:
    project = os.getenv("GBQ_PROJECT")
    dataset = os.getenv("GBQ_DATASET")
    return f"{project}.{dataset}.overgrad_{buffer.gcs_folder}_{buffer.grad_year}"


def _cleanup_old_loads(buffer: ParquetBuffer, protected_uris: List[str]) -> None:
    """Delete old load_id folders, keeping the newest LOADS_TO_KEEP and any the previous table pointed at."""
    bucket = os.getenv("BUCKET")
    load_ids = set()
    for blob in cloud_storage.list_blobs(bucket, f"{buffer.prefix_root}/"):
        match = _LOAD_ID_PATTERN.search(blob.name)
        if match:
            load_ids.add(match.group(1))

    protected = {m.group(1) for uri in protected_uris for m in [_LOAD_ID_PATTERN.search(uri)] if m}
    protected.add(buffer.load_id)

    # load_ids are UTC timestamps (YYYYMMDDTHHMMSS), so sorting them sorts by time
    for load_id in sorted(load_ids, reverse=True)[LOADS_TO_KEEP:]:
        if load_id in protected:
            continue
        cloud_storage.delete_folder(bucket, f"{buffer.prefix_root}/load_id={load_id}/")
        logging.info(f"Deleted old load {buffer.prefix_root}/load_id={load_id}")


def publish_loads(buffers: List[ParquetBuffer]) -> None:
    """
    Promote each buffer's load to its external table (overgrad_<gcs_folder>_<grad_year>). Every table is
    attempted; if any fail validation the rest are still published and an error is raised at the end.
    """
    failures = []
    for buffer in buffers:
        table = _table_name(buffer)
        try:
            previous_uris = promote_parquet_load(
                buffer.load_id,
                os.getenv("BUCKET"),
                buffer.prefix_root,
                table,
                min_ratio=buffer.target.min_ratio,
                max_ratio=buffer.target.max_ratio,
            )
            logging.info(f"Published {table} ({buffer.row_count} rows); previous source: {previous_uris}")
        except PromotionError as e:
            logging.error(f"Failed to publish {table}: {e}")
            failures.append(f"{table}: {e}")
            continue
        _cleanup_old_loads(buffer, previous_uris)

    if failures:
        raise RuntimeError("Some tables were not published:\n" + "\n".join(failures))
