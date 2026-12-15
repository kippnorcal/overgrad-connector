import logging
import os
from typing import List

from gbq_connector import PromotionError
from gbq_connector import PruneError
from gbq_connector import promote_parquet_load
from gbq_connector import prune_parquet_loads

from entities.parquet_writer import ParquetBuffer

# Number of loads kept per endpoint and grad year, counting the published load and those older than it.
# Older load_id folders are deleted after a successful publish.
LOADS_TO_KEEP = 7


def _table_name(buffer: ParquetBuffer) -> str:
    project = os.getenv("GBQ_PROJECT")
    dataset = os.getenv("GBQ_DATASET")
    return f"{project}.{dataset}.overgrad_{buffer.gcs_folder}_{buffer.grad_year}"


def _prune_old_loads(buffer: ParquetBuffer, table: str, previous_uris: List[str]) -> None:
    """Delete old load folders. A failure here is logged but does not fail the run: the data is already published."""
    try:
        deleted = prune_parquet_loads(
            os.getenv("BUCKET"),
            buffer.prefix_root,
            table,
            keep=LOADS_TO_KEEP,
            protect_uris=previous_uris,
        )
    except PruneError as e:
        logging.warning(f"Could not prune old loads for {table}: {e}")
        return
    if deleted:
        logging.info(f"Pruned {len(deleted)} old load(s) for {table}")


def publish_loads(buffers: List[ParquetBuffer]) -> None:
    """
    Promote each buffer's load to its external table (overgrad_<gcs_folder>_<grad_year>), then prune old loads.
    Every table is attempted; if any fail validation the rest are still published and an error is raised at the end.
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
        _prune_old_loads(buffer, table, previous_uris)

    if failures:
        raise RuntimeError("Some tables were not published:\n" + "\n".join(failures))
