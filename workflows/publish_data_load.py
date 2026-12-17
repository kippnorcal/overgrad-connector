import logging
import os
from typing import List, Optional

from gbq_connector import PromotionError
from gbq_connector import PruneError
from gbq_connector import promote_parquet_partition
from gbq_connector import prune_partition_loads

from entities.parquet_writer import ParquetBuffer
from utils.config import TABLE_NAME_BASE

# Number of loads kept per table partition (or per unpartitioned table), counting the published load and those
# older than it. Older load_id folders are deleted after a successful publish.
LOADS_TO_KEEP = 7


def _table_name(buffer: ParquetBuffer) -> str:
    project = os.getenv("GBQ_PROJECT")
    dataset = os.getenv("GBQ_DATASET")
    return f"{project}.{dataset}.{TABLE_NAME_BASE}{buffer.gcs_folder}"


def _describe(table: str, buffer: ParquetBuffer) -> str:
    if buffer.partition_value is None:
        return table
    return f"{table} (grad_year={buffer.partition_value})"


def _prune_old_loads(buffer: ParquetBuffer, table: str, previous_load_id: Optional[str]) -> None:
    """Delete old load folders. A failure here is logged but does not fail the run: the data is already published."""
    try:
        deleted = prune_partition_loads(
            os.getenv("BUCKET"),
            buffer.prefix_root,
            table,
            buffer.partition_value,
            keep=LOADS_TO_KEEP,
            protect_load_ids=[previous_load_id] if previous_load_id else None,
        )
    except PruneError as e:
        logging.warning(f"Could not prune old loads for {_describe(table, buffer)}: {e}")
        return
    if deleted:
        logging.info(f"Pruned {len(deleted)} old load(s) for {_describe(table, buffer)}")


def publish_loads(buffers: List[ParquetBuffer]) -> None:
    """
    Publish each buffer's load to its native table (<TABLE_NAME_BASE><gcs_folder>), then prune old loads.

    Data for a grad year replaces only that year's grad_year partition; data shared by every grad year replaces
    the whole (unpartitioned) table. Every table is attempted; if any fail validation the rest are still
    published and an error is raised at the end.
    """
    failures = []
    for buffer in buffers:
        table = _table_name(buffer)
        try:
            previous_load_id = promote_parquet_partition(
                buffer.load_id,
                os.getenv("BUCKET"),
                buffer.prefix_root,
                table,
                buffer.partition_value,
                min_ratio=buffer.target.min_ratio,
                max_ratio=buffer.target.max_ratio,
            )
            logging.info(
                f"Published {_describe(table, buffer)} ({buffer.row_count} rows); "
                f"previous load: {previous_load_id or 'none'}"
            )
        except PromotionError as e:
            logging.error(f"Failed to publish {_describe(table, buffer)}: {e}")
            failures.append(f"{_describe(table, buffer)}: {e}")
            continue
        _prune_old_loads(buffer, table, previous_load_id)

    if failures:
        raise RuntimeError("Some tables were not published:\n" + "\n".join(failures))
