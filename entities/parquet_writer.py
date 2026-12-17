import json
import logging
import os
from typing import Optional, Union

import pandas as pd
from gbq_connector import CloudStorageClient

from entities.endpoints import CustomField
from entities.endpoints import Endpoint
from utils.config import GCS_PREFIX

# Safety valve only: at current volumes (a few thousand students per grad year) no endpoint comes close,
# so each endpoint is written as a single part-00000.parquet file.
MAX_ROWS_PER_FILE = 100_000

cloud_storage = CloudStorageClient()


def _serialize(value):
    """Store nested values as JSON text so dbt can parse them; as_strings would otherwise write Python reprs."""
    if isinstance(value, (dict, list)):
        return json.dumps(value)
    return value


class ParquetBuffer:
    """
    Collects rows for one endpoint (or custom field) and writes them to GCS as Parquet at
    overgrad/<gcs_folder>/grad_year=<YYYY>/load_id=<load_id>/part-NNNNN.parquet, or, for data shared by every
    grad year (not partitioned), overgrad/<gcs_folder>/load_id=<load_id>/part-NNNNN.parquet
    """

    def __init__(self, target: Union[Endpoint, CustomField], grad_year: str, load_id: str,
                 max_rows_per_file: int = MAX_ROWS_PER_FILE):
        self.target = target
        self.grad_year = grad_year
        self.load_id = load_id
        self.prefix_root = f"{GCS_PREFIX}{target.gcs_folder}"
        if target.partitioned:
            self.prefix_root += f"/grad_year={grad_year}"
        self.row_count = 0
        self._columns = sorted(target.fields)
        self._max_rows_per_file = max_rows_per_file
        self._rows = []
        self._part = 0

    @property
    def gcs_folder(self) -> str:
        return self.target.gcs_folder

    @property
    def partition_value(self) -> Optional[int]:
        """The table partition this load replaces, or None to replace the whole (unpartitioned) table."""
        return int(self.grad_year) if self.target.partitioned else None

    def add(self, row: dict) -> None:
        self._rows.append({col: _serialize(row.get(col)) for col in self._columns})
        if len(self._rows) >= self._max_rows_per_file:
            self._write_part()

    def flush(self) -> None:
        # Always write at least one file so an endpoint with no rows still produces a valid (empty) table
        if self._rows or self._part == 0:
            self._write_part()

    def _write_part(self) -> None:
        df = pd.DataFrame(self._rows, columns=self._columns)
        blob = f"{self.prefix_root}/load_id={self.load_id}/part-{self._part:05d}.parquet"
        cloud_storage.load_dataframe_to_cloud_as_parquet(os.getenv("BUCKET"), blob, df, as_strings=True)
        logging.info(f"Wrote {len(df)} rows to {blob}")
        self.row_count += len(df)
        self._part += 1
        self._rows = []
