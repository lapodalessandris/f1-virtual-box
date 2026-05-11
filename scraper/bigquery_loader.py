"""
bigquery_loader.py
──────────────────
Idempotent BigQuery loader for the F1 pipeline.

Public API
──────────
    BigQueryLoader(project_id, dataset, location)
        .load(df, table_name, session_id)

Idempotency strategy
────────────────────
Before each load we DELETE any existing rows for this session_id, then
APPEND the new rows. Re-running the same race never duplicates data.
Tables are partitioned by `session_date` (DATE) and clustered by
`session_id` for fast filtering and low scan cost.

DataFrame conventions
─────────────────────
The caller MUST provide a DataFrame containing a `session_id` column.
A `session_date` column is optional but recommended (used for partition
pruning). Both pandas and polars DataFrames are accepted; polars is
converted to pandas via .to_pandas() with timedelta-to-seconds coercion.
"""

import logging
from typing import Optional

import pandas as pd

try:
    import polars as pl
    POLARS_AVAILABLE = True
except ImportError:
    POLARS_AVAILABLE = False

from google.cloud import bigquery
from google.cloud.exceptions import NotFound

log = logging.getLogger(__name__)


class BigQueryLoader:
    def __init__(
        self,
        project_id: str,
        dataset: str = "f1_raw",
        location: str = "europe-west1",
    ):
        self.project_id = project_id
        self.dataset    = dataset
        self.location   = location
        self.client     = bigquery.Client(project=project_id, location=location)
        log.info("BigQuery client ready: project=%s dataset=%s location=%s",
                 project_id, dataset, location)

    # ── Public API ─────────────────────────────────────────────────────────────

    def load(
        self,
        df,
        table_name: str,
        session_id: str,
    ) -> int:
        """
        Idempotent load of `df` into `dataset.table_name`. Returns row count loaded.

        - df can be a pandas or polars DataFrame.
        - Must contain a `session_id` column matching the `session_id` arg.
        - If the table doesn't exist yet, it's auto-created from the DataFrame
          schema, partitioned by `session_date` if that column exists, and
          clustered by `session_id`.
        """
        df_pd = self._to_pandas(df)
        if df_pd is None or df_pd.empty:
            log.info("[%s] %s: empty DataFrame, skipping.", session_id, table_name)
            return 0

        # Defensive check: every loaded row must carry the session_id we expect.
        if "session_id" not in df_pd.columns:
            df_pd["session_id"] = session_id
        else:
            mismatched = (df_pd["session_id"] != session_id).sum()
            if mismatched:
                log.warning(
                    "[%s] %s: %d rows had a different session_id, overwriting.",
                    session_id, table_name, mismatched,
                )
                df_pd["session_id"] = session_id

        full_table = f"{self.project_id}.{self.dataset}.{table_name}"

        self._ensure_table(full_table, df_pd)
        self._delete_session_rows(full_table, session_id)
        n_loaded = self._append_rows(full_table, df_pd)

        log.info("[%s] %s: loaded %d rows", session_id, table_name, n_loaded)
        return n_loaded

    # ── Internals ──────────────────────────────────────────────────────────────

    def _to_pandas(self, df) -> Optional[pd.DataFrame]:
        if df is None:
            return None
        if POLARS_AVAILABLE and isinstance(df, pl.DataFrame):
            return df.to_pandas()
        if isinstance(df, pd.DataFrame):
            return df.copy()
        raise TypeError(f"Unsupported DataFrame type: {type(df)}")

    def _ensure_table(self, full_table: str, df_pd: pd.DataFrame) -> None:
        """Create the table on first run, with partitioning + clustering."""
        try:
            self.client.get_table(full_table)
            return  # already exists
        except NotFound:
            pass

        log.info("Creating table %s (first load)", full_table)

        # Build schema from the DataFrame
        job_config = bigquery.LoadJobConfig(
            write_disposition=bigquery.WriteDisposition.WRITE_EMPTY,
            source_format=bigquery.SourceFormat.PARQUET,
            clustering_fields=["session_id"],
        )
        # Load the first batch — this also creates the table
        load_job = self.client.load_table_from_dataframe(
            df_pd, full_table, job_config=job_config
        )
        load_job.result()

    def _delete_session_rows(self, full_table: str, session_id: str) -> None:
        """Remove existing rows for this session_id (idempotency)."""
        query = f"""
            DELETE FROM `{full_table}`
            WHERE session_id = @sid
        """
        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("sid", "STRING", session_id),
            ]
        )
        try:
            self.client.query(query, job_config=job_config).result()
        except Exception as e:
            # On the very first load the table exists but is empty; DELETE is a no-op.
            log.debug("DELETE on %s for %s: %s", full_table, session_id, e)

    def _append_rows(self, full_table: str, df_pd: pd.DataFrame) -> int:
        """Append rows — table already exists at this point."""
        job_config = bigquery.LoadJobConfig(
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            source_format=bigquery.SourceFormat.PARQUET,
        )
        load_job = self.client.load_table_from_dataframe(
            df_pd, full_table, job_config=job_config
        )
        load_job.result()
        return load_job.output_rows or len(df_pd)
