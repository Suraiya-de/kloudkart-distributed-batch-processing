# _write_quarantine: stages rejected rows (as JSON, with the reason) into the quarantine table.
from __future__ import annotations  # annotations are not evaluated at import time

from pyspark.sql import DataFrame  # the Spark frame type
from pyspark.sql import functions as F  # Spark column functions

from ..runtime import RunContext  # the run context


def _write_quarantine(ctx: RunContext, source: str, rejected: DataFrame,  # run, source name, rejected rows
                      scope: str | None, has_rows: bool) -> None:  # month scope, whether there is anything to write
    """Writes rejected rows as JSON with their reason to the staged quarantine table, replacing this source's scope."""
    cond = F.col("source") == source  # replace only this source's quarantine rows ...
    if scope is not None:  # ... and for a single-month run ...
        cond = cond & (F.col("period_month") == scope)  # ... only that month's rows
    payload = [c for c in rejected.columns if c not in ("reject_reason", "period_month",  # every column except the ones
                                                         "source_file")]  # that get their own quarantine column
    rows = rejected.select(  # shape the rows like the quarantine table
        F.lit(source).alias("source"), F.col("reject_reason").alias("reason"),  # which source and why rejected
        "period_month", F.to_json(F.struct(*payload)).alias("record_json"),  # month, and the raw row as JSON
        "source_file", F.lit(ctx.run_id).alias("ingest_run_id"))  # the file it came from and this run's id
    if not has_rows:  # nothing was rejected this time
        rows = rows.limit(0)   # still overwrite: clears rows a previous run quarantined
    ctx.stage(rows, ctx.s.table("quarantine")).overwrite(cond)  # replace the scope's quarantine rows
