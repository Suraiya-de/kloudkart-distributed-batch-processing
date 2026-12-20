# Event reading: narrows to the arrival window, reads and unions the clickstream files, tags rejects and the month.
from __future__ import annotations  # annotations are not evaluated at import time

from pyspark.sql import DataFrame, SparkSession  # Spark types
from pyspark.sql import functions as F  # Spark column functions

from .. import contracts  # file contracts
from .. import transform as X  # clickstream reading and validation
from ..runtime import RunContext  # the run context
from .scope import (  # scope helpers
    CONTRACT_BY_KEY,
    files_in_arrival_window,
    union_frames,
)


def read_and_check(spark: SparkSession, ctx: RunContext, files: list[contracts.SourceFile],  # run inputs
                   products: DataFrame, scope: str | None):  # product table and month scope -> (files, checked, cond)
    """Reads clickstream files in the arrival window, labels rejects and months; returns files, rows, scope filter."""
    files = files_in_arrival_window(files, scope)  # only the folders that can hold the scope's events
    ctx.facts["event_files_read"] = len(files)  # record how many files were read
    attrs = X.file_attributes(spark, [(f.path, f.partition) for f in files])  # per-file info (partition) for each row
    raw = union_frames([X.read_clickstream(spark, CONTRACT_BY_KEY[k], contracts.files_for(files, k), attrs)  # read each format
                  for k in ("clickstream/legacy", "clickstream/platform")  # legacy and platform exports ...
                  if contracts.files_for(files, k)])  # ... that actually have files
    checked = X.event_reject_reason(raw, products).withColumn(  # label each row with why it is rejected, if it is
        "period_month",  # add the month the row belongs to
        F.coalesce(F.date_format("event_ts", "yyyy-MM"), F.substring("arrival_partition", 1, 7)))  # event month, else arrival month
    scope_cond = F.lit(True) if scope is None else F.col("period_month") == scope  # which rows are in scope
    return files, checked, scope_cond  # the narrowed file list, the checked rows and the scope condition
