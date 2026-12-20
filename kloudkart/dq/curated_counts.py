# Reads the curated side of the reconciliation: rows kept and duplicates removed per month, from the staging branch.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from pyspark.sql import SparkSession  # Spark session type
from pyspark.sql import functions as F  # Spark column functions

from ..runtime import RunContext  # run bookkeeping (staging branch lookup)
from .scope import _in_month  # month predicate


def curated_by_month(spark: SparkSession, ctx: RunContext, scope: str | None) -> dict:  # source -> grouped DataFrame
    """Returns, per source, a DataFrame of curated rows and duplicates removed per month from the staged tables."""
    s = ctx.s  # settings, for table names
    ev = spark.table(ctx.staging(s.table("events"))).filter(_in_month("event_ts", scope))  # staged events in scope
    ol = spark.table(ctx.staging(s.table("order_lines"))).filter(_in_month("order_ts", scope))  # staged lines in scope
    return {  # one aggregate per source
        "clickstream": ev.groupBy(  # events grouped by month
            F.date_format("event_ts", "yyyy-MM").alias("m")).agg(  # month label
            F.count("*").alias("curated_rows"),  # rows kept
            F.sum(F.col("copies_received") - 1).alias("duplicates_removed")),  # extra copies dropped
        "orders": ol.groupBy(  # order lines grouped by month
            F.date_format("order_ts", "yyyy-MM").alias("m")).agg(  # month label
            F.count("*").alias("curated_rows"),  # rows kept
            F.sum(F.col("export_copies") - 1).alias("duplicates_removed")),  # extra exports dropped
    }  # end of the per-source aggregates
