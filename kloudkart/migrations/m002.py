# M002 (Finance): every corrected line must say why. Adds correction_reason, correction_raised_on, corrected_in_run
# to order_lines (metadata only), back-fills them by a MERGE through staging; later corrections merges fill them.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from pyspark.sql import SparkSession  # Spark session type

from ..config import STAGING_BRANCH, Settings  # staging branch name and settings type
from .helpers import _publish  # publishes staging as main


def m002_correction_reason(spark: SparkSession, s: Settings, run_id: str) -> dict:  # adds and back-fills the reason columns
    """Adds correction reason columns to order_lines and back-fills them from applied corrections; returns details."""
    t = s.table("order_lines")  # the table that gains columns
    cols = {f.name for f in spark.table(t).schema.fields}  # columns it has today
    if "correction_reason" not in cols:  # add the columns only once
        # SQL that adds three nullable columns (reason, date raised, run that applied it) to order_lines.
        spark.sql(f"""ALTER TABLE {t} ADD COLUMNS (
            correction_reason    STRING COMMENT 'Why Finance corrected this line (NULL = never corrected)',
            correction_raised_on DATE   COMMENT 'Date on Finance''s correction list',
            corrected_in_run     STRING COMMENT 'Pipeline run that applied the correction')""")  # metadata-only change
    fc = s.table("finance_corrections")  # Finance's corrections table
    applied = spark.table(fc).filter("outcome = 'applied'")  # only corrections that were applied
    n = applied.count()  # how many lines need back-filling
    if n == 0:  # nothing to do
        return {"backfilled_lines": 0}  # report an empty back-fill
    spark.sql(f"ALTER TABLE {t} CREATE OR REPLACE BRANCH {STAGING_BRANCH}")  # fresh staging branch
    # MERGE needs a plain source: a view over another Iceberg table has no
    # physical plan inside MERGE in Spark 4, so materialise the (small) list.
    src = applied.select("order_id", "line_no", "reason", "raised_on",  # the columns the MERGE needs
                         "correct_discount_ghs", "ingest_run_id")  # plus the amount check and the run id
    spark.createDataFrame(src.collect(), src.schema).createOrReplaceTempView("kk_m002")  # materialised source view
    # SQL that fills the three new columns on lines whose discount equals the corrected amount, on the staging branch.
    spark.sql(f"""
        MERGE INTO {t}.branch_{STAGING_BRANCH} l
        USING kk_m002 c ON l.order_id = c.order_id AND l.line_no = c.line_no
        WHEN MATCHED AND l.discount_ghs = c.correct_discount_ghs THEN UPDATE SET
          l.correction_reason = c.reason,
          l.correction_raised_on = c.raised_on,
          l.corrected_in_run = c.ingest_run_id""")  # rewrites only the data files holding those lines
    snap = _publish(spark, t)  # publish staging as main
    summary = spark.sql(f"SELECT summary FROM {t}.snapshots WHERE snapshot_id = {snap}").first()[0]  # snapshot file counts
    return {"backfilled_lines": n, "snapshot": snap,  # lines filled and the new snapshot
            "data_files_rewritten": summary.get("deleted-data-files"),  # files replaced by the MERGE
            "data_files_added": summary.get("added-data-files"),  # files written by the MERGE
            "total_data_files": summary.get("total-data-files")}  # files in the table afterwards
