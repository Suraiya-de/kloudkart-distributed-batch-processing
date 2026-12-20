# M005 (the improvement beyond the brief, improvement.md): every promotion gets a 95 % range for its retail lift and a
# trust grade (firm, provisional, weak, not_measurable) with reasons; four columns added, the 74-row table recomputed.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from pyspark.sql import SparkSession  # Spark session type
from pyspark.sql import functions as F  # literal for the overwrite condition

from ..config import STAGING_BRANCH, Settings  # staging branch name and settings type
from .helpers import _publish  # publishes staging as main


def m005_promotion_confidence(spark: SparkSession, s: Settings, run_id: str) -> dict:  # adds the lift range and trust grade
    """Adds lift-range and trust-grade columns to promo_performance, recomputes it; returns grade counts."""
    # Add the lift range and trust grade to promo_performance and fill them. The table is recomputed whole from
    # hourly_activity on every build (74 rows), so the fill is the marts-phase computation, written to staging.
    from ..marts import promo_performance  # marts imports runtime; keep this lazy
    t = s.table("promo_performance")  # the table that gains columns
    cols = {f.name for f in spark.table(t).schema.fields}  # columns it has today
    if "confidence" not in cols:  # add the columns only once
        # SQL that adds the lift range (low, high), the trust grade and its reasons to promo_performance.
        spark.sql(f"""ALTER TABLE {t} ADD COLUMNS (
            retail_net_lift_low  DOUBLE COMMENT 'Low end of the 95 % range of retail_net_lift (baseline-day spread)',
            retail_net_lift_high DOUBLE COMMENT 'High end of that range; NULL when the baseline could be zero',
            confidence           STRING COMMENT 'firm | provisional | weak | not_measurable',
            confidence_reasons   ARRAY<STRING> COMMENT 'Every caveat that applies, in plain words')""")  # metadata-only change
    perf, _ = promo_performance(spark, spark.table(s.table("promotions")),  # recompute the whole table
                                spark.table(s.table("hourly_activity")), run_id)  # from the hourly mart
    spark.sql(f"ALTER TABLE {t} CREATE OR REPLACE BRANCH {STAGING_BRANCH}")  # fresh staging branch
    (perf.writeTo(f"{t}.branch_{STAGING_BRANCH}")  # write to the staging branch
     .option("snapshot-property.kk.run_id", run_id)  # tag the snapshot with the run id
     .overwrite(F.lit(True)))  # replace the whole branch content
    snap = _publish(spark, t)  # publish staging as main
    grades = {r[0]: r[1] for r in spark.table(t).groupBy("confidence").count().collect()}  # rows per trust grade
    return {"snapshot": snap, "grades": grades}  # details for the migration log
