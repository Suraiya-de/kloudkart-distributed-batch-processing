# M004: fill marts.daily_category_activity (M001) for all history from the existing hourly mart: a day is the sum of
# its 24 hours, so two years are back-filled in seconds without touching the events. Published through staging.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from pyspark.sql import SparkSession  # Spark session type
from pyspark.sql import functions as F  # literal for the overwrite condition

from ..config import STAGING_BRANCH, Settings  # staging branch name and settings type
from .helpers import _publish  # publishes staging as main


def m004_fill_daily_from_hourly(spark: SparkSession, s: Settings, run_id: str) -> dict:  # back-fills the daily mart
    """Fills the daily mart for all history by summing the hourly mart; returns row count and snapshot."""
    from ..marts import daily_category_activity  # marts imports runtime; keep this lazy
    t = s.table("daily_category_activity")  # the table to fill
    daily = daily_category_activity(spark.table(s.table("hourly_activity")),  # sum the hours of each day
                                    spark.table(s.table("promotions")), None, run_id)  # all history (no scope)
    spark.sql(f"ALTER TABLE {t} CREATE OR REPLACE BRANCH {STAGING_BRANCH}")  # fresh staging branch
    (daily.writeTo(f"{t}.branch_{STAGING_BRANCH}")  # write to the staging branch
     .option("snapshot-property.kk.run_id", run_id)  # tag the snapshot with the run id
     .overwrite(F.lit(True)))  # replace the whole branch content
    snap = _publish(spark, t)  # publish staging as main
    return {"rows": spark.table(t).count(), "snapshot": snap}  # details for the migration log
