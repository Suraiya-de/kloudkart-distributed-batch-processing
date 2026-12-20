# M001 (Adwoa, 2026-12): new mart daily_category_activity, one row per day and category (~16 k rows for two years).
# Rejected alternative: daily partitions for events/order_lines; measured 1.83 s daily vs 1.53 s monthly with 17x the
# files and a 75 % slower full scan (evidence/layout/, runtime_report.md); Iceberg rebuilds use the current spec anyway.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from pyspark.sql import SparkSession  # Spark session type

from ..config import Settings  # settings type


def m001_daily_category_activity(spark: SparkSession, s: Settings, run_id: str) -> dict:  # creates the daily mart
    """Creates the empty daily_category_activity mart table if missing and returns details for the migration log."""
    # SQL that creates the daily mart (a day-and-category activity table, partitioned by year) if it is missing.
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {s.table('daily_category_activity')} (
          activity_date     DATE   NOT NULL,
          category          STRING NOT NULL COMMENT 'A catalogue category, or ALL (whole site)',
          views BIGINT NOT NULL, searches BIGINT NOT NULL, cart_adds BIGINT NOT NULL,
          wishlists BIGINT NOT NULL, purchase_events BIGINT NOT NULL,
          orders BIGINT NOT NULL, bulk_orders BIGINT NOT NULL, units BIGINT NOT NULL,
          gross_ghs DECIMAL(38,2) NOT NULL, discount_ghs DECIMAL(38,2) NOT NULL,
          net_ghs DECIMAL(38,2) NOT NULL COMMENT 'Revenue net of discount (delivered + pending)',
          retail_net_ghs DECIMAL(38,2) NOT NULL COMMENT 'net_ghs without bulk buyers',
          returned_net_ghs DECIMAL(38,2) NOT NULL, pending_net_ghs DECIMAL(38,2) NOT NULL,
          had_promotion BOOLEAN NOT NULL COMMENT 'A promotion covering this category ran this day',
          ingest_run_id STRING NOT NULL)
        USING iceberg PARTITIONED BY (years(activity_date))
        TBLPROPERTIES ('format-version' = '2', 'write.wap.enabled' = 'true',
                       'write.parquet.compression-codec' = 'zstd')
        COMMENT 'One row per day and category: the table for "last 90 days by day and category".'""")  # end of the DDL
    t = s.table("daily_category_activity")  # fully qualified table name
    if spark.sql(f"SELECT count(*) FROM {t}.snapshots").first()[0] == 0:  # a brand-new table has no snapshot yet
        spark.table(t).limit(0).writeTo(t).append()  # commit an empty snapshot so main exists
    return {"created": t, "filled_by": "the next build (marts phase)"}  # details for the migration log
