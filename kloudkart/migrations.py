"""Schema and layout migrations: how requirement changes land on the tables
that already exist, without rebuilding two years of history.

Each migration runs once, in order, and is recorded in audit.schema_migrations
with the snapshots it produced. Re-running is a no-op. A fresh environment
gets v1 tables from tables.py and then every migration here, so it ends in
exactly the state of the long-lived one.

M001  Adwoa: "most questions now look at the last 90 days, by day and by
      category" (2026-12, after the first build).
      * events, order_lines: partition spec evolves months(ts) -> days(ts).
        Metadata only: existing files keep the monthly spec, new writes use
        the daily one, and queries prune on both.
      * the last 90 days (only) are rewritten into the daily spec, so her
        typical query reads day-sized files; the other ~640 days are not
        touched. Measured in runtime_report.md.
      * new mart marts.daily_category_activity: one row per day and category,
        the table her questions actually need.

M002  Finance: "every corrected line must say why it was corrected".
      * order_lines gains correction_reason, correction_raised_on,
        corrected_in_run (ALTER TABLE ADD COLUMNS: metadata only, existing
        rows read them as NULL).
      * the lines already corrected are back-filled from
        curated.finance_corrections by a MERGE that rewrites only the data
        files holding those lines (one month), published through staging.
      * from now on the corrections merge fills the three columns itself.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from typing import Callable

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .config import STAGING_BRANCH, Settings

RECENT_DAYS = 90


@dataclass(frozen=True)
class Migration:
    id: str
    description: str
    apply: Callable[[SparkSession, Settings, str], dict]


def _ensure_log(spark: SparkSession, s: Settings) -> str:
    t = f"{s.audit_ns}.schema_migrations"
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {t} (
        id STRING NOT NULL, description STRING, applied_at TIMESTAMP NOT NULL,
        run_id STRING, details STRING) USING iceberg
        COMMENT 'Migrations applied to this environment, in order.'""")
    return t


def _spec_has(spark: SparkSession, table: str, transform: str) -> bool:
    return any(transform in r["data_type"] or transform in r["col_name"]
               for r in spark.sql(f"DESCRIBE TABLE {table}").collect())


def _publish(spark: SparkSession, table: str) -> int:
    spark.sql(f"CALL lake.system.fast_forward('{table}', 'main', '{STAGING_BRANCH}')")
    return spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").first()[0]


# --------------------------------------------------------------------- M001
def m001_recent_daily_layout(spark: SparkSession, s: Settings, run_id: str) -> dict:
    out = {}
    for name, col in (("events", "event_ts"), ("order_lines", "order_ts")):
        t = s.table(name)
        spark.sql(f"ALTER TABLE {t} REPLACE PARTITION FIELD months({col}) WITH days({col})")
        latest = spark.table(t).agg(F.max(col)).first()[0]
        if latest is None:
            out[name] = {"rewritten": "empty table"}
            continue
        since = (latest - dt.timedelta(days=RECENT_DAYS)).date()
        # Re-lay only the recent window into the new (daily) spec; the rest of
        # the history stays exactly where it is.
        r = spark.sql(f"""CALL lake.system.rewrite_data_files(
              table => '{t}', strategy => 'sort',
              sort_order => 'event_date ASC NULLS LAST, category ASC NULLS LAST, event_type ASC NULLS LAST',
              where => "{col} >= TIMESTAMP '{since} 00:00:00'",
              options => map('rewrite-all', 'true',
                             'target-file-size-bytes', '{128 * 1024 * 1024}'))""") \
            if name == "events" else spark.sql(f"""CALL lake.system.rewrite_data_files(
              table => '{t}', where => "{col} >= TIMESTAMP '{since} 00:00:00'",
              options => map('rewrite-all', 'true'))""")
        out[name] = {"since": str(since), **r.first().asDict()}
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
        COMMENT 'One row per day and category: the table for "last 90 days by day and category".'""")
    t = s.table("daily_category_activity")
    if spark.sql(f"SELECT count(*) FROM {t}.snapshots").first()[0] == 0:
        spark.table(t).limit(0).writeTo(t).append()
    return out


# --------------------------------------------------------------------- M002
def m002_correction_reason(spark: SparkSession, s: Settings, run_id: str) -> dict:
    t = s.table("order_lines")
    cols = {f.name for f in spark.table(t).schema.fields}
    if "correction_reason" not in cols:
        spark.sql(f"""ALTER TABLE {t} ADD COLUMNS (
            correction_reason    STRING COMMENT 'Why Finance corrected this line (NULL = never corrected)',
            correction_raised_on DATE   COMMENT 'Date on Finance''s correction list',
            corrected_in_run     STRING COMMENT 'Pipeline run that applied the correction')""")
    fc = s.table("finance_corrections")
    applied = spark.table(fc).filter("outcome = 'applied'")
    n = applied.count()
    if n == 0:
        return {"backfilled_lines": 0}
    spark.sql(f"ALTER TABLE {t} CREATE OR REPLACE BRANCH {STAGING_BRANCH}")
    applied.select("order_id", "line_no", "reason", "raised_on",
                   "correct_discount_ghs", "ingest_run_id").createOrReplaceTempView("kk_m002")
    spark.sql(f"""
        MERGE INTO {t}.branch_{STAGING_BRANCH} l
        USING kk_m002 c ON l.order_id = c.order_id AND l.line_no = c.line_no
        WHEN MATCHED AND l.discount_ghs = c.correct_discount_ghs THEN UPDATE SET
          l.correction_reason = c.reason,
          l.correction_raised_on = c.raised_on,
          l.corrected_in_run = c.ingest_run_id""")
    snap = _publish(spark, t)
    summary = spark.sql(f"SELECT summary FROM {t}.snapshots WHERE snapshot_id = {snap}") \
                   .first()[0]
    return {"backfilled_lines": n, "snapshot": snap,
            "data_files_rewritten": summary.get("deleted-data-files"),
            "data_files_added": summary.get("added-data-files"),
            "total_data_files": summary.get("total-data-files")}


MIGRATIONS = [
    Migration("M001", "Adwoa: last-90-days layout (daily partitions for new data) "
                      "and daily_category_activity mart", m001_recent_daily_layout),
    Migration("M002", "Finance: every corrected line records why", m002_correction_reason),
]


def applied(spark: SparkSession, s: Settings) -> set[str]:
    t = _ensure_log(spark, s)
    return {r[0] for r in spark.table(t).select("id").collect()}


def pending(spark: SparkSession, s: Settings) -> list[Migration]:
    done = applied(spark, s)
    return [m for m in MIGRATIONS if m.id not in done]


def apply_pending(spark: SparkSession, s: Settings, run_id: str) -> list[dict]:
    import json
    t = _ensure_log(spark, s)
    results = []
    for m in pending(spark, s):
        print(f"  applying {m.id}: {m.description}", flush=True)
        details = m.apply(spark, s, run_id)
        spark.createDataFrame(
            [(m.id, m.description, dt.datetime.now(dt.timezone.utc).replace(tzinfo=None),
              run_id, json.dumps(details, default=str))],
            "id string, description string, applied_at timestamp, run_id string, details string"
        ).writeTo(t).append()
        results.append({"id": m.id, **details})
        print(f"  {m.id} done: {details}", flush=True)
    return results
