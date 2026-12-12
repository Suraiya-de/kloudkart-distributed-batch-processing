"""DDL for every Iceberg table the pipeline owns (schema version 1).

Tables are created once and then only ever *evolved* (jobs/migrate.py), never
dropped and recreated: a rebuild overwrites rows, it does not replace the
table, so the partition spec, sort order, properties, tags and the whole
snapshot history survive every run. That is what lets an auditor time-travel
to the figures before Finance's corrections, and what lets the mid-project
requirement changes land without rewriting two years of data.

Layout choices are argued in decisions/ADR-002-curated-table-layout.md.
"""

from __future__ import annotations

from pyspark.sql import SparkSession

from .config import Settings

# Shared by every curated table. Rationale in ADR-002.
COMMON_PROPS = {
    "format-version": "2",
    "write.parquet.compression-codec": "zstd",
    "write.parquet.compression-level": "3",
    "write.target-file-size-bytes": str(128 * 1024 * 1024),
    "write.distribution-mode": "hash",
    # Readers (Adwoa, Module 5B) prefer whole rewritten files to delete files.
    "write.delete.mode": "copy-on-write",
    "write.update.mode": "copy-on-write",
    "write.merge.mode": "copy-on-write",
    # Every write goes to the staging branch first and is published by a
    # fast-forward of main (write-audit-publish). See ADR-003 and the runbook.
    "write.wap.enabled": "true",
    # Keep metadata files bounded; old snapshots are expired by maintenance.
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "100",
    "write.metadata.metrics.default": "truncate(16)",
    "history.expire.min-snapshots-to-keep": "10",
}


def _props(extra: dict[str, str] | None = None) -> str:
    p = {**COMMON_PROPS, **(extra or {})}
    return ",\n  ".join(f"'{k}' = '{v}'" for k, v in p.items())


def ddl(s: Settings) -> list[str]:
    """CREATE statements, idempotent (IF NOT EXISTS)."""
    return [
        f"CREATE NAMESPACE IF NOT EXISTS {s.curated_ns}",
        f"CREATE NAMESPACE IF NOT EXISTS {s.marts_ns}",
        f"CREATE NAMESPACE IF NOT EXISTS {s.audit_ns}",

        # ------------------------------------------------------- curated
        f"""
        CREATE TABLE IF NOT EXISTS {s.table('events')} (
          event_id          STRING    NOT NULL COMMENT 'Exporter event id; unique after de-duplication',
          event_ts          TIMESTAMP NOT NULL COMMENT 'When the shopper acted, UTC (= Ghana local time)',
          event_date        DATE      NOT NULL COMMENT 'event_ts as a calendar date, for simple day filters',
          event_type        STRING    NOT NULL COMMENT 'view | search | cart_add | wishlist | purchase (one vocabulary across both platforms)',
          session_id        STRING             COMMENT 'Storefront session id as exported (prefix differs by platform)',
          customer_id       BIGINT             COMMENT 'Numeric customer id; NULL for anonymous shoppers on both platforms',
          product_id        INT                COMMENT 'NULL for searches',
          category          STRING             COMMENT 'Catalogue category of product_id; NULL for searches',
          price_ghs         DECIMAL(12,2)      COMMENT 'Price shown to the shopper, cedis (promo price during a promotion)',
          device            STRING,
          city              STRING,
          referrer          STRING,
          order_id          STRING             COMMENT 'Set on purchase events only; joins to order_lines.order_id',
          app_version       STRING             COMMENT 'New platform only',
          source_system     STRING    NOT NULL COMMENT 'legacy | platform',
          source_event_type STRING    NOT NULL COMMENT 'Event name exactly as exported, kept for audit',
          arrival_partition STRING    NOT NULL COMMENT 'Raw folder the row arrived in (ingest day or legacy month)',
          source_file       STRING    NOT NULL COMMENT 'Raw file of the copy that was kept (the first to arrive)',
          copies_received   INT       NOT NULL COMMENT 'How many copies of this event the exports contained (2 = re-sent)',
          ingest_run_id     STRING    NOT NULL
        )
        USING iceberg
        PARTITIONED BY (months(event_ts))
        TBLPROPERTIES (
          {_props({'write.parquet.row-group-size-bytes': str(32 * 1024 * 1024)})}
        )
        COMMENT 'Every storefront event, both platforms, de-duplicated, one vocabulary. Grain: one row per event.'
        """,
        # events: hash-clustered by partition, no sort within files (measured
        # in ADR-002: the sort cost 43 % of write time and bought no pruning).

        f"""
        CREATE TABLE IF NOT EXISTS {s.table('order_lines')} (
          order_id              STRING        NOT NULL,
          line_no               INT           NOT NULL,
          order_ts              TIMESTAMP     NOT NULL COMMENT 'When the order was placed, UTC, gateway clock skew removed',
          order_date            DATE          NOT NULL,
          order_ts_recorded     TIMESTAMP     NOT NULL COMMENT 'order_ts exactly as exported',
          ts_correction_seconds INT           NOT NULL COMMENT 'order_ts - order_ts_recorded, seconds (0 or -3600)',
          customer_id           BIGINT        NOT NULL COMMENT 'Numeric id on both systems (platform C0001234 -> 1234)',
          product_id            INT           NOT NULL,
          category              STRING                 COMMENT 'Catalogue category of product_id',
          quantity              INT           NOT NULL,
          unit_price_ghs        DECIMAL(12,2) NOT NULL,
          gross_ghs             DECIMAL(14,2) NOT NULL COMMENT 'quantity x unit_price_ghs',
          discount_ghs          DECIMAL(12,2) NOT NULL COMMENT 'Discount after Finance corrections',
          discount_ghs_exported DECIMAL(12,2) NOT NULL COMMENT 'Discount exactly as the order system exported it',
          net_ghs               DECIMAL(14,2) NOT NULL COMMENT 'gross_ghs - discount_ghs: revenue net of discount',
          promo_code            STRING                 COMMENT 'FREEGIFT marks a zero-priced gift line',
          channel               STRING        NOT NULL COMMENT 'web | app | whatsapp',
          city                  STRING,
          status                STRING        NOT NULL COMMENT 'delivered | cancelled | returned | pending (latest export wins)',
          status_is_final       BOOLEAN       NOT NULL COMMENT 'false while the latest export still says pending',
          exported_at           TIMESTAMP     NOT NULL COMMENT 'Export the surviving copy came from',
          export_copies         INT           NOT NULL COMMENT 'How many exports contained this line (2 = re-exported)',
          source_system         STRING        NOT NULL COMMENT 'legacy | platform order-export format',
          source_file           STRING        NOT NULL,
          ingest_run_id         STRING        NOT NULL
        )
        USING iceberg
        PARTITIONED BY (months(order_ts))
        TBLPROPERTIES (
          {_props()}
        )
        COMMENT 'Every order line, de-duplicated across re-exports, Finance corrections applied. Grain: (order_id, line_no).'
        """,
        f"ALTER TABLE {s.table('order_lines')} WRITE DISTRIBUTED BY PARTITION "
        "LOCALLY ORDERED BY order_date, category",

        f"""
        CREATE TABLE IF NOT EXISTS {s.table('products')} (
          product_id     INT NOT NULL,
          product_name   STRING,
          category       STRING,
          subcategory    STRING,
          brand          STRING,
          list_price_ghs DECIMAL(12,2),
          launched_on    DATE,
          ingest_run_id  STRING NOT NULL
        ) USING iceberg
        TBLPROPERTIES ({_props()})
        COMMENT 'Product catalogue as exported (1,200 products).'
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {s.table('promotions')} (
          promo_code      STRING    NOT NULL,
          promo_name      STRING,
          category        STRING    NOT NULL COMMENT 'Catalogue category, or ALL for site-wide',
          hero_product_id INT,
          discount_pct    INT,
          starts_at       TIMESTAMP NOT NULL COMMENT 'Window start, UTC (= Ghana local)',
          ends_at         TIMESTAMP NOT NULL COMMENT 'Window end, exclusive',
          kind            STRING    NOT NULL COMMENT 'flash (2 h) | day (Black Friday)',
          ingest_run_id   STRING    NOT NULL
        ) USING iceberg
        TBLPROPERTIES ({_props()})
        COMMENT 'Marketing promotion calendar.'
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {s.table('finance_corrections')} (
          order_id             STRING,
          line_no              INT,
          correct_discount_ghs DECIMAL(12,2),
          reason               STRING,
          raised_on            DATE,
          file_row             INT     NOT NULL COMMENT 'Line number in finance_corrections.csv (header = 1)',
          outcome              STRING  NOT NULL COMMENT 'applied | duplicate_in_file | no_matching_order_line | conflicting_amounts | invalid',
          discount_before      DECIMAL(12,2)    COMMENT 'Discount on the line before this correction',
          ingest_run_id        STRING  NOT NULL
        ) USING iceberg
        TBLPROPERTIES ({_props()})
        COMMENT 'Every row of Finance''s correction list and what became of it.'
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {s.table('quarantine')} (
          source        STRING NOT NULL COMMENT 'clickstream | orders | promotions | corrections',
          reason        STRING NOT NULL,
          period_month  STRING          COMMENT 'yyyy-MM the row belongs to, when known',
          record_json   STRING NOT NULL COMMENT 'The raw row, as JSON',
          source_file   STRING,
          ingest_run_id STRING NOT NULL
        ) USING iceberg
        PARTITIONED BY (source, period_month)
        TBLPROPERTIES ({_props()})
        COMMENT 'Raw rows that could not be curated, with the reason. Part of the reconciliation.'
        """,

        # -------------------------------------------------------- marts
        f"""
        CREATE TABLE IF NOT EXISTS {s.table('hourly_activity')} (
          hour_start        TIMESTAMP NOT NULL,
          category          STRING    NOT NULL COMMENT 'A catalogue category, or ALL (whole site)',
          views             BIGINT NOT NULL,
          searches          BIGINT NOT NULL COMMENT 'Searches have no product, so they appear under ALL only',
          cart_adds         BIGINT NOT NULL,
          wishlists         BIGINT NOT NULL,
          purchase_events   BIGINT NOT NULL,
          orders            BIGINT NOT NULL COMMENT 'Distinct non-cancelled orders with a line in scope',
          bulk_orders       BIGINT NOT NULL COMMENT 'Part of orders placed by bulk buyers (resellers)',
          order_lines       BIGINT NOT NULL COMMENT 'Non-cancelled lines',
          units             BIGINT NOT NULL COMMENT 'Units on delivered + pending lines',
          gross_ghs         DECIMAL(28,2) NOT NULL,
          discount_ghs      DECIMAL(28,2) NOT NULL,
          net_ghs           DECIMAL(28,2) NOT NULL COMMENT 'Revenue net of discount: delivered + pending lines',
          bulk_net_ghs      DECIMAL(28,2) NOT NULL COMMENT 'Part of net_ghs from bulk buyers',
          returned_net_ghs  DECIMAL(28,2) NOT NULL,
          cancelled_net_ghs DECIMAL(28,2) NOT NULL,
          pending_net_ghs   DECIMAL(28,2) NOT NULL COMMENT 'Part of net_ghs whose status was still pending',
          corrected_lines   BIGINT NOT NULL COMMENT 'Booked lines whose discount Finance corrected',
          ingest_run_id     STRING NOT NULL
        ) USING iceberg
        PARTITIONED BY (years(hour_start))
        TBLPROPERTIES ({_props()})
        COMMENT 'Storefront and order activity per hour and category. Source of promotion windows and baselines.'
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {s.table('promo_performance')} (
          promo_code                 STRING NOT NULL,
          promo_name                 STRING,
          category                   STRING NOT NULL COMMENT 'Category on promotion, or ALL',
          kind                       STRING NOT NULL COMMENT 'flash | day',
          discount_pct               INT,
          starts_at                  TIMESTAMP NOT NULL,
          ends_at                    TIMESTAMP NOT NULL,
          baseline_days              INT NOT NULL COMMENT 'Comparable ordinary days used (see promo_baseline_days)',
          views                      BIGINT, cart_adds BIGINT, purchase_events BIGINT,
          orders                     BIGINT, bulk_orders BIGINT, units BIGINT,
          gross_ghs                  DECIMAL(38,2), discount_ghs DECIMAL(38,2),
          net_ghs                    DECIMAL(38,2) COMMENT 'Revenue net of discount inside the window',
          retail_net_ghs             DECIMAL(38,2) COMMENT 'net_ghs without bulk buyers',
          base_views                 DOUBLE, base_cart_adds DOUBLE, base_purchase_events DOUBLE,
          base_orders                DOUBLE, base_gross_ghs DOUBLE, base_discount_ghs DOUBLE,
          base_net_ghs               DOUBLE, base_retail_net_ghs DOUBLE,
          views_lift                 DOUBLE COMMENT 'views / base_views - 1',
          orders_lift                DOUBLE,
          net_lift                   DOUBLE,
          retail_net_lift            DOUBLE COMMENT 'Lift without bulk buyers: the headline figure',
          incremental_net_ghs        DOUBLE COMMENT 'net_ghs - base_net_ghs',
          incremental_retail_net_ghs DOUBLE,
          retail_net_z               DOUBLE COMMENT 'Incremental retail net in baseline standard deviations',
          view_to_order              DOUBLE,
          base_view_to_order         DOUBLE,
          next_24h_net_ghs           DOUBLE COMMENT 'Net revenue in the 24 h after the window (pull-forward check)',
          base_next_24h_net_ghs      DOUBLE,
          pending_share              DOUBLE COMMENT 'Share of in-window net revenue whose status is still pending',
          corrections_applied        BIGINT COMMENT 'In-window lines whose discount Finance corrected',
          ingest_run_id              STRING NOT NULL
        ) USING iceberg
        TBLPROPERTIES ({_props()})
        COMMENT 'One row per promotion: in-window activity vs the same clock window on comparable ordinary days.'
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {s.table('promo_baseline_days')} (
          promo_code    STRING NOT NULL,
          baseline_date DATE   NOT NULL,
          ingest_run_id STRING NOT NULL
        ) USING iceberg
        TBLPROPERTIES ({_props()})
        COMMENT 'Which ordinary days each promotion was compared with (so the lift can be checked by hand).'
        """,

        # -------------------------------------------------------- audit
        f"""
        CREATE TABLE IF NOT EXISTS {s.table('source_files')} (
          path STRING NOT NULL, source STRING NOT NULL, contract STRING NOT NULL,
          num_rows BIGINT NOT NULL, size_bytes BIGINT NOT NULL, partition STRING NOT NULL,
          ingest_run_id STRING NOT NULL
        ) USING iceberg TBLPROPERTIES ('format-version' = '2')
        COMMENT 'Every raw file a run read, the contract it matched and its footer row count.'
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {s.table('reconciliation')} (
          ingest_run_id STRING NOT NULL, source STRING NOT NULL, period_month STRING NOT NULL,
          stage STRING NOT NULL COMMENT 'raw_rows | duplicate_* | quarantined_* | out_of_scope_* | curated_rows | unexplained',
          rows BIGINT NOT NULL
        ) USING iceberg TBLPROPERTIES ('format-version' = '2')
        COMMENT 'Row accounting per run: raw = curated + every explained removal; unexplained must be 0.'
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {s.table('dq_results')} (
          ingest_run_id STRING NOT NULL, check_name STRING NOT NULL, severity STRING NOT NULL,
          passed BOOLEAN NOT NULL, observed DOUBLE, threshold DOUBLE, detail STRING,
          checked_at TIMESTAMP NOT NULL
        ) USING iceberg TBLPROPERTIES ('format-version' = '2')
        COMMENT 'Data-quality gate results. A failed error-severity check blocks publication.'
        """,
        f"""
        CREATE TABLE IF NOT EXISTS {s.table('runs')} (
          ingest_run_id STRING NOT NULL, job STRING NOT NULL, args STRING, profile STRING,
          started_at TIMESTAMP NOT NULL, finished_at TIMESTAMP, status STRING NOT NULL,
          seconds DOUBLE, published_snapshots STRING, spark_app_id STRING, message STRING
        ) USING iceberg TBLPROPERTIES ('format-version' = '2')
        COMMENT 'One row per run start and one per run end (status running | succeeded | failed).'
        """,
    ]


CURATED_TABLES = ("events", "order_lines", "products", "promotions",
                  "finance_corrections", "quarantine")
MART_TABLES = ("hourly_activity", "promo_performance", "promo_baseline_days",
               "daily_category_activity")   # the last one is created by migration M001
PUBLISHED_TABLES = CURATED_TABLES + MART_TABLES


def ensure_tables(spark: SparkSession, s: Settings) -> None:
    for stmt in ddl(s):
        spark.sql(stmt)
    # A branch can only be created on a table that has a snapshot, so give
    # every new, empty table one (an empty append is a valid Iceberg commit).
    for name in PUBLISHED_TABLES:
        t = s.table(name)
        if not spark.catalog.tableExists(t):
            continue        # created by a migration (kloudkart/migrations.py)
        if spark.sql(f"SELECT count(*) FROM {t}.snapshots").first()[0] == 0:
            spark.table(t).limit(0).writeTo(t).append()
