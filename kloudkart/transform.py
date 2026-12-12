"""Cleaning rules: raw exports -> curated rows.

Pure DataFrame-in, DataFrame-out functions built only from Spark's built-in
functions (no Python UDFs on the hot path), so they run inside the JVM and are
unit-tested on a handful of synthetic rows (tests/).

Each rule cites the data finding that motivates it (data_findings.md, F-xx).
"""

from __future__ import annotations

import datetime as dt

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from . import config as C
from .schemas import Contract

# One event vocabulary for both platforms (F-01). Anything else is quarantined.
EVENT_TYPE_MAP = {
    "legacy": {"page_view": "view", "search": "search", "cart_add": "cart_add",
               "wishlist": "wishlist", "purchase": "purchase"},
    "platform": {"view": "view", "search": "search", "add_to_cart": "cart_add",
                 "wishlist": "wishlist", "purchase": "purchase"},
}
ORDER_STATUSES = ("delivered", "cancelled", "returned", "pending")
CHANNELS = ("web", "app", "whatsapp")


def _map(d: dict[str, str]) -> Column:
    return F.create_map(*[F.lit(x) for kv in d.items() for x in kv])


def relative_source(path: Column) -> Column:
    """'clickstream/ingest_date=2025-11-03/part-00000.parquet': the raw file
    relative to the export root. Half the bytes of the absolute URI on every
    one of ~100 M rows (which all travel through the write shuffle), and the
    same value whichever machine or folder the history is mounted on."""
    return F.regexp_extract(path, r"((?:clickstream|orders)/[^/]+(?:/month=\d{2})?/[^/]+)$", 1)


def relative_path(path: str) -> str:
    """Python twin of relative_source, for the driver-side file list."""
    import re
    m = re.search(r"((?:clickstream|orders)/[^/]+(?:/month=\d{2})?/[^/]+)$", path)
    return m.group(1) if m else path


def _arrival_partition(path: Column) -> Column:
    """'2025-11-03' for ingest_date=2025-11-03, '2025-03' for year=2025/month=03."""
    day = F.regexp_extract(path, r"ingest_date=(\d{4}-\d{2}-\d{2})", 1)
    ym = F.concat_ws("-", F.regexp_extract(path, r"year=(\d{4})", 1),
                     F.regexp_extract(path, r"month=(\d{2})", 1))
    return F.when(day != "", day).otherwise(ym)


def _arrival_upper_bound(partition: Column) -> Column:
    """Latest moment a row in this arrival folder can have happened (exclusive)."""
    is_day = F.length(partition) == 10
    day_end = F.date_add(F.to_date(partition), 1)
    month_end = F.add_months(F.to_date(F.concat(partition, F.lit("-01"))), 1)
    return F.when(is_day, day_end).otherwise(month_end).cast("timestamp")


# ================================================================== events
def file_attributes(spark: SparkSession, paths: list[tuple[str, str]]) -> DataFrame:
    """One row per raw file: its URI as Spark reports it, its path relative to
    the export root, its arrival folder and its arrival-order number.

    Joined (broadcast) to every row on `_metadata.file_path`, so each of ~100 M
    rows gets its lineage columns from a hash lookup instead of four regular
    expressions over a 70-character path (measured: runtime_report.md, T-3).
    file_seq numbers files in arrival order (arrival folder, then file name),
    the order de-duplication uses to pick the copy to keep.
    """
    rows = sorted((part, relative_path(p), p) for p, part in paths)
    return spark.createDataFrame(
        [("file:" + p if not p.startswith("file:") else p, rel, part, i)
         for i, (part, rel, p) in enumerate(rows)],
        "_file_uri string, source_file string, arrival_partition string, file_seq int")


def read_clickstream(spark: SparkSession, contract: Contract, files: list[str],
                     attrs: DataFrame | None = None) -> DataFrame:
    """Read one contract version with its explicit schema and map it to the
    unified (pre-validation) shape. Legacy and platform differ in timestamp
    type, price unit, anonymous-customer marker and event names (F-01, F-02).

    `attrs` (file_attributes) supplies lineage per file; without it (unit
    tests, ad-hoc use) the same values are derived from the path per row."""
    raw = spark.read.schema(contract.spark).parquet(*files)
    if attrs is not None:
        raw = raw.join(F.broadcast(attrs), F.col("_metadata.file_path") == F.col("_file_uri"),
                       "left").drop("_file_uri")
    else:
        raw = (raw.withColumn("source_file", relative_source(F.col("_metadata.file_path")))
                  .withColumn("arrival_partition", _arrival_partition(F.col("source_file")))
                  .withColumn("file_seq", F.lit(None).cast("int")))
    if contract.version == "legacy":
        price = F.round(F.col("price_ghs"), 2).cast("decimal(12,2)")
        customer = F.col("customer_id")                       # NULL = anonymous
        app_version = F.lit(None).cast("string")
    else:
        price = (F.col("price_pesewas").cast("decimal(18,0)") / 100).cast("decimal(12,2)")
        customer = F.when(F.col("customer_id") != 0, F.col("customer_id"))   # 0 = anonymous
        app_version = F.col("app_version")
    return raw.select(
        F.col("event_id"),
        # Legacy timestamps are naive local time; Ghana is UTC+0 all year, and
        # the session time zone is UTC, so the cast is exact (F-06, a decoy).
        F.col("event_ts").cast("timestamp").alias("event_ts"),
        _map(EVENT_TYPE_MAP[contract.version])[F.col("event_type")].alias("event_type"),
        F.col("session_id"),
        customer.alias("customer_id"),
        F.col("product_id"),
        price.alias("price_ghs"),
        F.col("device"), F.col("city"), F.col("referrer"), F.col("order_id"),
        app_version.alias("app_version"),
        F.lit(contract.version).alias("source_system"),
        F.col("event_type").alias("source_event_type"),
        F.col("arrival_partition"),
        F.col("source_file"),
        F.col("file_seq"),
    )


def event_reject_reason(df: DataFrame, products: DataFrame) -> DataFrame:
    """Adds `category` (from the catalogue) and `reject_reason` (NULL = keep).

    The first failing rule wins. Rules are cheap row-level predicates, so this
    runs fused into the scan; the catalogue join is a broadcast.
    """
    cat = F.broadcast(products.select("product_id", F.col("category").alias("_cat"),
                                      F.lit(True).alias("_known")))
    j = df.join(cat, "product_id", "left")
    reason = (
        F.when(F.col("arrival_partition").isNull(), "unknown_source_file")
        .when(F.col("event_id").isNull(), "missing_event_id")
        .when(F.col("event_ts").isNull(), "missing_event_ts")
        .when(F.col("event_type").isNull(), "unknown_event_type")
        # Sessions that began just before midnight on 30 Sep 2024 have views
        # dated that evening (F-12): real, kept. Anything earlier is not.
        .when(F.col("event_ts") < F.lit(C.EARLIEST_PLAUSIBLE).cast("timestamp"), "before_history")
        .when(F.col("event_ts") >= _arrival_upper_bound(F.col("arrival_partition")),
              "event_after_its_arrival")
        .when((F.col("event_type") != "search") & F.col("product_id").isNull(), "missing_product")
        .when(F.col("product_id").isNotNull() & F.col("_known").isNull(), "unknown_product")
        .when((F.col("event_type") == "purchase") & F.col("order_id").isNull(),
              "purchase_without_order")
        .when(F.col("price_ghs") < 0, "negative_price")
    )
    return j.withColumn("category", F.col("_cat")).withColumn("reject_reason", reason) \
            .drop("_cat", "_known")


_EVENT_PAYLOAD = ("event_ts", "event_type", "session_id", "customer_id", "product_id",
                  "price_ghs", "device", "city", "referrer", "order_id")


def dedupe_events(df: DataFrame) -> DataFrame:
    """One row per event_id (F-04: the platform re-sent three days of events).

    The copy that arrived first is kept, deterministically (arrival folder,
    then file name), so a single-month reprocess picks exactly the same row as
    a full rebuild. `copies_received` records how many copies arrived, which
    is what the reconciliation counts as removed duplicates.

    Two copies with the same event_id but different content would mean the id
    is not a reliable key. That is never resolved silently: raise_error stops
    the job and names the event.
    """
    w = Window.partitionBy("event_id")
    w_ord = w.orderBy("arrival_partition", "source_file")
    h = F.xxhash64(*_EVENT_PAYLOAD)
    return (df
            .withColumn("_h", h)
            .withColumn("copies_received", F.count(F.lit(1)).over(w).cast("int"))
            .withColumn("_conflict", F.min("_h").over(w) != F.max("_h").over(w))
            .withColumn("_rn", F.row_number().over(w_ord))
            # The guard sits inside the filter so the optimiser cannot prune it.
            .filter((F.col("_rn") == 1) & F.when(F.col("_conflict"), F.raise_error(F.concat(
                F.lit("conflicting duplicate: event_id "), F.col("event_id"),
                F.lit(" arrived more than once with different content"))))
                .otherwise(F.lit(True)))
            .drop("_h", "_rn", "_conflict"))


def find_duplicates(valid: DataFrame) -> DataFrame:
    """Event ids that arrived more than once, the copy to keep, and how many came.

    A narrow aggregate: only event_id, a payload hash and a file number cross
    the shuffle (~30 bytes per row instead of the ~100 of a full event), and
    every aggregate is fixed-width, so Spark uses an in-memory hash aggregate
    with map-side combining instead of sorting 100 M full rows. The result
    holds only the duplicated ids (~430 k), small enough to broadcast.
    Conflicting copies stop the job exactly as in dedupe_events.
    """
    h = F.xxhash64(*_EVENT_PAYLOAD)
    agg = (valid.select("event_id", h.alias("_h"), "file_seq")
           .groupBy("event_id")
           .agg(F.count(F.lit(1)).cast("int").alias("copies_received"),
                F.min("_h").alias("_h1"), F.max("_h").alias("_h2"),
                F.min("file_seq").alias("keep_seq"))
           .filter("copies_received > 1"))
    return (agg.filter(F.when(F.col("_h1") != F.col("_h2"), F.raise_error(F.concat(
                F.lit("conflicting duplicate: event_id "), F.col("event_id"),
                F.lit(" arrived more than once with different content"))))
                .otherwise(F.lit(True)))
            .select("event_id", "keep_seq", "copies_received"))


def scan_event_keys(checked: DataFrame, in_scope: Column) -> DataFrame:
    """One pass over the raw events for both row accounting and duplicates.

    One row per accounting group (_acct = 1) and per duplicated id (_acct = 0):
      accounting  rows per (period_month, reject_reason): every raw row, to be
                  checked against the Parquet footers and reconciled;
      duplicates  as find_duplicates: in-scope valid event ids seen more than
                  once, the copy to keep, the number of copies.

    Both come out of a single aggregate with two grouping sets, so the raw
    files are decoded once instead of twice (the dominant cost of a rebuild;
    runtime_report.md). Spark expands each narrow row into the two sets before
    the map-side aggregate; the accounting set collapses to a few hundred rows
    per task, so the shuffle stays the size of the duplicate scan alone.
    The result is small (~430 k duplicate ids + accounting rows): callers
    should checkpoint it once and split it.
    """
    h = F.xxhash64(*_EVENT_PAYLOAD)
    key = F.when(F.col("reject_reason").isNull() & in_scope, F.col("event_id"))
    narrow = checked.select(key.alias("k_id"), h.alias("_h"), "file_seq",
                            "period_month", "reject_reason")
    agg = (narrow.groupingSets([["k_id"], ["period_month", "reject_reason"]],
                               "k_id", "period_month", "reject_reason")
           .agg(F.grouping("k_id").alias("_acct"),
                F.count(F.lit(1)).alias("n"),
                F.min("_h").alias("_h1"), F.max("_h").alias("_h2"),
                F.min("file_seq").alias("keep_seq"))
           .filter((F.col("_acct") == 1) | (F.col("k_id").isNotNull() & (F.col("n") > 1))))
    # A duplicate whose copies differ stops the job (see find_duplicates).
    agg = agg.filter(F.when((F.col("_acct") == 0) & (F.col("_h1") != F.col("_h2")),
                            F.raise_error(F.concat(
                                F.lit("conflicting duplicate: event_id "), F.col("k_id"),
                                F.lit(" arrived more than once with different content"))))
                     .otherwise(F.lit(True)))
    return agg


def split_event_keys(scanned: DataFrame) -> tuple[list, DataFrame]:
    """(accounting rows as dicts, duplicates frame) from scan_event_keys' output."""
    acct = [{"period_month": r["period_month"], "reject_reason": r["reject_reason"],
             "count": r["n"]}
            for r in scanned.filter("_acct = 1").collect()]
    dups = scanned.filter("_acct = 0").select(
        F.col("k_id").alias("event_id"), "keep_seq",
        F.col("n").cast("int").alias("copies_received"))
    return acct, dups


def dedupe_events_keyed(valid: DataFrame, dups: DataFrame) -> DataFrame:
    """Keep every event that arrived once, and the first-arriving copy of the rest."""
    j = valid.join(F.broadcast(dups), "event_id", "left")
    return (j.filter(F.col("keep_seq").isNull() | (F.col("file_seq") == F.col("keep_seq")))
             .withColumn("copies_received", F.coalesce("copies_received", F.lit(1)))
             .drop("keep_seq"))


def finalise_events(df: DataFrame, run_id: str) -> DataFrame:
    """Select the curated column order (must match tables.py)."""
    return df.select(
        "event_id", "event_ts", F.to_date("event_ts").alias("event_date"), "event_type",
        "session_id", "customer_id", "product_id", "category", "price_ghs",
        "device", "city", "referrer", "order_id", "app_version",
        "source_system", "source_event_type", "arrival_partition", "source_file",
        "copies_received", F.lit(run_id).alias("ingest_run_id"),
    )


# ================================================================== orders
def read_orders(spark: SparkSession, contract: Contract, files: list[str]) -> DataFrame:
    raw = (spark.read.schema(contract.spark).parquet(*files)
           .withColumn("source_file", relative_source(F.col("_metadata.file_path"))))
    if contract.version == "legacy":
        customer = F.col("customer_id").cast("bigint")
        customer_ok = F.col("customer_id").isNotNull()
    else:
        # Platform exports write the same numeric id as text: C + 7 digits (F-05).
        digits = F.regexp_extract(F.col("customer_id"), r"^C(\d{7})$", 1)
        customer = F.when(digits != "", digits.cast("bigint"))
        customer_ok = digits != ""
    recorded = F.col("order_ts").cast("timestamp")
    # Gateway clock skew (F-03): app orders in the affected period are one hour
    # ahead. The test uses the corrected local day so both edges are exact.
    skewed = ((F.col("channel") == C.GATEWAY_SKEW_CHANNEL)
              & F.to_date(recorded - F.expr(f"INTERVAL {C.GATEWAY_SKEW_SECONDS} SECONDS"))
              .between(F.lit(C.GATEWAY_SKEW_FROM), F.lit(C.GATEWAY_SKEW_UNTIL)))
    corr = F.when(skewed, F.lit(-C.GATEWAY_SKEW_SECONDS)).otherwise(F.lit(0))
    return raw.select(
        "order_id", "line_no",
        (recorded + F.make_dt_interval(secs=corr)).alias("order_ts"),
        recorded.alias("order_ts_recorded"),
        corr.cast("int").alias("ts_correction_seconds"),
        customer.alias("customer_id"),
        customer_ok.alias("_customer_ok"),
        "product_id", "quantity", "unit_price_ghs", "discount_ghs", "promo_code",
        "channel", "city", "status",
        F.col("exported_at").cast("timestamp").alias("exported_at"),
        F.lit(contract.version).alias("source_system"),
        "source_file",
    )


def resolve_skew_boundary(orders: DataFrame, purchases: DataFrame) -> DataFrame:
    """Settle the one hour the clock rule cannot (F-03).

    An app order recorded between 00:00 and 01:00 on the day after the defect
    ended is either a late-evening order from the last affected day (recorded
    an hour ahead) or a just-after-midnight order from the first fixed day
    (recorded correctly). The order export alone cannot tell them apart; the
    order's own purchase events can: they precede the real order time by
    5-60 seconds. Only these few orders (35 in the full history) are looked
    up; everything else keeps the rule-based correction.
    """
    lo = dt.datetime.combine(C.GATEWAY_SKEW_UNTIL + dt.timedelta(days=1), dt.time())
    hi = lo + dt.timedelta(seconds=C.GATEWAY_SKEW_SECONDS)
    amb = ((F.col("channel") == C.GATEWAY_SKEW_CHANNEL)
           & (F.col("order_ts_recorded") >= F.lit(lo)) & (F.col("order_ts_recorded") < F.lit(hi)))
    last_buy = (purchases
                .filter((F.col("event_ts") >= F.lit(lo - dt.timedelta(hours=2)))
                        & (F.col("event_ts") < F.lit(hi)))
                .groupBy("order_id").agg(F.max("event_ts").alias("_last_buy")))
    j = orders.join(F.broadcast(last_buy), "order_id", "left")
    recorded_ok = amb & (F.unix_timestamp("order_ts_recorded")
                         - F.unix_timestamp("_last_buy")).between(0, 120)
    return (j.withColumn("order_ts", F.when(recorded_ok, F.col("order_ts_recorded"))
                         .otherwise(F.col("order_ts")))
             .withColumn("ts_correction_seconds", F.when(recorded_ok, F.lit(0))
                         .otherwise(F.col("ts_correction_seconds")))
             .drop("_last_buy"))


def order_reject_reason(df: DataFrame, products: DataFrame) -> DataFrame:
    cat = F.broadcast(products.select("product_id", F.col("category").alias("_cat"),
                                      F.lit(True).alias("_known")))
    j = df.join(cat, "product_id", "left")
    gross = F.col("quantity") * F.col("unit_price_ghs")
    reason = (
        F.when(F.col("order_id").isNull() | F.col("line_no").isNull(), "missing_key")
        .when(F.col("order_ts_recorded").isNull(), "missing_order_ts")
        .when(~F.col("_customer_ok"), "bad_customer_id")
        .when(F.col("_known").isNull(), "unknown_product")
        .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "non_positive_quantity")
        .when(F.col("unit_price_ghs").isNull() | (F.col("unit_price_ghs") < 0), "bad_unit_price")
        .when(F.col("discount_ghs").isNull() | (F.col("discount_ghs") < 0), "bad_discount")
        .when(F.col("discount_ghs") > gross, "discount_exceeds_gross")
        .when(~F.col("status").isin(*ORDER_STATUSES), "unknown_status")
        .when(~F.col("channel").isin(*CHANNELS), "unknown_channel")
        .when(F.col("order_ts") < F.lit(C.EARLIEST_PLAUSIBLE).cast("timestamp"), "before_history")
        .when(F.col("order_ts") > F.col("exported_at"), "order_after_its_export")
    )
    return j.withColumn("category", F.col("_cat")).withColumn("reject_reason", reason) \
            .drop("_cat", "_known", "_customer_ok")


def dedupe_order_lines(df: DataFrame) -> DataFrame:
    """One row per (order_id, line_no): the most recent export wins (F-08).

    November 2025 was exported twice; the second export carries final
    statuses for lines the first still showed as pending. Keeping both would
    double-count Black Friday 2025.
    """
    w = Window.partitionBy("order_id", "line_no")
    w_ord = w.orderBy(F.col("exported_at").desc(), F.col("source_file").desc())
    return (df
            .withColumn("export_copies", F.count(F.lit(1)).over(w).cast("int"))
            .withColumn("_rn", F.row_number().over(w_ord))
            .filter(F.col("_rn") == 1)
            .drop("_rn"))


def finalise_order_lines(df: DataFrame, run_id: str) -> DataFrame:
    gross = (F.col("quantity") * F.col("unit_price_ghs")).cast("decimal(14,2)")
    return df.select(
        "order_id", "line_no", "order_ts", F.to_date("order_ts").alias("order_date"),
        "order_ts_recorded", "ts_correction_seconds", "customer_id", "product_id",
        "category", "quantity", "unit_price_ghs",
        gross.alias("gross_ghs"),
        F.col("discount_ghs"),
        F.col("discount_ghs").alias("discount_ghs_exported"),
        (gross - F.col("discount_ghs")).cast("decimal(14,2)").alias("net_ghs"),
        "promo_code", "channel", "city", "status",
        (F.col("status") != "pending").alias("status_is_final"),
        "exported_at", "export_copies", "source_system", "source_file",
        F.lit(run_id).alias("ingest_run_id"),
        # M002 (Finance: every corrected line says why). NULL here; the
        # corrections MERGE fills them for the lines it corrects.
        F.lit(None).cast("string").alias("correction_reason"),
        F.lit(None).cast("date").alias("correction_raised_on"),
        F.lit(None).cast("string").alias("corrected_in_run"),
    )


# ============================================================== reference
def parse_promotions(raw: DataFrame) -> DataFrame:
    """Promotion calendar. Times are local (= UTC); end is exclusive."""
    ts = lambda c: F.to_timestamp(F.col(c), "yyyy-MM-dd HH:mm")  # noqa: E731
    starts, ends = ts("starts_at_local"), ts("ends_at_local")
    hours = (F.unix_timestamp(ends) - F.unix_timestamp(starts)) / 3600
    return raw.select(
        "promo_code", "promo_name", "category",
        F.col("hero_product_id").cast("int").alias("hero_product_id"),
        F.col("discount_pct").cast("int").alias("discount_pct"),
        starts.alias("starts_at"), ends.alias("ends_at"),
        F.when(hours <= 4, "flash").otherwise("day").alias("kind"),
    )


# ================================================================== months
def month_bounds(month: str) -> tuple[dt.datetime, dt.datetime]:
    y, m = (int(x) for x in month.split("-"))
    start = dt.datetime(y, m, 1)
    end = dt.datetime(y + (m == 12), m % 12 + 1, 1)
    return start, end


def arrival_window(month: str) -> tuple[str, str, set[str]]:
    """Arrival partitions that can hold events of `month`.

    Returns (first_day, last_day) for daily platform folders and the set of
    legacy yyyy-MM folders.
    """
    start, end = month_bounds(month)
    last = (end + dt.timedelta(days=C.ARRIVAL_LATENESS_DAYS)).date()
    legacy = {start.strftime("%Y-%m"), (end - dt.timedelta(days=1)).strftime("%Y-%m"),
              last.strftime("%Y-%m")}
    return start.date().isoformat(), last.isoformat(), legacy


def all_months() -> list[str]:
    out, d = [], C.HISTORY_START.replace(day=1)
    while d <= C.HISTORY_END:
        out.append(d.strftime("%Y-%m"))
        d = dt.date(d.year + (d.month == 12), d.month % 12 + 1, 1)
    return out
