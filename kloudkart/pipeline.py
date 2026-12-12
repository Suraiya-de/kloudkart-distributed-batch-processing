"""The curated build, shared by the full rebuild and the single-month reprocess.

One code path, two scopes:

* scope = None       every month; every raw file; tables overwritten whole.
* scope = "2025-11"  one month; only the arrival folders that can hold that
                     month's events; only that month's rows are replaced.

Because both scopes run the very same functions, "a single-month reprocess
gives the same result as a full rebuild" is a property of the design, and
jobs/verify_month.py checks it on real data.

Order of work inside a run (all writes go to the staging branch):

    1. discover + validate raw files (schema contracts)  -> audit.source_files
    2. reference tables (catalogue, promotion calendar)
    3. events        raw -> validate -> de-duplicate -> staging
    4. order lines   raw -> validate -> de-duplicate -> staging
    5. Finance corrections merged into order lines (tagged before/after)
    6. reconciliation + data-quality gate          (failure = no publish)
    7. marts (hourly activity, promotion performance)
    8. publish: fast-forward main on every table
"""

from __future__ import annotations

import datetime as dt
from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import config as C
from . import contracts, dq, marts, migrations, schemas
from . import transform as X
from .runtime import RunContext
from .tables import PUBLISHED_TABLES

CONTRACT_BY_KEY = {c.key: c for cs in schemas.CONTRACTS.values() for c in cs}


# ===================================================================== scope
def _scope_filter(col: str, scope: str | None):
    if scope is None:
        return F.lit(True)
    start, end = X.month_bounds(scope)
    return (F.col(col) >= F.lit(start)) & (F.col(col) < F.lit(end))


def _files_in_arrival_window(files: list[contracts.SourceFile], scope: str | None):
    if scope is None:
        return files
    first, last, legacy_months = X.arrival_window(scope)
    keep = []
    for f in files:
        if len(f.partition) == 10:                       # platform: one folder per day
            if first <= f.partition <= last:
                keep.append(f)
        elif f.partition in legacy_months:               # legacy: one folder per month
            keep.append(f)
    return keep


def _union(dfs: list[DataFrame]) -> DataFrame:
    return reduce(lambda a, b: a.unionByName(b), dfs)


# ================================================================ reference
def load_reference(spark: SparkSession, ctx: RunContext) -> tuple[DataFrame, DataFrame]:
    s = ctx.s
    contracts.check_parquet_schema(s.products_file, schemas.PRODUCTS_ARROW)
    contracts.check_csv_header(s.promotions_file, schemas.PROMOTIONS_CSV.fieldNames())
    products = spark.read.schema(schemas.PRODUCTS).parquet(str(s.products_file))
    promos_raw = (spark.read.schema(schemas.PROMOTIONS_CSV).option("header", True)
                  .option("mode", "FAILFAST").csv(str(s.promotions_file)))
    promos = X.parse_promotions(promos_raw)
    bad = promos.filter(F.col("starts_at").isNull() | F.col("ends_at").isNull()
                        | (F.col("ends_at") <= F.col("starts_at"))).count()
    if bad:
        raise dq.DataQualityFailure(f"{bad} promotion rows have unparseable or empty windows")
    run = F.lit(ctx.run_id)
    ctx.stage(products.withColumn("ingest_run_id", run), s.table("products")).overwrite(F.lit(True))
    ctx.stage(promos.withColumn("ingest_run_id", run), s.table("promotions")).overwrite(F.lit(True))
    return products, promos


# ================================================================== events
def build_events(spark: SparkSession, ctx: RunContext, files: list[contracts.SourceFile],
                 products: DataFrame, scope: str | None) -> None:
    """Raw clickstream -> curated events for the scope.

    Two passes over the raw files, each reading only the columns it needs:
      (a)+(b) one narrow aggregate with two grouping sets: row accounting per
          month and reject reason, and duplicate detection on keys only;
      (c) the curated write: one full-width shuffle, the one Iceberg needs to
          cluster rows by partition for the file layout (hash, not range: a
          range shuffle samples its input first, i.e. two more scans).
    The earlier design (window over full rows, `--conf spark.kk.dedupe=window`) is
    kept for the before/after measurement in runtime_report.md.
    """
    s = ctx.s
    files = _files_in_arrival_window(files, scope)
    ctx.facts["event_files_read"] = len(files)
    attrs = X.file_attributes(spark, [(f.path, f.partition) for f in files])
    raw = _union([X.read_clickstream(spark, CONTRACT_BY_KEY[k], contracts.files_for(files, k), attrs)
                  for k in ("clickstream/legacy", "clickstream/platform")
                  if contracts.files_for(files, k)])
    checked = X.event_reject_reason(raw, products).withColumn(
        "period_month",
        F.coalesce(F.date_format("event_ts", "yyyy-MM"), F.substring("arrival_partition", 1, 7)))
    scope_cond = F.lit(True) if scope is None else F.col("period_month") == scope
    in_scope = checked.filter(scope_cond)
    valid = in_scope.filter("reject_reason IS NULL")

    strategy = spark.conf.get("spark.kk.dedupe", "keyed")
    ctx.facts["dedupe_strategy"] = strategy
    if strategy == "window":
        # Earlier design, kept for the before/after rows in runtime_report.md:
        # a separate accounting scan, then a window over full rows.
        acct = [r.asDict() for r in
                checked.groupBy("period_month", "reject_reason").count().collect()]
        deduped = X.dedupe_events(valid)
    else:
        # (a)+(b) one scan: row accounting and duplicate keys together.
        # localCheckpoint materialises the small result once, so neither the
        # collect below nor the write's broadcast join re-reads the raw files.
        scanned = X.scan_event_keys(checked, scope_cond).localCheckpoint(eager=True)
        acct, dups = X.split_event_keys(scanned)
        ctx.facts["duplicated_event_ids"] = dups.count()
        deduped = X.dedupe_events_keyed(valid, dups)

    # Every row read is accounted for, before anything is written.
    unmatched = [r for r in acct if r["reject_reason"] == "unknown_source_file"]
    if unmatched:
        raise dq.DataQualityFailure(
            f"clickstream: {sum(r['count'] for r in unmatched):,} rows could not be matched to "
            "the validated file list (file URI format changed?). Nothing was written.")
    footer_rows = sum(f.num_rows for f in files)
    read_rows = sum(r["count"] for r in acct)
    if read_rows != footer_rows:
        raise dq.DataQualityFailure(
            f"clickstream: Spark read {read_rows:,} rows but the files' footers say "
            f"{footer_rows:,}. A reader is dropping or inventing rows.")
    ctx.facts["events_raw_rows_read"] = read_rows

    # (c) the curated write, replacing exactly the scope
    good = X.finalise_events(deduped, ctx.run_id)
    ctx.stage(good, s.table("events")) \
        .overwrite(_scope_filter("event_ts", scope))

    # rejected rows -> quarantine (scanned again only if there are any)
    rejected = [r for r in acct if r["reject_reason"] and (scope is None or r["period_month"] == scope)]
    _write_quarantine(ctx, "clickstream", in_scope.filter("reject_reason IS NOT NULL").drop("file_seq"),
                      scope, has_rows=bool(rejected))
    dq.record_reconciliation_counts(ctx, "clickstream", acct, scope)


# ================================================================== orders
def build_order_lines(spark: SparkSession, ctx: RunContext, files: list[contracts.SourceFile],
                      products: DataFrame, scope: str | None) -> None:
    """Order exports are small (one file per month); every export is read so a
    re-export of any month is always seen, then rows are scoped by the
    (corrected) order month."""
    s = ctx.s
    raw = _union([X.read_orders(spark, CONTRACT_BY_KEY[k], contracts.files_for(files, k))
                  for k in ("orders/legacy", "orders/platform") if contracts.files_for(files, k)])
    # Events are already on staging, so the boundary hour of the clock fix can
    # be settled from each order's own purchase events.
    purchases = spark.table(ctx.staging(s.table("events"))).filter("event_type = 'purchase'") \
                     .select("order_id", "event_ts")
    raw = X.resolve_skew_boundary(raw, purchases)
    checked = X.order_reject_reason(raw, products).withColumn(
        "period_month",
        F.coalesce(F.date_format("order_ts", "yyyy-MM"),
                   F.regexp_extract("source_file", r"export_date=(\d{4}-\d{2})", 1))).cache()
    in_scope = checked.filter(F.lit(True) if scope is None else F.col("period_month") == scope)
    good = X.finalise_order_lines(
        X.dedupe_order_lines(in_scope.filter("reject_reason IS NULL")), ctx.run_id)
    ctx.stage(good, s.table("order_lines")) \
        .overwrite(_scope_filter("order_ts", scope))

    acct = checked.groupBy("period_month", "reject_reason").count().collect()
    footer_rows = sum(f.num_rows for f in files)
    read_rows = sum(r["count"] for r in acct)
    if read_rows != footer_rows:
        raise dq.DataQualityFailure(
            f"orders: Spark read {read_rows:,} rows but footers say {footer_rows:,}.")
    ctx.facts["order_raw_rows_read"] = read_rows
    rejected = [r for r in acct if r["reject_reason"] and (scope is None or r["period_month"] == scope)]
    _write_quarantine(ctx, "orders", in_scope.filter("reject_reason IS NOT NULL"),
                      scope, has_rows=bool(rejected))
    dq.record_reconciliation_counts(ctx, "orders", acct, scope)
    checked.unpersist()


def _write_quarantine(ctx: RunContext, source: str, rejected: DataFrame,
                      scope: str | None, has_rows: bool) -> None:
    cond = F.col("source") == source
    if scope is not None:
        cond = cond & (F.col("period_month") == scope)
    payload = [c for c in rejected.columns if c not in ("reject_reason", "period_month",
                                                         "source_file")]
    rows = rejected.select(
        F.lit(source).alias("source"), F.col("reject_reason").alias("reason"),
        "period_month", F.to_json(F.struct(*payload)).alias("record_json"),
        "source_file", F.lit(ctx.run_id).alias("ingest_run_id"))
    if not has_rows:
        rows = rows.limit(0)   # still overwrite: clears rows a previous run quarantined
    ctx.stage(rows, ctx.s.table("quarantine")).overwrite(cond)


# ============================================================= corrections
def apply_corrections(spark: SparkSession, ctx: RunContext, scope: str | None) -> None:
    """Merge Finance's correction list into order_lines (staging).

    Every row of the list gets an outcome, and only `applied` rows change
    anything. The table is tagged before and after the merge so an auditor
    can time-travel between the two figures (ADR-003).
    """
    s = ctx.s
    contracts.check_csv_header(s.corrections_file, schemas.CORRECTIONS_CSV.fieldNames())
    lines_t = ctx.staging(s.table("order_lines"))
    raw = (spark.read.schema(schemas.CORRECTIONS_CSV).option("header", True)
           .option("mode", "FAILFAST").csv(str(s.corrections_file))
           .coalesce(1)   # one small file, one partition: ids follow file order
           .withColumn("file_row", (F.monotonically_increasing_id() + 2).cast("int")))
    lines = spark.table(lines_t).select(
        "order_id", "line_no", "order_ts", "gross_ghs",
        F.col("discount_ghs_exported").alias("discount_before"))
    classified = dq.classify_corrections(raw, lines).cache()
    ctx.stage(classified.select(
        "order_id", "line_no", "correct_discount_ghs", "reason", "raised_on", "file_row",
        "outcome", "discount_before", F.lit(ctx.run_id).alias("ingest_run_id"),
    ), s.table("finance_corrections")).overwrite(F.lit(True))

    outcomes = {r["outcome"]: r["count"] for r in classified.groupBy("outcome").count().collect()}
    ctx.facts["correction_outcomes"] = outcomes

    to_apply = classified.filter("outcome = 'applied'").filter(_scope_filter("order_ts", scope))
    n = to_apply.count()
    ctx.facts["corrections_applied_in_scope"] = n
    if n == 0:
        classified.unpersist()
        return
    before = ctx.staged_snapshot(s.table("order_lines"))
    # Materialise the (small) list: MERGE needs a deterministic source, and
    # the classification read the very table being merged into.
    cols = ["order_id", "line_no", "correct_discount_ghs", "reason", "raised_on"]
    spark.createDataFrame(to_apply.select(*cols).collect(), to_apply.select(*cols).schema) \
         .createOrReplaceTempView("kk_corrections_to_apply")
    spark.sql(f"""
        MERGE INTO {lines_t} t
        USING kk_corrections_to_apply c
        ON t.order_id = c.order_id AND t.line_no = c.line_no
        WHEN MATCHED THEN UPDATE SET
          t.discount_ghs = c.correct_discount_ghs,
          t.net_ghs = CAST(t.gross_ghs - c.correct_discount_ghs AS DECIMAL(14,2)),
          t.correction_reason = c.reason,
          t.correction_raised_on = c.raised_on,
          t.corrected_in_run = '{ctx.run_id}'
    """)
    after = ctx.staged_snapshot(s.table("order_lines"))
    raised = sorted({str(r["raised_on"]) for r in to_apply.select("raised_on").distinct().collect()})
    for day in raised:
        ctx.tag(s.table("order_lines"), f"finance-{day}-before", before)
        ctx.tag(s.table("order_lines"), f"finance-{day}-after", after)
    ctx.tag(s.table("order_lines"), "corrections-before", before)
    ctx.tag(s.table("order_lines"), "corrections-after", after)
    ctx.facts["corrections_snapshots"] = {"before": before, "after": after}
    classified.unpersist()


# ================================================================ the run
def run(spark: SparkSession, ctx: RunContext, scope: str | None) -> None:
    s = ctx.s

    with ctx.phase("schema_migrations"):
        # Tables and code move together: a build always runs against the
        # schema this code writes (no-op once every migration is applied).
        ctx.facts["migrations_applied"] = migrations.apply_pending(spark, s, ctx.run_id)

    with ctx.phase("discover_and_validate_sources"):
        ev_files = contracts.discover(s.clickstream_dir, "clickstream")
        or_files = contracts.discover(s.orders_dir, "orders")
        dq.record_source_files(spark, ctx, ev_files + or_files)
        ctx.facts["raw_files"] = {"clickstream": len(ev_files), "orders": len(or_files)}

    tables = [s.table(t) for t in PUBLISHED_TABLES]
    with ctx.phase("open_staging_branches"):
        ctx.open_staging(tables)

    with ctx.phase("reference"):
        products, _ = load_reference(spark, ctx)
        products = F.broadcast(spark.table(ctx.staging(s.table("products"))))

    with ctx.phase("events"):
        build_events(spark, ctx, ev_files, products, scope)

    with ctx.phase("order_lines"):
        build_order_lines(spark, ctx, or_files, products, scope)

    with ctx.phase("finance_corrections"):
        apply_corrections(spark, ctx, scope)

    with ctx.phase("reconcile_and_quality_gate"):
        dq.reconcile_curated(spark, ctx, scope)
        dq.run_checks(spark, ctx, scope)

    with ctx.phase("marts"):
        marts.build(spark, ctx, scope)

    with ctx.phase("publish"):
        ctx.publish(tables)


def scope_months(scope: str | None) -> list[str]:
    return X.all_months() if scope is None else [scope]


def today() -> dt.date:
    return dt.datetime.now(dt.timezone.utc).date()
