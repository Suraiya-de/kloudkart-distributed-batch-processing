"""Reconciliation and the data-quality gate.

Nana's rule: every raw row is accounted for, from the exports to the curated
tables, with the reason for every row that does not make it through. For each
source and month:

    raw_rows = curated_rows + duplicates_removed + quarantined_<reason>...

raw_rows is counted from the raw files in the same run (and checked against
the Parquet footers), curated_rows and duplicates_removed are read back from
the staging branch after the write. They are independent measurements, so
`unexplained` is a real check, not an identity. Any non-zero `unexplained`
or failed error-severity check stops the run before anything is published.
"""

from __future__ import annotations

import datetime as dt

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from . import config as C
from .contracts import SourceFile
from .runtime import DataQualityFailure, RunContext

__all__ = ["DataQualityFailure"]


# ============================================================ source ledger
def record_source_files(spark: SparkSession, ctx: RunContext, files: list[SourceFile]) -> None:
    rows = [(f.path, f.source, f.contract, f.num_rows, f.size_bytes, f.partition, ctx.run_id)
            for f in files]
    schema = "path string, source string, contract string, num_rows bigint, " \
             "size_bytes bigint, partition string, ingest_run_id string"
    spark.createDataFrame(rows, schema).writeTo(ctx.s.table("source_files")).append()


# =========================================================== reconciliation
def record_reconciliation_counts(ctx: RunContext, source: str, acct: list, scope: str | None):
    """Keep raw counts per month and reject reason until the curated side is known."""
    raw: dict[str, dict[str, int]] = {}
    out_of_scope = 0
    for r in acct:
        m, reason, n = r["period_month"], r["reject_reason"], r["count"]
        if scope is not None and m != scope:
            out_of_scope += n
            continue
        d = raw.setdefault(m, {"raw_rows": 0})
        d["raw_rows"] += n
        if reason:
            d[f"quarantined_{reason}"] = d.get(f"quarantined_{reason}", 0) + n
    ctx.facts.setdefault("reconciliation_raw", {})[source] = raw
    ctx.facts.setdefault("rows_read_for_other_months", {})[source] = out_of_scope


def _in_month(col: str, scope: str | None):
    """Scope predicate Iceberg can push down (prunes partitions and files);
    date_format(col) = 'YYYY-MM' could not, and scanned whole tables."""
    if scope is None:
        return F.lit(True)
    y, m = map(int, scope.split("-"))
    start = dt.datetime(y, m, 1)
    end = dt.datetime(y + (m == 12), m % 12 + 1, 1)
    return (F.col(col) >= F.lit(start)) & (F.col(col) < F.lit(end))


def reconcile_curated(spark: SparkSession, ctx: RunContext, scope: str | None) -> None:
    s = ctx.s
    ev = spark.table(ctx.staging(s.table("events"))).filter(_in_month("event_ts", scope))
    ol = spark.table(ctx.staging(s.table("order_lines"))).filter(_in_month("order_ts", scope))
    curated = {
        "clickstream": ev.groupBy(
            F.date_format("event_ts", "yyyy-MM").alias("m")).agg(
            F.count("*").alias("curated_rows"),
            F.sum(F.col("copies_received") - 1).alias("duplicates_removed")),
        "orders": ol.groupBy(
            F.date_format("order_ts", "yyyy-MM").alias("m")).agg(
            F.count("*").alias("curated_rows"),
            F.sum(F.col("export_copies") - 1).alias("duplicates_removed")),
    }
    out, problems = [], []
    for source, df in curated.items():
        cur = {r["m"]: r.asDict() for r in df.collect()}
        raw = ctx.facts["reconciliation_raw"][source]
        for m in sorted(set(raw) | set(cur)):
            stages = dict(raw.get(m, {"raw_rows": 0}))
            c = cur.get(m, {"curated_rows": 0, "duplicates_removed": 0})
            stages["curated_rows"] = int(c["curated_rows"])
            stages["duplicates_removed"] = int(c["duplicates_removed"] or 0)
            removed = sum(v for k, v in stages.items() if k.startswith("quarantined_"))
            stages["unexplained"] = (stages["raw_rows"] - stages["curated_rows"]
                                     - stages["duplicates_removed"] - removed)
            if stages["unexplained"] != 0:
                problems.append(f"{source} {m}: {stages}")
            out += [(ctx.run_id, source, m, k, int(v)) for k, v in stages.items()]
    spark.createDataFrame(out, "ingest_run_id string, source string, period_month string, "
                               "stage string, rows bigint") \
         .writeTo(s.table("reconciliation")).append()
    totals: dict[str, dict[str, int]] = {}
    for _, source, _, stage, n in out:
        totals.setdefault(source, {}).setdefault(stage, 0)
        totals[source][stage] += n
    ctx.facts["reconciliation_totals"] = totals
    if problems:
        raise DataQualityFailure("rows unaccounted for:\n  " + "\n  ".join(problems[:20]))


# ============================================================== corrections
def classify_corrections(raw: DataFrame, lines: DataFrame) -> DataFrame:
    """Give every row of Finance's list exactly one outcome (F-09).

    invalid                 order id, line or amount cannot be read, or the
                            amount is negative or larger than the line itself
    duplicate_in_file       an identical row appears earlier in the file
    conflicting_amounts     the same line is listed with different amounts;
                            nothing is applied until Finance says which
    no_matching_order_line  the line does not exist in any export
    applied                 merged into order_lines
    """
    p = raw.select(
        F.trim("order_id").alias("order_id"),
        F.expr("try_cast(trim(line_no) AS INT)").alias("line_no"),
        F.expr("try_cast(trim(correct_discount_ghs) AS DECIMAL(12,2))").alias("correct_discount_ghs"),
        F.trim("reason").alias("reason"),
        F.expr("try_to_date(trim(raised_on), 'yyyy-MM-dd')").alias("raised_on"),
        "file_row",
    )
    unreadable = (F.col("order_id").isNull() | F.col("line_no").isNull()
                  | F.col("correct_discount_ghs").isNull() | F.col("raised_on").isNull())
    w_same = Window.partitionBy("order_id", "line_no", "correct_discount_ghs",
                                "reason", "raised_on").orderBy("file_row")
    p = p.withColumn("_dup", F.row_number().over(w_same) > 1)
    w_key = Window.partitionBy("order_id", "line_no")
    p = p.withColumn("_amounts", F.size(F.collect_set(
        F.when(~F.col("_dup"), F.col("correct_discount_ghs"))).over(w_key)))
    j = p.join(lines, ["order_id", "line_no"], "left")
    outcome = (
        F.when(unreadable, "invalid")
        .when(F.col("_dup"), "duplicate_in_file")
        .when(F.col("_amounts") > 1, "conflicting_amounts")
        .when(F.col("gross_ghs").isNull(), "no_matching_order_line")
        .when((F.col("correct_discount_ghs") < 0)
              | (F.col("correct_discount_ghs") > F.col("gross_ghs")), "invalid")
        .otherwise("applied"))
    return j.withColumn("outcome", outcome).drop("_dup", "_amounts")


# ================================================================== checks
_DQ_SCHEMA = T.StructType([
    T.StructField("ingest_run_id", T.StringType(), False),
    T.StructField("check_name", T.StringType(), False),
    T.StructField("severity", T.StringType(), False),
    T.StructField("passed", T.BooleanType(), False),
    T.StructField("observed", T.DoubleType()),
    T.StructField("threshold", T.DoubleType()),
    T.StructField("detail", T.StringType()),
    T.StructField("checked_at", T.TimestampType(), False),
])


def _ratio(num, den) -> float:
    return float(num or 0) / float(den) if den else 1.0


def run_checks(spark: SparkSession, ctx: RunContext, scope: str | None) -> None:
    s = ctx.s
    ev = spark.table(ctx.staging(s.table("events"))).filter(_in_month("event_ts", scope))
    ol = spark.table(ctx.staging(s.table("order_lines"))).filter(_in_month("order_ts", scope))
    products = spark.table(ctx.staging(s.table("products")))
    results: list[tuple] = []

    def check(name, severity, observed, threshold, passed, detail=""):
        results.append((ctx.run_id, name, severity, bool(passed),
                        None if observed is None else float(observed),
                        None if threshold is None else float(threshold), detail,
                        dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)))
        mark = "ok  " if passed else ("FAIL" if severity == "error" else "warn")
        print(f"   [{mark}] {name}: observed={observed} threshold={threshold} {detail}")

    # -- one pass over events in scope
    e = ev.join(F.broadcast(products.select("product_id", "list_price_ghs")),
                "product_id", "left").agg(
        F.count("*").alias("n"),
        F.max(F.when(F.length("arrival_partition") == 10,
                     F.datediff(F.to_date("arrival_partition"), F.col("event_date"))))
         .alias("max_days_late"),
        F.max(F.when(F.length("arrival_partition") == 7, F.months_between(
            F.to_date(F.concat("arrival_partition", F.lit("-01"))),
            F.trunc("event_date", "month")))).alias("max_legacy_months_late"),
        F.sum((F.col("event_type") == "view").cast("int")).alias("views"),
        F.sum(F.col("price_ghs").isNotNull().cast("int")).alias("priced"),
        F.sum((F.col("price_ghs").between(F.col("list_price_ghs") * 0.5,
                                          F.col("list_price_ghs"))).cast("int"))
         .alias("price_ok"),
    ).first()
    check("arrival_lateness_within_window", "error", e["max_days_late"],
          C.ARRIVAL_LATENESS_DAYS,
          (e["max_days_late"] or 0) <= C.ARRIVAL_LATENESS_DAYS
          and (e["max_legacy_months_late"] or 0) <= 1,
          "a single-month reprocess only reads this many days of later arrivals")
    check("views_share_of_events", "warn", _ratio(e["views"], e["n"]), 0.5,
          _ratio(e["views"], e["n"]) >= 0.5, "a vocabulary change would collapse this")
    price_share = _ratio(e["price_ok"], e["priced"])
    check("event_price_within_list_price_band", "error", price_share, 0.99,
          price_share >= 0.99, "shown price between 50% and 100% of list price")

    # -- quarantine rates from the reconciliation
    for source, st in ctx.facts["reconciliation_totals"].items():
        q = sum(v for k, v in st.items() if k.startswith("quarantined_"))
        rate = _ratio(q, st.get("raw_rows", 0))
        check(f"quarantine_rate_{source}", "error", rate, 0.001, rate <= 0.001,
              f"{q:,} rows quarantined")

    # -- order lines
    o = ol.join(F.broadcast(products.select("product_id", "list_price_ghs")),
                "product_id", "left").agg(
        F.count("*").alias("n"),
        F.sum(F.when(F.col("promo_code") == "FREEGIFT", F.col("unit_price_ghs") == 0)
              .otherwise(F.col("unit_price_ghs") == F.col("list_price_ghs")).cast("int"))
         .alias("price_ok"),
        F.sum((F.col("net_ghs") < 0).cast("int")).alias("negative_net"),
        F.sum((~F.col("status_is_final")).cast("int")).alias("pending"),
    ).first()
    share = _ratio(o["price_ok"], o["n"])
    check("order_unit_price_matches_catalogue", "error", share, 0.995, share >= 0.995,
          "a unit or currency change in the export would break this")
    check("no_negative_net_revenue", "error", o["negative_net"], 0, o["negative_net"] == 0)
    check("pending_status_share", "warn", _ratio(o["pending"], o["n"]), 0.25,
          _ratio(o["pending"], o["n"]) <= 0.25, "pending lines are counted as booked revenue")

    # -- orders agree with their own purchase events (validates the clock fix)
    buys = ev.filter("event_type = 'purchase'").groupBy("order_id").agg(
        F.max("event_ts").alias("last_buy"))
    orders = ol.groupBy("order_id").agg(F.max("order_ts").alias("order_ts"))
    lk = orders.join(buys, "order_id", "left").agg(
        F.count("*").alias("orders"),
        F.sum(F.col("last_buy").isNull().cast("int")).alias("unlinked"),
        F.sum((~(F.unix_timestamp("order_ts") - F.unix_timestamp("last_buy"))
               .between(0, 120)).cast("int")).alias("off_clock"),
    ).first()
    unlinked = _ratio(lk["unlinked"], lk["orders"])
    check("orders_have_purchase_events", "error", unlinked, 0.01, unlinked <= 0.01)
    off = _ratio(lk["off_clock"], lk["orders"])
    check("order_ts_within_2_min_of_purchase_event", "error", off, 0.001, off <= 0.001,
          "catches a new clock skew or a wrong correction window")

    # -- corrections
    fc = spark.table(ctx.staging(s.table("finance_corrections")))
    applied = fc.filter("outcome = 'applied'").join(
        ol.select("order_id", "line_no", "discount_ghs"), ["order_id", "line_no"])
    not_landed = applied.filter(F.col("discount_ghs") != F.col("correct_discount_ghs")).count()
    check("applied_corrections_landed", "error", not_landed, 0, not_landed == 0)
    unresolved = fc.filter("outcome NOT IN ('applied', 'duplicate_in_file')").count()
    check("corrections_needing_finance_follow_up", "warn", unresolved, 0, unresolved == 0,
          "orphans or conflicting rows; listed in curated.finance_corrections")

    # -- calendar completeness
    if scope is None:
        start, end = C.HISTORY_START, C.HISTORY_END
    else:
        y, m = map(int, scope.split("-"))
        start = dt.date(y, m, 1)
        end = dt.date(y + (m == 12), m % 12 + 1, 1) - dt.timedelta(days=1)
    days = {r[0] for r in ev.select("event_date").distinct().collect()}
    missing = [d for d in (start + dt.timedelta(days=i) for i in range((end - start).days + 1))
               if d not in days and d not in C.DARK_DAYS]
    check("no_unexplained_days_without_events", "warn", len(missing), 0, not missing,
          ", ".join(map(str, missing[:10])))

    spark.createDataFrame(results, _DQ_SCHEMA).writeTo(s.table("dq_results")).append()
    failed = [r[1] for r in results if r[2] == "error" and not r[3]]
    ctx.facts["dq_failed"] = failed
    if failed:
        raise DataQualityFailure(
            f"data-quality gate failed: {failed}. Nothing was published; main is unchanged. "
            f"Details: SELECT * FROM {s.table('dq_results')} WHERE ingest_run_id = '{ctx.run_id}'")
