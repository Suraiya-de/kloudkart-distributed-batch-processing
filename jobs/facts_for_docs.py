"""The summary tables quoted in data_findings.md, memo.md and improvement.md.

    make facts                  # reads the published tables

Read-only and lock-free: never writes a table. Every figure the reports quote
that does not come from profile.json or impact.json is recomputed here from the
published tables, so changing the cohort changes the evidence, not just the
words. Output: evidence/findings/<env>/facts_for_docs.txt
"""

import os
import sys

sys.path.insert(0, "/home/jovyan/work")

from pyspark.sql import DataFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from kloudkart import config as C  # noqa: E402
from kloudkart.marts import season  # noqa: E402
from kloudkart.spark import build_session  # noqa: E402


def block(df: DataFrame, n: int = 50) -> str:
    """A DataFrame as a pipe table, without Spark's +---+ border lines."""
    text = df._jdf.showString(n, 0, False)
    return "\n".join(line for line in text.splitlines() if not line.startswith("+"))


def main() -> int:
    s = C.load_settings()
    spark = build_session("kk-facts", "default")
    lines = spark.table(s.table("order_lines"))
    daily = spark.table(s.table("daily_category_activity"))
    perf = spark.table(s.table("promo_performance"))
    out: list[str] = []

    out.append(block(lines.groupBy("channel", "ts_correction_seconds").agg(
        F.count("*").alias("lines"), F.countDistinct("order_id").alias("orders"),
        F.min("order_ts").alias("first"), F.max("order_ts").alias("last"))
        .orderBy("channel", "ts_correction_seconds")))

    out.append(block(lines.groupBy("status").agg(
        F.count("*").alias("n"), F.round(F.sum("net_ghs"), 0).alias("net")).orderBy("status")))

    ordinary = (daily.filter((F.col("category") == "ALL") & ~F.col("had_promotion")
                             & ~F.col("activity_date").isin(*[str(d) for d in C.DARK_DAYS]))
                .withColumn("season", season(F.col("activity_date")))
                .withColumn("wd", F.date_format("activity_date", "E"))
                .withColumn("y", F.year("activity_date"))
                .withColumn("qt", F.quarter("activity_date")))
    avg = [F.count("*").alias("days"), F.round(F.avg("retail_net_ghs"), 0).alias("avg_retail")]
    out.append(block(ordinary.groupBy("season").agg(
        *avg, F.round(F.avg("orders"), 0).alias("avg_orders"),
        F.round(F.stddev("retail_net_ghs"), 0).alias("sd")).orderBy("season")))
    out.append(block(ordinary.filter(F.col("season") == "normal").groupBy("wd").agg(
        *avg, F.round(F.avg("orders"), 0).alias("avg_orders")).orderBy("avg_retail")))
    out.append(block(ordinary.groupBy("y", "qt").agg(*avg[1:]).orderBy("y", "qt")))

    out.append(block(daily.filter((F.col("category") == "ALL")
                                  & F.col("activity_date").between("2025-07-10", "2025-07-15"))
                     .select("activity_date", "orders", "views",
                             F.round("retail_net_ghs", 0).alias("retail_net_ghs"))
                     .orderBy("activity_date")))

    p = perf.filter(F.col("retail_net_lift").isNotNull())
    after = (p.filter(F.col("base_next_24h_net_ghs") > 0)
             .withColumn("chg", F.col("next_24h_net_ghs") / F.col("base_next_24h_net_ghs") - 1))
    out.append(block(after.agg(
        F.round(F.avg("chg"), 3).alias("avg_next24_change"),
        F.percentile_approx("chg", 0.5).alias("med"),
        F.sum((F.col("chg") < 0).cast("int")).alias("lower_after"),
        F.count("*").alias("n"))))

    out.append(block(p.groupBy("kind", "category").agg(
        F.count("*").alias("n"),
        F.round(F.percentile_approx("retail_net_lift", 0.5), 2).alias("med_lift"),
        F.round(F.min("retail_net_lift"), 2).alias("mn"),
        F.round(F.max("retail_net_lift"), 2).alias("mx"),
        F.round(F.percentile_approx("orders_lift", 0.5), 2).alias("med_orders_lift"),
        F.round(F.avg("discount_pct"), 0).alias("disc")).orderBy("kind", "category")))
    out.append(block(p.filter(F.col("kind") == "flash").groupBy("discount_pct").agg(
        F.count("*").alias("n"),
        F.round(F.percentile_approx("retail_net_lift", 0.5), 2).alias("med_lift"),
        F.round(F.percentile_approx("orders_lift", 0.5), 2).alias("med_orders_lift"))
        .orderBy("discount_pct")))

    out.append(block(perf.agg(
        F.count("*").alias("promos"),
        F.sum("incremental_retail_net_ghs").alias("incr_retail"),
        F.sum("retail_net_ghs").alias("retail"),
        F.sum("discount_ghs").alias("disc"),
        F.sum((F.col("pending_share") > 0.5).cast("int")).alias("pending_heavy"),
        F.sum(F.col("retail_net_lift").isNull().cast("int")).alias("no_base"),
        F.sum(F.col("baseline_days").between(1, 3).cast("int")).alias("thin_base"))))

    out_dir = os.path.join(s.evidence_dir, "findings", s.env)
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, "facts_for_docs.txt")
    with open(path, "w", encoding="utf-8") as fh:
        fh.write("\n".join(out) + "\n")
    print("\n\n".join(out))
    print(f"\nwrote {path}")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
