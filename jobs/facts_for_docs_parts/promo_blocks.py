# Summary tables computed from the promo_performance mart: next-day dip, lift by kind/category, flash discounts, totals.
from pyspark.sql import functions as F  # column helpers

from .block import block  # formats a DataFrame as a pipe table


def add_promo_blocks(out: list[str], perf) -> None:  # appends the promotion tables to the output list
    """Appends promotion tables to out: next-day dip, lift by kind and category, flash discounts, and totals."""
    p = perf.filter(F.col("retail_net_lift").isNotNull())  # promotions that have a baseline
    after = (p.filter(F.col("base_next_24h_net_ghs") > 0)  # with a positive next-24h baseline
             .withColumn("chg", F.col("next_24h_net_ghs") / F.col("base_next_24h_net_ghs") - 1))  # relative change after the promotion
    out.append(block(after.agg(  # how sales behave in the 24h after a promotion
        F.round(F.avg("chg"), 3).alias("avg_next24_change"),  # average change
        F.percentile_approx("chg", 0.5).alias("med"),  # median change
        F.sum((F.col("chg") < 0).cast("int")).alias("lower_after"),  # promotions followed by a dip
        F.count("*").alias("n"))))  # promotions counted

    out.append(block(p.groupBy("kind", "category").agg(  # lift per promotion kind and category
        F.count("*").alias("n"),  # promotions in the group
        F.round(F.percentile_approx("retail_net_lift", 0.5), 2).alias("med_lift"),  # median revenue lift
        F.round(F.min("retail_net_lift"), 2).alias("mn"),  # smallest lift
        F.round(F.max("retail_net_lift"), 2).alias("mx"),  # largest lift
        F.round(F.percentile_approx("orders_lift", 0.5), 2).alias("med_orders_lift"),  # median order-count lift
        F.round(F.avg("discount_pct"), 0).alias("disc")).orderBy("kind", "category")))  # average discount, ordered
    out.append(block(p.filter(F.col("kind") == "flash").groupBy("discount_pct").agg(  # flash sales by discount depth
        F.count("*").alias("n"),  # promotions at that depth
        F.round(F.percentile_approx("retail_net_lift", 0.5), 2).alias("med_lift"),  # median revenue lift
        F.round(F.percentile_approx("orders_lift", 0.5), 2).alias("med_orders_lift"))  # median order-count lift
        .orderBy("discount_pct")))  # shallow to deep

    out.append(block(perf.agg(  # one-row totals over all promotions
        F.count("*").alias("promos"),  # number of promotions
        F.sum("incremental_retail_net_ghs").alias("incr_retail"),  # incremental retail revenue
        F.sum("retail_net_ghs").alias("retail"),  # retail revenue in the windows
        F.sum("discount_ghs").alias("disc"),  # discounts given
        F.sum((F.col("pending_share") > 0.5).cast("int")).alias("pending_heavy"),  # promotions mostly pending
        F.sum(F.col("retail_net_lift").isNull().cast("int")).alias("no_base"),  # promotions without a baseline
        F.sum(F.col("baseline_days").between(1, 3).cast("int")).alias("thin_base"))))  # promotions with a thin baseline
