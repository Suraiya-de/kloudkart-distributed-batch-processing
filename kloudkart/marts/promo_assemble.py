# Joins a promotion's own window sums with its baseline means and derives lifts, increments, shares and the z-score.
from pyspark.sql import (  # DataFrame for type hints; F is Spark's built-in function library
    DataFrame,
)
from pyspark.sql import functions as F


def _assemble(p: DataFrame, inside: DataFrame, after: DataFrame, base: DataFrame, run_id: str) -> DataFrame:  # one row per promotion
    """Joins each promotion with its window sums and baseline means, and derives lifts, increments and conversions."""
    def lift(a, b):  # relative change of column a against column b
        """Returns column a divided by column b minus 1, or NULL when b is not positive."""
        return F.when(F.col(b) > 0, F.col(a).cast("double") / F.col(b) - 1)  # (a / b) - 1, NULL when the baseline is not positive

    return (p.join(inside, "promo_code", "left").join(after, "promo_code", "left")  # attach in-window and next-24-hour sums
           .join(base, "promo_code", "left")  # attach the baseline means
           .withColumn("retail_net_ghs", F.col("net_ghs") - F.col("bulk_net_ghs"))  # net revenue without the bulk buyer
           .select(  # the promotion mart's column set (plus helpers dropped later)
               "promo_code", "promo_name", "category", "kind", "discount_pct",  # identity columns
               "starts_at", "ends_at",  # the promotion window
               F.coalesce("baseline_days", F.lit(0)).alias("baseline_days"),  # zero when no comparable day exists
               "views", "cart_adds", "purchase_events", "orders", "bulk_orders", "units",  # activity inside the window
               "gross_ghs", "discount_ghs", "net_ghs", "retail_net_ghs",  # money inside the window
               "base_views", "base_cart_adds", "base_purchase_events", "base_orders",  # baseline activity
               "base_gross_ghs", "base_discount_ghs", "base_net_ghs", "base_retail_net_ghs",  # baseline money
               lift("views", "base_views").alias("views_lift"),  # lift in views
               lift("orders", "base_orders").alias("orders_lift"),  # lift in orders
               lift("net_ghs", "base_net_ghs").alias("net_lift"),  # lift in net revenue
               lift("retail_net_ghs", "base_retail_net_ghs").alias("retail_net_lift"),  # lift in retail net revenue
               (F.col("net_ghs") - F.col("base_net_ghs")).alias("incremental_net_ghs"),  # extra net revenue against the baseline
               (F.col("retail_net_ghs") - F.col("base_retail_net_ghs"))  # extra retail net revenue ...
               .alias("incremental_retail_net_ghs"),  # ... against the baseline
               ((F.col("retail_net_ghs") - F.col("base_retail_net_ghs"))  # that extra revenue ...
                / F.col("base_retail_net_sd")).alias("retail_net_z"),  # ... in baseline standard deviations
               F.when(F.col("views") > 0, F.col("orders") / F.col("views")).alias("view_to_order"),  # conversion in the window
               F.when(F.col("base_views") > 0, F.col("base_orders") / F.col("base_views"))  # baseline conversion ...
               .alias("base_view_to_order"),  # ... named base_view_to_order
               F.col("net_ghs_next24").cast("double").alias("next_24h_net_ghs"),  # net revenue in the 24 h after the window
               "base_next_24h_net_ghs",  # baseline net revenue in the 24 h after the window
               F.when(F.col("net_ghs") != 0, F.col("pending_net_ghs") / F.col("net_ghs"))  # share of revenue still pending ...
               .cast("double").alias("pending_share"),  # ... as a double
               F.col("corrected_lines").alias("corrections_applied"),  # lines carrying Finance's corrected discount
               "base_retail_net_sd", "bulk_net_ghs",  # helper columns for grading, dropped afterwards
               F.lit(run_id).alias("ingest_run_id")))  # the run that wrote the rows
