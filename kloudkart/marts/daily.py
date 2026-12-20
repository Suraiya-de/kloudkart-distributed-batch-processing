# Daily category mart (migration M001, for Adwoa): day x category roll-up of the hourly mart, flagged with promotion days.
from pyspark.sql import (  # DataFrame for type hints; F is Spark's built-in function library
    DataFrame,
)
from pyspark.sql import functions as F

from .consts import CATEGORIES_ALL  # label of the whole-site row
from .scope import _scope  # month filter


# Built from the hourly mart, not from the 100 M events again: one day is the sum of its 24 hours (an order never spans two hours,
# so order counts add up exactly).
def daily_category_activity(hourly: DataFrame, promos: DataFrame, scope: str | None,  # rolls the hourly mart up to days
                            run_id: str) -> DataFrame:  # run id stamped on every row
    """Sums the hourly mart into day x category rows, adds retail net and a had_promotion flag, and returns them."""
    day = F.to_date("hour_start")  # the calendar day of each hour
    sums = ["views", "searches", "cart_adds", "wishlists", "purchase_events", "orders",  # columns that add up across hours ...
            "bulk_orders", "units", "gross_ghs", "discount_ghs", "net_ghs", "bulk_net_ghs",  # ... counts and money ...
            "returned_net_ghs", "pending_net_ghs"]  # ... continued
    d = (hourly.filter(_scope("hour_start", scope))  # only hours inside the scope ...
         .groupBy(day.alias("activity_date"), "category")  # ... grouped by day and category ...
         .agg(*[F.sum(c).alias(c) for c in sums]))  # ... with every additive column summed
    # A day "had a promotion" for a category if a promotion on that category, or a site-wide one, touched it; ALL row: any promotion.
    promo_days = promos.select(  # one row per promotion and day it touches
        "category", F.explode(F.sequence(F.to_date("starts_at"),  # from the start day ...
                                         F.to_date(F.col("ends_at") - F.expr("INTERVAL 1 SECOND"))))  # ... to the last day (end is exclusive)
        .alias("activity_date"))  # name of the exploded day column
    any_day = promo_days.select("activity_date").distinct()  # days touched by any promotion
    site_wide = promo_days.filter(F.col("category") == CATEGORIES_ALL).select("activity_date")  # days of site-wide promotions
    by_cat = promo_days.filter(F.col("category") != CATEGORIES_ALL).distinct()  # days of category-specific promotions
    flagged = (d.join(F.broadcast(by_cat.withColumn("_c", F.lit(True))),  # flag days with a promotion on this category ...
                      ["activity_date", "category"], "left")  # ... matching on day and category
                .join(F.broadcast(site_wide.distinct().withColumn("_s", F.lit(True))),  # flag days with a site-wide promotion ...
                      "activity_date", "left")  # ... matching on day only
                .join(F.broadcast(any_day.withColumn("_a", F.lit(True))), "activity_date", "left"))  # flag days with any promotion
    had = (F.when(F.col("category") == CATEGORIES_ALL, F.coalesce("_a", F.lit(False)))  # the ALL row: any promotion that day
           .otherwise(F.coalesce("_c", "_s", F.lit(False))))  # a category row: its own promotion, or a site-wide one
    return flagged.select(  # the mart's column set
        "activity_date", "category", *sums[:8], "gross_ghs", "discount_ghs", "net_ghs",  # day, category, counts, then money
        (F.col("net_ghs") - F.col("bulk_net_ghs")).alias("retail_net_ghs"),  # net revenue without the bulk buyer
        "returned_net_ghs", "pending_net_ghs", had.alias("had_promotion"),  # returned and pending money, promotion flag
        F.lit(run_id).alias("ingest_run_id"))  # the run that wrote the rows
