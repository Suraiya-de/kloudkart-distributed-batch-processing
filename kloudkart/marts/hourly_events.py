# Hourly storefront-event counts per category (plus a whole-site row), rolled up from the curated events table.
from pyspark.sql import (  # DataFrame for type hints; F is Spark's built-in function library
    DataFrame,
)
from pyspark.sql import functions as F

from .consts import CATEGORIES_ALL  # label of the whole-site row
from .scope import _scope  # month filter


def _events_hourly(events: DataFrame, scope: str | None) -> DataFrame:  # event counts per (hour, category) for the scope
    """Counts views, searches, cart adds, wishlists and purchases per hour and category, plus an ALL row."""
    ev = events.filter(_scope("event_ts", scope)).withColumn(  # only events inside the scope ...
        "hour_start", F.date_trunc("hour", "event_ts"))  # ... tagged with the hour they happened in
    t = F.col("event_type")  # shorthand for the event type column
    return (ev.rollup("hour_start", "category").agg(  # totals per hour and category, per hour, and overall
            F.sum((t == "view").cast("long")).alias("views"),  # product views
            F.sum((t == "search").cast("long")).alias("searches"),  # searches
            F.sum((t == "cart_add").cast("long")).alias("cart_adds"),  # add-to-cart events
            F.sum((t == "wishlist").cast("long")).alias("wishlists"),  # wishlist events
            F.sum((t == "purchase").cast("long")).alias("purchase_events"),  # purchase events
            F.grouping_id().alias("_g"))  # 1 on the per-hour total rows (category rolled up)
         # rollup also yields (NULL hour) and (hour, NULL category = searches); keep real categories and the per-hour total only
         .filter("hour_start IS NOT NULL AND (_g = 1 OR category IS NOT NULL)")  # drop the overall total and category-less rows
         .withColumn("category", F.when(F.col("_g") == 1, CATEGORIES_ALL)  # label the per-hour total rows ...
                     .otherwise(F.col("category"))).drop("_g"))  # ... and leave real categories alone; drop the helper
