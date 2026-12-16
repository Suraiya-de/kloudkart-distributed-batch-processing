# Checks F-02 (anonymous marker, event prices versus the catalogue) and skew (top products, searches without product).
from pyspark.sql import functions as F  # column helpers

from .results import record, rows  # result store


def prices_and_skew(ev, products) -> None:  # records anonymous, price and skew findings
    """Records anonymous-event counts, event prices against list prices, top products and events missing a product."""
    record("anonymous_marker", rows(  # events with no customer after id mapping
        ev.groupBy("source_system").agg(  # per platform
            F.sum(F.col("customer_id").isNull().cast("int")).alias("anonymous_after_mapping"),  # anonymous events
            F.count("*").alias("rows"))))  # all events
    pr = (ev.filter("product_id IS NOT NULL").join(F.broadcast(products), "product_id")  # events joined to the catalogue
          .withColumn("ratio", F.col("price_ghs") / F.col("list_price_ghs")))  # event price as a share of list price
    record("event_price_vs_list_price", rows(  # how event prices relate to list prices
        pr.groupBy("source_system").agg(  # per platform
            F.expr("percentile(ratio, array(0.01, 0.5, 0.99))").alias("p01_p50_p99"),  # 1st, 50th and 99th percentile
            F.min("ratio").alias("min"), F.max("ratio").alias("max"))))  # extremes

    tot = ev.count()  # total raw events
    record("events_total_raw", tot)  # keeps the total
    record("top_products_share_of_events", rows(  # the most viewed products
        ev.groupBy("product_id").count()  # events per product
          .withColumn("share", F.round(F.col("count") / tot, 4))  # share of all events
          .orderBy(F.desc("count")), 5))  # top five
    record("searches_without_product", rows(  # events that lack product or price, by type
        ev.groupBy("event_type", F.col("product_id").isNull().alias("no_product"),  # per event type and missing product
                   F.col("price_ghs").isNull().alias("no_price")).count()  # and missing price
          .orderBy("event_type")))  # stable ordering
