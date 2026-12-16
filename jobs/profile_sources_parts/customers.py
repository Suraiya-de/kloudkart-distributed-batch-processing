# Checks customers, gifts and resellers: id format, free gifts, top customers, price versus catalogue, cities, status mix.
from pyspark.sql import functions as F  # column helpers

from .results import record, rows  # result store


def customers(orders, products):  # records customer findings and returns the de-duplicated order lines
    """Records customer, gift, price and city findings and returns the order lines with duplicates removed."""
    record("customer_id_format_by_export_system", rows(  # customer id format per platform
        orders.groupBy("source_system").agg(F.min("customer_id"), F.max("customer_id"),  # smallest and largest id
                                            F.count("*"))))  # lines
    dd = orders.dropDuplicates(["order_id", "line_no"]).withColumn(  # one row per order line
        "net", F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs"))  # net value of the line
    tot_net = dd.agg(F.sum("net")).first()[0]  # total net revenue
    record("free_gift_lines", rows(  # free gift lines
        dd.groupBy((F.col("promo_code") == "FREEGIFT").alias("gift"),  # carries the gift promo code
                   (F.col("unit_price_ghs") == 0).alias("zero_price")).count()))  # has a zero price
    record("top_customers_by_net_revenue", rows(  # the biggest customers
        dd.groupBy("customer_id").agg(  # per customer
            F.count("*").alias("lines"), F.sum("quantity").alias("units"),  # lines and units bought
            F.expr("percentile(quantity, 0.5)").alias("median_qty"),  # median quantity per line
            F.round(F.sum("net") / tot_net, 4).alias("share_of_net"))  # share of total net revenue
          .orderBy(F.desc("share_of_net")), 5))  # top five
    record("unit_price_matches_catalogue", rows(  # does the line price equal the list price?
        dd.join(F.broadcast(products), "product_id").groupBy(  # joined to the catalogue
            (F.col("unit_price_ghs") == F.col("list_price_ghs")).alias("matches"),  # price equals list price
            (F.col("promo_code") == "FREEGIFT").alias("gift")).count()))  # split by gift or not
    record("cities", rows(dd.groupBy("city").count().orderBy(F.desc("count"))))  # lines per city
    record("status_mix", rows(dd.groupBy("status").count()))  # lines per status
    return dd  # the de-duplicated lines, for the promotion checks
