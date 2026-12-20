# Hourly order-line money and counts per category (plus a whole-site row), rolled up from the curated order lines.
from pyspark.sql import (  # DataFrame for type hints; F is Spark's built-in function library
    DataFrame,
)
from pyspark.sql import functions as F

from .consts import CATEGORIES_ALL  # label of the whole-site row
from .scope import _scope  # month filter


def _orders_hourly(order_lines: DataFrame, bulk: DataFrame, scope: str | None) -> DataFrame:  # order metrics per (hour, category)
    """Totals orders, units and money per hour and category (plus ALL) from order lines, split by status and bulk."""
    ol = (order_lines.filter(_scope("order_ts", scope))  # only lines inside the scope ...
          .join(F.broadcast(bulk), "customer_id", "left")  # ... flagged when the customer is a bulk buyer ...
          .withColumn("hour_start", F.date_trunc("hour", "order_ts")))  # ... tagged with the hour they were placed in
    st = F.col("status")  # shorthand for the status column
    booked = st.isin("delivered", "pending")  # lines that count as revenue
    bulk_c = F.coalesce(F.col("is_bulk"), F.lit(False))  # non-bulk customers get False instead of NULL
    dec0 = F.lit(0).cast("decimal(18,2)")  # typed zero for money sums
    return (ol.rollup("hour_start", "category").agg(  # totals per hour and category, per hour, and overall
            F.countDistinct(F.when(st != "cancelled", F.col("order_id"))).alias("orders"),  # distinct orders not cancelled
            F.countDistinct(F.when((st != "cancelled") & bulk_c, F.col("order_id")))  # distinct orders placed by bulk buyers
             .alias("bulk_orders"),  # name of that count
            F.sum((st != "cancelled").cast("long")).alias("order_lines"),  # lines not cancelled
            F.sum(F.when(booked, F.col("quantity")).otherwise(0)).cast("long").alias("units"),  # units on booked lines
            F.sum(F.when(booked, F.col("gross_ghs")).otherwise(dec0)).alias("gross_ghs"),  # gross value of booked lines
            F.sum(F.when(booked, F.col("discount_ghs")).otherwise(dec0)).alias("discount_ghs"),  # discounts on booked lines
            F.sum(F.when(booked, F.col("net_ghs")).otherwise(dec0)).alias("net_ghs"),  # net revenue of booked lines
            F.sum(F.when(booked & bulk_c, F.col("net_ghs")).otherwise(dec0)).alias("bulk_net_ghs"),  # net revenue from bulk buyers
            F.sum(F.when(st == "returned", F.col("net_ghs")).otherwise(dec0)).alias("returned_net_ghs"),  # money that went back
            F.sum(F.when(st == "cancelled", F.col("net_ghs")).otherwise(dec0)).alias("cancelled_net_ghs"),  # cancelled value
            F.sum(F.when(st == "pending", F.col("net_ghs")).otherwise(dec0)).alias("pending_net_ghs"),  # value not yet final
            F.sum(F.when(booked & (F.col("discount_ghs") != F.col("discount_ghs_exported")), 1)  # booked lines Finance corrected
                  .otherwise(0)).cast("long").alias("corrected_lines"),  # count of corrected lines
            F.grouping_id().alias("_g"))  # 1 on the per-hour total rows (category rolled up)
         .filter("hour_start IS NOT NULL AND (_g = 1 OR category IS NOT NULL)")  # drop the overall total and category-less rows
         .withColumn("category", F.when(F.col("_g") == 1, CATEGORIES_ALL)  # label the per-hour total rows ...
                     .otherwise(F.col("category"))).drop("_g"))  # ... and leave real categories alone; drop the helper
