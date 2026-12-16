# Summary tables computed from the daily category mart: ordinary-day revenue by season, weekday, quarter, and one July week.
from pyspark.sql import functions as F  # column helpers

from kloudkart import config as C  # settings module, for the dark days
from kloudkart.marts import season  # season classifier for a date column

from .block import block  # formats a DataFrame as a pipe table


def add_daily_blocks(out: list[str], daily) -> None:  # appends the daily-activity tables to the output list
    """Appends four tables to out: ordinary-day revenue by season, weekday and quarter, plus one July week."""
    ordinary = (daily.filter((F.col("category") == "ALL") & ~F.col("had_promotion")  # whole-site days without a promotion
                             & ~F.col("activity_date").isin(*[str(d) for d in C.DARK_DAYS]))  # excluding days with no data
                .withColumn("season", season(F.col("activity_date")))  # season of each day
                .withColumn("wd", F.date_format("activity_date", "E"))  # weekday name
                .withColumn("y", F.year("activity_date"))  # year
                .withColumn("qt", F.quarter("activity_date")))  # quarter
    avg = [F.count("*").alias("days"), F.round(F.avg("retail_net_ghs"), 0).alias("avg_retail")]  # shared aggregates
    out.append(block(ordinary.groupBy("season").agg(  # ordinary days per season
        *avg, F.round(F.avg("orders"), 0).alias("avg_orders"),  # shared aggregates plus average orders
        F.round(F.stddev("retail_net_ghs"), 0).alias("sd")).orderBy("season")))  # and the revenue spread
    out.append(block(ordinary.filter(F.col("season") == "normal").groupBy("wd").agg(  # normal-season days per weekday
        *avg, F.round(F.avg("orders"), 0).alias("avg_orders")).orderBy("avg_retail")))  # same aggregates, ordered by revenue
    out.append(block(ordinary.groupBy("y", "qt").agg(*avg[1:]).orderBy("y", "qt")))  # average revenue per quarter

    out.append(block(daily.filter((F.col("category") == "ALL")  # whole-site rows
                                  & F.col("activity_date").between("2025-07-10", "2025-07-15"))  # the July week of interest
                     .select("activity_date", "orders", "views",  # day, orders and views
                             F.round("retail_net_ghs", 0).alias("retail_net_ghs"))  # rounded retail net revenue
                     .orderBy("activity_date")))  # chronological
