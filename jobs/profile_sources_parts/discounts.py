# Checks mis-recorded discounts: per promotion, the share of discounted lines per channel (a low channel lost its discounts).
from pyspark.sql import functions as F  # column helpers

from kloudkart import transform as X  # the list of sales channels

from .results import record, rows  # result store


def discounts(promos, dd, products) -> None:  # records the discount-share findings
    """Records, per promotion, the share of discounted lines on each channel to spot channels that lost discounts."""
    # Lines in each promotion's window and category: what share carry a discount,
    # per channel? A channel far below the others had its discounts lost.
    p = promos.select(F.col("promo_code").alias("p_code"), "starts_at", "ends_at",  # promotion code, start and end
                      F.col("category").alias("p_cat"))  # and its category
    pw = (dd.join(F.broadcast(products.select("product_id", "category")), "product_id")  # lines with their product category
            .join(F.broadcast(p), (F.col("order_ts") >= F.col("starts_at"))  # joined to promotions whose window holds the line
                  & (F.col("order_ts") < F.col("ends_at"))  # window end
                  & ((F.col("p_cat") == "ALL") | (F.col("p_cat") == F.col("category"))))  # and whose category matches
            .filter((F.col("promo_code") != "FREEGIFT") | F.col("promo_code").isNull()))  # ignoring free gift lines
    record("promo_window_discounted_share_by_channel", rows(  # discounted share per promotion and channel
        pw.groupBy(F.col("p_code").alias("promo_code"), "channel")  # per promotion and channel
          .agg(F.round(F.avg((F.col("discount_ghs") > 0).cast("int")), 3).alias("disc_share"),  # share of lines with a discount
               F.count("*").alias("lines"))  # lines in the group
          .groupBy("promo_code").pivot("channel", list(X.CHANNELS)).agg(F.first("disc_share"))  # one column per channel
          .withColumn("gap", F.col("web") - F.col("app"))  # web share minus app share
          .orderBy(F.desc("gap")), 5))  # biggest gaps first, top five
