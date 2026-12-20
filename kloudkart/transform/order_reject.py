# Order-line validation rules: attaches the catalogue category and the first failing reject reason (NULL = keep the line).
from pyspark.sql import (  # DataFrame for type hints; F is Spark's built-in function library
    DataFrame,
)
from pyspark.sql import functions as F

from .. import config as C  # project configuration (earliest plausible date)
from .consts import CHANNELS, ORDER_STATUSES  # valid sales channels and order statuses


def order_reject_reason(df: DataFrame, products: DataFrame) -> DataFrame:  # tags each order line with category and reject reason
    """Adds the product category and the first failing reject reason to each order line (NULL means keep)."""
    cat = F.broadcast(products.select("product_id", F.col("category").alias("_cat"),  # small catalogue sent to every executor
                                      F.lit(True).alias("_known")))  # marker column: NULL after the join = unknown product
    j = df.join(cat, "product_id", "left")  # keep every line, attach category and marker where the product exists
    gross = F.col("quantity") * F.col("unit_price_ghs")  # line value before discount
    reason = (  # chain of rules; the first matching WHEN decides
        F.when(F.col("order_id").isNull() | F.col("line_no").isNull(), "missing_key")  # key columns must exist
        .when(F.col("order_ts_recorded").isNull(), "missing_order_ts")  # no (parsable) timestamp
        .when(~F.col("_customer_ok"), "bad_customer_id")  # customer id missing or malformed
        .when(F.col("_known").isNull(), "unknown_product")  # product id not in the catalogue
        .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "non_positive_quantity")  # quantity must be positive
        .when(F.col("unit_price_ghs").isNull() | (F.col("unit_price_ghs") < 0), "bad_unit_price")  # price must exist, not negative
        .when(F.col("discount_ghs").isNull() | (F.col("discount_ghs") < 0), "bad_discount")  # discount must exist, not negative
        .when(F.col("discount_ghs") > gross, "discount_exceeds_gross")  # a discount cannot exceed the line value
        .when(~F.col("status").isin(*ORDER_STATUSES), "unknown_status")  # status outside the vocabulary
        .when(~F.col("channel").isin(*CHANNELS), "unknown_channel")  # channel outside the vocabulary
        .when(F.col("order_ts") < F.lit(C.EARLIEST_PLAUSIBLE).cast("timestamp"), "before_history")  # older than the history start
        .when(F.col("order_ts") > F.col("exported_at"), "order_after_its_export")  # an order cannot postdate its own export
    )  # end of the rule chain
    return (j.withColumn("category", F.col("_cat")).withColumn("reject_reason", reason)  # expose category and reason ...
            .drop("_cat", "_known", "_customer_ok"))  # ... and hide the helper columns
