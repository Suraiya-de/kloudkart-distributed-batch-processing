# Finds bulk buyers: customers whose median line quantity reaches the bulk threshold (one reseller account).
from pyspark.sql import (  # DataFrame for type hints; F is Spark's built-in function library
    DataFrame,
)
from pyspark.sql import functions as F

from .consts import (
    BULK_MEDIAN_QTY,  # median line quantity from which a customer counts as a bulk buyer
)


def bulk_buyers(order_lines: DataFrame) -> DataFrame:  # one row per bulk buyer, flagged is_bulk
    """Returns customers whose median line quantity reaches the bulk threshold, with an is_bulk flag."""
    return (order_lines.groupBy("customer_id")  # one group per customer
            .agg(F.expr("percentile(quantity, 0.5)").alias("median_qty"))  # median line quantity of the customer
            .filter(F.col("median_qty") >= BULK_MEDIAN_QTY)  # keep customers at or above the threshold
            .select("customer_id", F.lit(True).alias("is_bulk")))  # customer id plus a constant flag for later joins
