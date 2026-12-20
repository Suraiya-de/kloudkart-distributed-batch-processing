# Event validation rules: attaches the catalogue category and the first failing reject reason (NULL = keep the row).
from pyspark.sql import (  # DataFrame for type hints; F is Spark's built-in function library
    DataFrame,
)
from pyspark.sql import functions as F

from .. import config as C  # project configuration (earliest plausible date)
from .arrival import (
    _arrival_upper_bound,  # latest moment an event in an arrival folder can have happened
)


# Adds `category` (from the catalogue) and `reject_reason` (NULL = keep). The first failing rule wins. Rules are cheap row-level
# predicates, so this runs fused into the scan; the catalogue join is a broadcast.
def event_reject_reason(df: DataFrame, products: DataFrame) -> DataFrame:  # tags each event with category and reject reason
    """Adds the product category and the first failing reject reason to each event (NULL means keep)."""
    cat = F.broadcast(products.select("product_id", F.col("category").alias("_cat"),  # small catalogue sent to every executor
                                      F.lit(True).alias("_known")))  # marker column: NULL after the join = unknown product
    j = df.join(cat, "product_id", "left")  # keep every event, attach category and marker where the product exists
    reason = (  # chain of rules; the first matching WHEN decides
        F.when(F.col("arrival_partition").isNull(), "unknown_source_file")  # file was not in the attribute table
        .when(F.col("event_id").isNull(), "missing_event_id")  # no event key
        .when(F.col("event_ts").isNull(), "missing_event_ts")  # no (parsable) timestamp
        .when(F.col("event_type").isNull(), "unknown_event_type")  # event name not in the vocabulary
        # Sessions that began just before midnight on 30 Sep 2024 have views dated that evening (F-12): real, kept. Earlier is not.
        .when(F.col("event_ts") < F.lit(C.EARLIEST_PLAUSIBLE).cast("timestamp"), "before_history")  # older than the history start
        .when(F.col("event_ts") >= _arrival_upper_bound(F.col("arrival_partition")),  # event time at or after its folder's bound
              "event_after_its_arrival")  # an event cannot happen after the folder that holds it arrived
        .when((F.col("event_type") != "search") & F.col("product_id").isNull(), "missing_product")  # only searches may lack a product
        .when(F.col("product_id").isNotNull() & F.col("_known").isNull(), "unknown_product")  # product id not in the catalogue
        .when((F.col("event_type") == "purchase") & F.col("order_id").isNull(),  # a purchase must reference an order
              "purchase_without_order")  # reason given to purchases that do not
        .when(F.col("price_ghs") < 0, "negative_price")  # prices cannot be negative
    )  # end of the rule chain
    return (j.withColumn("category", F.col("_cat")).withColumn("reject_reason", reason)  # expose category and reason ...
            .drop("_cat", "_known"))  # ... and hide the helper columns
