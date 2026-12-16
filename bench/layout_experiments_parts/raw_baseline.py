# The baseline that is not a copy at all: the raw platform exports for the sample months, read as they arrived.
from pyspark.sql import functions as F  # column functions

from kloudkart import contracts, schemas  # file discovery and explicit schemas


def raw_baseline(spark, s, first_month):  # returns the raw files, their paths and the data frame over them
    """Reads the raw platform exports for the sample months; returns the file list, paths and a data frame."""
    files = [f for f in contracts.discover(s.clickstream_dir, "clickstream")  # every clickstream file
             if f.contract == "clickstream/platform" and f.partition >= f"{first_month:%Y-%m}"]  # platform files from the sample months
    if not files:  # nothing to measure
        raise SystemExit("no raw platform files found for the sample period")  # stop with a message
    paths = [f.path for f in files]  # file paths for the reader
    raw = (spark.read.schema(schemas.CLICKSTREAM_PLATFORM.spark).parquet(*paths)  # explicit schema, no inference
           .filter(F.col("event_ts") >= F.lit(first_month))  # only rows inside the sample months
           .join(F.broadcast(spark.table(s.table("products")).select("product_id", "category")),  # add the category
                 "product_id", "left")  # left join on the product id
           .withColumn("event_type", F.when(F.col("event_type") == "add_to_cart", "cart_add")  # same vocabulary as the curated table
                       .otherwise(F.col("event_type"))))  # other types unchanged
    return files, paths, raw  # results for the baseline measurement
