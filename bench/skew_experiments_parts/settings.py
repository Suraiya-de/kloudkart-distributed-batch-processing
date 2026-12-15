# Constants of the skew experiments: sample size, output folder, tables, the wide column list and the AQE skew settings.
SAMPLE_MONTHS = 6  # how many of the latest months of curated events are used
OUT = "/home/jovyan/work/evidence/skew"  # where the JSON and markdown results are written
EVENTS = "lake.curated.events"  # the curated events table
PRODUCTS = "lake.curated.products"  # the product catalogue table
WIDE = ["product_id", "event_id", "event_ts", "event_type", "session_id", "customer_id",  # columns carried through the shuffle
        "price_ghs", "device", "city", "referrer", "order_id", "source_file"]  # (continued) so rows are full width

# Spark's default skew threshold is 256 MB per partition. On a 6-month sample the
# hot product's partition is smaller than that, so the threshold is scaled down
# with the data (a partition counts as skewed at 5x the median and over 16 MB).
SKEW_CONF = {  # adaptive-execution settings for the skew-join variant
    "spark.sql.adaptive.skewJoin.enabled": "true",  # split skewed partitions
    "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "5",  # skewed means 5x the median partition
    "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "16m",  # and larger than 16 MB
    "spark.sql.adaptive.advisoryPartitionSizeInBytes": "16m",  # target size of the split pieces
}  # end of the skew settings
