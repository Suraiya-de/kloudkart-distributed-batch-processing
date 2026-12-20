# Reads one clickstream contract version with its explicit schema and maps it to the unified, pre-validation event shape.
from __future__ import (
    annotations,  # lets annotations such as DataFrame | None be written without evaluating them
)

from pyspark.sql import (  # DataFrame/SparkSession types; F is Spark's function library
    DataFrame,
    SparkSession,
)
from pyspark.sql import functions as F

from ..schemas import Contract  # the contract object: version, Spark schema
from .arrival import _arrival_partition  # arrival folder derived from the file path
from .consts import EVENT_TYPE_MAP  # per-version event-name mapping (F-01)
from .paths import _map, relative_source  # dict-to-map helper and relative file path


# Legacy and platform differ in timestamp type, price unit, anonymous-customer marker and event names (F-01, F-02). `attrs`
# (file_attributes) supplies lineage per file; without it (unit tests, ad-hoc use) the values are derived from the path per row.
def read_clickstream(spark: SparkSession, contract: Contract, files: list[str],  # reads and unifies one contract version
                     attrs: DataFrame | None = None) -> DataFrame:  # optional per-file lineage lookup
    """Reads one clickstream contract version's files and returns events in one unified shape with lineage columns."""
    raw = spark.read.schema(contract.spark).parquet(*files)  # read the files with the explicit contract schema
    if attrs is not None:  # lineage comes from the broadcast lookup table
        raw = raw.join(F.broadcast(attrs), F.col("_metadata.file_path") == F.col("_file_uri"),  # join on the file URI
                       "left").drop("_file_uri")  # left join, then drop the join key
    else:  # no lookup given: derive lineage from the path on every row
        raw = (raw.withColumn("source_file", relative_source(F.col("_metadata.file_path")))  # relative path of the raw file
                  .withColumn("arrival_partition", _arrival_partition(F.col("source_file")))  # arrival folder from that path
                  .withColumn("file_seq", F.lit(None).cast("int")))  # no arrival number available without the lookup
    if contract.version == "legacy":  # legacy export conventions
        price = F.round(F.col("price_ghs"), 2).cast("decimal(12,2)")  # price already in cedis, rounded to 2 decimals
        customer = F.col("customer_id")  # NULL = anonymous
        app_version = F.lit(None).cast("string")  # legacy exports have no app version
    else:  # platform export conventions
        price = (F.col("price_pesewas").cast("decimal(18,0)") / 100).cast("decimal(12,2)")  # pesewas to cedis
        customer = F.when(F.col("customer_id") != 0, F.col("customer_id"))  # 0 = anonymous, mapped to NULL
        app_version = F.col("app_version")  # platform exports carry the app version
    return raw.select(  # the unified column set
        F.col("event_id"),  # event key
        # Legacy timestamps are naive local time; Ghana is UTC+0 all year, and the session time zone is UTC (F-06, a decoy).
        F.col("event_ts").cast("timestamp").alias("event_ts"),  # so the cast to timestamp is exact
        _map(EVENT_TYPE_MAP[contract.version])[F.col("event_type")].alias("event_type"),  # unified name, NULL when unknown
        F.col("session_id"),  # session key
        customer.alias("customer_id"),  # customer, NULL when anonymous
        F.col("product_id"),  # product viewed or bought
        price.alias("price_ghs"),  # price in cedis
        F.col("device"), F.col("city"), F.col("referrer"), F.col("order_id"),  # context columns passed through unchanged
        app_version.alias("app_version"),  # app version or NULL
        F.lit(contract.version).alias("source_system"),  # which contract version the row came from
        F.col("event_type").alias("source_event_type"),  # the event name as exported
        F.col("arrival_partition"),  # arrival folder (lineage)
        F.col("source_file"),  # relative path of the raw file (lineage)
        F.col("file_seq"),  # arrival-order number of the raw file (lineage)
    )  # end of the select
