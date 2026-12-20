# Reads one order-export contract version and maps it to the unified order-line shape, correcting the gateway clock skew (F-03).
from pyspark.sql import (  # DataFrame/SparkSession types; F is Spark's function library
    DataFrame,
    SparkSession,
)
from pyspark.sql import functions as F

from .. import config as C  # project configuration (skew channel, period and size)
from ..schemas import Contract  # the contract object: version, Spark schema
from .paths import relative_source  # relative path of the raw file


def read_orders(spark: SparkSession, contract: Contract, files: list[str]) -> DataFrame:  # reads and unifies one order export version
    """Reads one order-export version into a unified shape, fixing customer ids and the gateway one-hour clock skew."""
    raw = (spark.read.schema(contract.spark).parquet(*files)  # read the files with the explicit contract schema
           .withColumn("source_file", relative_source(F.col("_metadata.file_path"))))  # lineage: relative raw file path
    if contract.version == "legacy":  # legacy export conventions
        customer = F.col("customer_id").cast("bigint")  # numeric id, cast to the unified type
        customer_ok = F.col("customer_id").isNotNull()  # valid when present
    else:  # platform export conventions
        # Platform exports write the same numeric id as text: C + 7 digits (F-05).
        digits = F.regexp_extract(F.col("customer_id"), r"^C(\d{7})$", 1)  # the 7 digits, or empty string on a bad format
        customer = F.when(digits != "", digits.cast("bigint"))  # numeric id, NULL when the format is wrong
        customer_ok = digits != ""  # valid when the format matched
    recorded = F.col("order_ts").cast("timestamp")  # the timestamp as exported
    # Gateway clock skew (F-03): app orders in the affected period are one hour ahead. The test uses the corrected local day.
    skewed = ((F.col("channel") == C.GATEWAY_SKEW_CHANNEL)  # only orders from the affected channel
              & F.to_date(recorded - F.expr(f"INTERVAL {C.GATEWAY_SKEW_SECONDS} SECONDS"))  # the day after undoing the skew
              .between(F.lit(C.GATEWAY_SKEW_FROM), F.lit(C.GATEWAY_SKEW_UNTIL)))  # inside the affected period, both edges exact
    corr = F.when(skewed, F.lit(-C.GATEWAY_SKEW_SECONDS)).otherwise(F.lit(0))  # seconds to add: minus the skew, or zero
    return raw.select(  # the unified column set
        "order_id", "line_no",  # order line key
        (recorded + F.make_dt_interval(secs=corr)).alias("order_ts"),  # corrected order time
        recorded.alias("order_ts_recorded"),  # the time as exported, kept for audit
        corr.cast("int").alias("ts_correction_seconds"),  # the correction that was applied
        customer.alias("customer_id"),  # numeric customer id
        customer_ok.alias("_customer_ok"),  # validity flag used by order_reject_reason
        "product_id", "quantity", "unit_price_ghs", "discount_ghs", "promo_code",  # line details passed through
        "channel", "city", "status",  # sales context passed through
        F.col("exported_at").cast("timestamp").alias("exported_at"),  # when the export was produced
        F.lit(contract.version).alias("source_system"),  # which contract version the row came from
        "source_file",  # relative path of the raw file (lineage)
    )  # end of the select
