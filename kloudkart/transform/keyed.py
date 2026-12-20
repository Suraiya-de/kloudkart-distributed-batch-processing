# Consumes the scan result: splits it into accounting rows and duplicates, de-duplicates by key, and fixes the curated columns.
from pyspark.sql import (  # DataFrame for type hints; F is Spark's built-in function library
    DataFrame,
)
from pyspark.sql import functions as F


def split_event_keys(scanned: DataFrame) -> tuple[list, DataFrame]:  # (accounting rows as dicts, duplicates frame) from the scan
    """Splits the scan result into accounting rows (list of dicts) and a frame of duplicated event ids."""
    acct = [{"period_month": r["period_month"], "reject_reason": r["reject_reason"],  # one dict per accounting row ...
             "count": r["n"]}  # ... carrying the raw row count
            for r in scanned.filter("_acct = 1").collect()]  # collected to the driver: only a few hundred rows
    dups = scanned.filter("_acct = 0").select(  # the duplicate rows as a frame
        F.col("k_id").alias("event_id"), "keep_seq",  # event id and the file number of the copy to keep
        F.col("n").cast("int").alias("copies_received"))  # number of copies that arrived
    return acct, dups  # accounting list and duplicates frame


# Keeps every event that arrived once, and the first-arriving copy of the rest.
def dedupe_events_keyed(valid: DataFrame, dups: DataFrame) -> DataFrame:  # de-duplication using the small duplicates frame
    """Keeps events seen once and the first-arriving copy of duplicated ones, using the small duplicates frame."""
    j = valid.join(F.broadcast(dups), "event_id", "left")  # attach keep_seq and copies to duplicated ids only
    return (j.filter(F.col("keep_seq").isNull() | (F.col("file_seq") == F.col("keep_seq")))  # unique rows, or the copy to keep
             .withColumn("copies_received", F.coalesce("copies_received", F.lit(1)))  # events never duplicated arrived once
             .drop("keep_seq"))  # the helper column is no longer needed


def finalise_events(df: DataFrame, run_id: str) -> DataFrame:  # selects the curated column order (must match kloudkart/tables/)
    """Selects the curated events columns in table order, adding event_date and the run id."""
    return df.select(  # explicit column list fixes the order
        "event_id", "event_ts", F.to_date("event_ts").alias("event_date"), "event_type",  # key, time, derived date, type
        "session_id", "customer_id", "product_id", "category", "price_ghs",  # who, what, how much
        "device", "city", "referrer", "order_id", "app_version",  # context columns
        "source_system", "source_event_type", "arrival_partition", "source_file",  # lineage columns
        "copies_received", F.lit(run_id).alias("ingest_run_id"),  # duplicate count and the run that wrote the row
    )  # end of the select
