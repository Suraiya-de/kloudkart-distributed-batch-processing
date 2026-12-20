# One pass over the raw events that yields both row accounting and the duplicate list, using two grouping sets.
from pyspark.sql import (  # Column/DataFrame type hints; F is Spark's built-in function library
    Column,
    DataFrame,
)
from pyspark.sql import functions as F

from .consts import (
    _EVENT_PAYLOAD,  # the columns whose hash identifies the content of an event
)


# One row per accounting group (_acct = 1) and per duplicated id (_acct = 0). Accounting: rows per (period_month, reject_reason),
# every raw row, checked against the Parquet footers. Duplicates: as find_duplicates, in-scope valid ids seen more than once,
# the copy to keep, the number of copies. A single aggregate with two grouping sets decodes the raw files once instead of twice
# (the dominant cost of a rebuild; runtime_report.md); the result is small (~430 k ids + accounting rows): checkpoint it once.
def scan_event_keys(checked: DataFrame, in_scope: Column) -> DataFrame:  # combined accounting and duplicate scan
    """Makes one pass producing row-accounting counts and the duplicated event ids; raises if copies differ."""
    h = F.xxhash64(*_EVENT_PAYLOAD)  # content hash of an event's payload columns
    key = F.when(F.col("reject_reason").isNull() & in_scope, F.col("event_id"))  # id only for valid in-scope rows, else NULL
    narrow = checked.select(key.alias("k_id"), h.alias("_h"), "file_seq",  # narrow frame: key, hash, file number ...
                            "period_month", "reject_reason")  # ... and the accounting columns
    agg = (narrow.groupingSets([["k_id"], ["period_month", "reject_reason"]],  # set 1: per event id; set 2: per month and reason
                               "k_id", "period_month", "reject_reason")  # all grouping columns of the two sets
           .agg(F.grouping("k_id").alias("_acct"),  # 1 on accounting rows (k_id not grouped), 0 on duplicate rows
                F.count(F.lit(1)).alias("n"),  # rows in the group
                F.min("_h").alias("_h1"), F.max("_h").alias("_h2"),  # equal hashes mean identical copies
                F.min("file_seq").alias("keep_seq"))  # earliest-arriving file is the copy to keep
           .filter((F.col("_acct") == 1) | (F.col("k_id").isNotNull() & (F.col("n") > 1))))  # accounting rows, or real duplicates
    # A duplicate whose copies differ stops the job (see find_duplicates).
    agg = agg.filter(F.when((F.col("_acct") == 0) & (F.col("_h1") != F.col("_h2")),  # duplicate rows whose hashes differ
                            F.raise_error(F.concat(  # stop the job with a message naming the event
                                F.lit("conflicting duplicate: event_id "), F.col("k_id"),  # error message start and the id
                                F.lit(" arrived more than once with different content"))))  # error message end
                     .otherwise(F.lit(True)))  # everything else passes
    return agg  # the small combined result
