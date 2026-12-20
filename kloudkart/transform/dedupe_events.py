# One row per event_id, window-based: keeps the first-arriving copy and stops the job on conflicting duplicates (F-04).
from pyspark.sql import (  # DataFrame hint, Window for per-id grouping, F for built-ins
    DataFrame,
    Window,
)
from pyspark.sql import functions as F

from .consts import (
    _EVENT_PAYLOAD,  # the columns whose hash identifies the content of an event
)


# One row per event_id (F-04: the platform re-sent three days of events). The copy that arrived first is kept, deterministically
# (arrival folder, then file name), so a one-month reprocess picks the same row as a full rebuild. `copies_received` counts the
# copies, which the reconciliation reports as removed duplicates. Same id with different content stops the job (raise_error).
def dedupe_events(df: DataFrame) -> DataFrame:  # window-based de-duplication of events
    """Keeps the first-arriving copy of each event_id and raises an error if copies differ in content."""
    w = Window.partitionBy("event_id")  # all copies of one event
    w_ord = w.orderBy("arrival_partition", "source_file")  # arrival order within the event
    h = F.xxhash64(*_EVENT_PAYLOAD)  # content hash of an event's payload columns
    return (df  # start of the transformation chain
            .withColumn("_h", h)  # hash of each copy
            .withColumn("copies_received", F.count(F.lit(1)).over(w).cast("int"))  # how many copies arrived
            .withColumn("_conflict", F.min("_h").over(w) != F.max("_h").over(w))  # true when copies differ in content
            .withColumn("_rn", F.row_number().over(w_ord))  # 1 for the copy that arrived first
            # The guard sits inside the filter so the optimiser cannot prune it.
            .filter((F.col("_rn") == 1) & F.when(F.col("_conflict"), F.raise_error(F.concat(  # keep first copy; fail on conflicts
                F.lit("conflicting duplicate: event_id "), F.col("event_id"),  # error message start and the offending id
                F.lit(" arrived more than once with different content"))))  # error message end
                .otherwise(F.lit(True)))  # no conflict: the guard is true
            .drop("_h", "_rn", "_conflict"))  # remove the helper columns
