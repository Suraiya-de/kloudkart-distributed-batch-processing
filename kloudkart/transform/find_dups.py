# Finds duplicated event ids with a narrow aggregate: which copy to keep and how many arrived (cheap alternative to a window).
from pyspark.sql import (  # DataFrame for type hints; F is Spark's built-in function library
    DataFrame,
)
from pyspark.sql import functions as F

from .consts import (
    _EVENT_PAYLOAD,  # the columns whose hash identifies the content of an event
)


# Event ids that arrived more than once, the copy to keep, and how many came. Only event_id, a payload hash and a file number
# cross the shuffle (~30 bytes per row instead of ~100), all aggregates are fixed-width so Spark hash-aggregates with map-side
# combining instead of sorting 100 M full rows. The result (~430 k duplicated ids) is small enough to broadcast. Conflicting
# copies stop the job exactly as in dedupe_events.
def find_duplicates(valid: DataFrame) -> DataFrame:  # duplicated event ids with the file number to keep
    """Returns duplicated event ids with the file number to keep and copy count; raises if copies differ."""
    h = F.xxhash64(*_EVENT_PAYLOAD)  # content hash of an event's payload columns
    agg = (valid.select("event_id", h.alias("_h"), "file_seq")  # only the three narrow columns travel
           .groupBy("event_id")  # one group per event id
           .agg(F.count(F.lit(1)).cast("int").alias("copies_received"),  # number of copies that arrived
                F.min("_h").alias("_h1"), F.max("_h").alias("_h2"),  # smallest and largest hash: equal when all copies match
                F.min("file_seq").alias("keep_seq"))  # earliest-arriving file is the copy to keep
           .filter("copies_received > 1"))  # keep only ids that really were duplicated
    return (agg.filter(F.when(F.col("_h1") != F.col("_h2"), F.raise_error(F.concat(  # differing copies stop the job
                F.lit("conflicting duplicate: event_id "), F.col("event_id"),  # error message start and the offending id
                F.lit(" arrived more than once with different content"))))  # error message end
                .otherwise(F.lit(True)))  # no conflict: the guard is true
            .select("event_id", "keep_seq", "copies_received"))  # the final small result
