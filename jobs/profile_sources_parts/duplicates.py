# Checks F-04 (duplicate event ids): how many copies exist and whether the copies differ in payload.
from pyspark.sql import Window  # window specification for per-id counts
from pyspark.sql import functions as F  # column helpers

from kloudkart import transform as X  # the event payload column list

from .results import record, rows  # result store


def duplicates(ev) -> None:  # records duplicate-event findings
    """Records how many copies each duplicated event id has, whether copies differ, and when they occurred."""
    w = Window.partitionBy("event_id")  # all copies of one event id
    dup = (ev.withColumn("n", F.count(F.lit(1)).over(w))  # copies per event id
             .withColumn("h", F.xxhash64(*X._EVENT_PAYLOAD))  # hash of the payload
             .withColumn("variants", F.size(F.collect_set("h").over(w)))  # distinct payloads per event id
             .filter("n > 1"))  # keeps duplicated ids only
    record("duplicate_event_ids", rows(  # duplicates by copy count and payload variants
        dup.groupBy("n", "variants").agg(F.countDistinct("event_id").alias("event_ids"),  # event ids affected
                                         F.count("*").alias("rows"))))  # rows affected
    record("duplicate_rows_by_event_day_and_arrival", rows(  # where the duplicates sit in time
        dup.groupBy(F.to_date("event_ts").alias("event_day"), "arrival_partition")  # by event day and arrival folder
           .count().orderBy("event_day", "arrival_partition")))  # counted and ordered
