# Checks F-07 (arrival lag): how late events land in their arrival folders and whether they cross a month.
from pyspark.sql import functions as F  # column helpers

from kloudkart import transform as X  # arrival time upper bound helper

from .results import record, rows  # result store


def arrival_lag(ev) -> None:  # records arrival lag findings
    """Records how late events land in their arrival folders and how many are filed in a different month."""
    lag = ev.withColumn("lag_h", (F.unix_timestamp(X._arrival_upper_bound(F.col("arrival_partition")))  # latest arrival time of the folder
                                  - F.unix_timestamp("event_ts")) / 3600)  # minus event time, in hours
    plat = lag.filter("source_system = 'platform'").withColumn(  # platform events only
        "days_late", F.datediff(F.to_date("arrival_partition"), F.to_date("event_ts")))  # days between event and folder
    record("platform_arrival_days_late", rows(  # distribution of lateness
        plat.groupBy("days_late").count().orderBy("days_late")))  # events per lateness in days
    record("legacy_events_filed_in_later_month", rows(  # legacy events filed in another month
        lag.filter("source_system = 'legacy'").groupBy(  # legacy events only
            (F.date_format("event_ts", "yyyy-MM") != F.col("arrival_partition")).alias("other_month"))  # event month vs folder month
        .count()))  # events in each case
    record("events_in_a_different_month_than_their_arrival_folder", rows(  # all events crossing a month boundary
        ev.groupBy((F.date_format("event_ts", "yyyy-MM")  # month of the event
                    != F.substring("arrival_partition", 1, 7)).alias("crosses_month")).count()))  # vs month of the folder
