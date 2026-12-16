# Checks F-01 (event vocabulary split by platform) and the days with no events or no orders.
from pyspark.sql import functions as F  # column and aggregate helpers

from kloudkart import config as C  # history start and end dates

from .results import record, rows  # result store


def vocab_and_dark_days(spark, ev, orders) -> None:  # records vocabulary, platform eras and dark days
    """Records event names by platform, platform active periods, and days with no events or no orders."""
    record("event_types_by_platform", rows(  # which event names each platform uses
        ev.groupBy("source_system", "source_event_type").count()  # counts per platform and name
          .orderBy("source_system", "source_event_type")))  # stable ordering
    record("platform_eras", rows(  # when each platform was active
        ev.groupBy("source_system").agg(F.min("event_ts").alias("first"),  # first event time
                                        F.max("event_ts").alias("last"),  # last event time
                                        F.count("*").alias("rows"))))  # event count

    daily = ev.groupBy(F.to_date("event_ts").alias("d")).count()  # events per day
    cal = spark.sql(f"SELECT explode(sequence(DATE'{C.HISTORY_START}', DATE'{C.HISTORY_END}')) d")  # every calendar day of the history
    record("days_without_events", rows(cal.join(daily, "d", "left_anti").orderBy("d")))  # days with no events at all
    od = orders.groupBy(F.to_date("order_ts").alias("d")).count()  # order lines per day
    record("days_without_orders", rows(cal.join(od, "d", "left_anti").orderBy("d")))  # days with no orders at all
