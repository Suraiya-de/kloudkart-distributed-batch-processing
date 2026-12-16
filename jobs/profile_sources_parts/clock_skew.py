# Checks F-03 (gateway clock skew): order time versus the matching purchase event, before and after correction.
from pyspark.sql import functions as F  # column helpers

from .results import record, rows  # result store


def clock_skew(ev, orders) -> None:  # records clock-skew findings
    """Records how far order times sit from the matching purchase event, before and after the clock correction."""
    buys = (ev.filter("event_type = 'purchase'").groupBy("order_id")  # purchase events per order
              .agg(F.max("event_ts").alias("last_purchase_event")))  # time of the last one
    lines1 = orders.dropDuplicates(["order_id"])  # one row per order
    j = lines1.join(buys, "order_id", "left").withColumn(  # attaches the purchase event time
        "offset_s", F.unix_timestamp("order_ts_recorded") - F.unix_timestamp("last_purchase_event"))  # recorded minus event, seconds
    record("orders_without_purchase_events", j.filter("last_purchase_event IS NULL").count())  # orders with no purchase event
    record("order_minus_purchase_event_seconds_by_month_channel", rows(  # offset distribution per month and channel
        j.groupBy(F.date_format("order_ts_recorded", "yyyy-MM").alias("month"), "channel")  # per month and channel
         .agg(F.expr("percentile(offset_s, array(0.0, 0.5, 1.0))").alias("min_median_max"),  # smallest, median and largest offset
              F.count("*").alias("orders"))  # orders in the group
         .orderBy("month", "channel"), 100))  # ordered, at most 100 groups
    jc = j.withColumn("offset_after_fix", F.unix_timestamp("order_ts")  # corrected order time
                      - F.unix_timestamp("last_purchase_event"))  # minus the purchase event time
    record("offset_after_correction_outside_5_to_60s", rows(  # orders still off after correction
        jc.filter("offset_after_fix NOT BETWEEN 5 AND 60")  # outside the expected 5-60 seconds
          .groupBy("channel", "ts_correction_seconds").count()))  # by channel and correction applied
    record("purchase_events_vs_order_lines", {  # purchase events versus order lines, after de-duplication
        "purchase_events_dedup": ev.filter("event_type = 'purchase'")  # distinct purchase events
                                   .dropDuplicates(["event_id"]).count(),  # by event id
        "order_lines_dedup": orders.dropDuplicates(["order_id", "line_no"]).count(),  # distinct order lines
    })  # end of the comparison
