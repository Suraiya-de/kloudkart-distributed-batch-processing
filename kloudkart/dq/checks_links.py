# Cross-checks: orders must link to purchase events and agree with their clock (validates the clock fix).
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from pyspark.sql import functions as F  # Spark column functions

from .ratio import _ratio  # safe ratio


def link_checks(ev, ol, check) -> None:  # runs the order-to-event checks
    """Records checks that orders have a purchase event and that order time is within 2 minutes of that event."""
    # -- orders agree with their own purchase events (validates the clock fix)
    buys = ev.filter("event_type = 'purchase'").groupBy("order_id").agg(  # purchase events per order
        F.max("event_ts").alias("last_buy"))  # latest purchase time
    orders = ol.groupBy("order_id").agg(F.max("order_ts").alias("order_ts"))  # one row per order
    lk = orders.join(buys, "order_id", "left").agg(  # link each order to its purchase events
        F.count("*").alias("orders"),  # orders in scope
        F.sum(F.col("last_buy").isNull().cast("int")).alias("unlinked"),  # orders with no purchase event
        F.sum((~(F.unix_timestamp("order_ts") - F.unix_timestamp("last_buy"))  # seconds between event and order
               .between(0, 120)).cast("int")).alias("off_clock"),  # orders outside the two-minute window
    ).first()  # one result row
    unlinked = _ratio(lk["unlinked"], lk["orders"])  # share of orders with no purchase event
    check("orders_have_purchase_events", "error", unlinked, 0.01, unlinked <= 0.01)  # almost every order has events
    off = _ratio(lk["off_clock"], lk["orders"])  # share of orders whose clock disagrees
    check("order_ts_within_2_min_of_purchase_event", "error", off, 0.001, off <= 0.001,  # name, severity, observed, threshold, verdict
          "catches a new clock skew or a wrong correction window")  # explanation
