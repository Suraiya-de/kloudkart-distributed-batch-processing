# Event checks: arrival lateness within the reprocess window, view share, and price inside the list-price band.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from pyspark.sql import functions as F  # Spark column functions

from .. import config as C  # arrival-lateness margin
from .ratio import _ratio  # safe ratio


def event_checks(ev, products, check) -> None:  # runs the event checks against the staged events in scope
    """Records checks on staged events: arrival lateness, share of views, and price within the list-price band."""
    # -- one pass over events in scope
    e = ev.join(F.broadcast(products.select("product_id", "list_price_ghs")),  # attach list prices (small table)
                "product_id", "left").agg(  # keep events without a product
        F.count("*").alias("n"),  # events in scope
        F.max(F.when(F.length("arrival_partition") == 10,  # day-partitioned (platform) arrivals only
                     F.datediff(F.to_date("arrival_partition"), F.col("event_date"))))  # days between event and arrival
         .alias("max_days_late"),  # worst lateness in days
        F.max(F.when(F.length("arrival_partition") == 7, F.months_between(  # month-partitioned (legacy) arrivals only
            F.to_date(F.concat("arrival_partition", F.lit("-01"))),  # first day of the arrival month
            F.trunc("event_date", "month")))).alias("max_legacy_months_late"),  # months between event and arrival
        F.sum((F.col("event_type") == "view").cast("int")).alias("views"),  # number of view events
        F.sum(F.col("price_ghs").isNotNull().cast("int")).alias("priced"),  # events that carry a price
        F.sum((F.col("price_ghs").between(F.col("list_price_ghs") * 0.5,  # price at least half the list price
                                          F.col("list_price_ghs"))).cast("int"))  # and at most the list price
         .alias("price_ok"),  # events with a plausible price
    ).first()  # one result row
    check("arrival_lateness_within_window", "error", e["max_days_late"],  # name, severity, observed
          C.ARRIVAL_LATENESS_DAYS,  # threshold
          (e["max_days_late"] or 0) <= C.ARRIVAL_LATENESS_DAYS  # platform lateness within the margin
          and (e["max_legacy_months_late"] or 0) <= 1,  # legacy lateness at most one month
          "a single-month reprocess only reads this many days of later arrivals")  # explanation
    check("views_share_of_events", "warn", _ratio(e["views"], e["n"]), 0.5,  # name, severity, observed, threshold
          _ratio(e["views"], e["n"]) >= 0.5, "a vocabulary change would collapse this")  # verdict and explanation
    price_share = _ratio(e["price_ok"], e["priced"])  # share of priced events with a plausible price
    check("event_price_within_list_price_band", "error", price_share, 0.99,  # name, severity, observed, threshold
          price_share >= 0.99, "shown price between 50% and 100% of list price")  # verdict and explanation
