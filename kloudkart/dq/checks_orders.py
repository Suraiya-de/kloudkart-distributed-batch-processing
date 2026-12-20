# Order-line checks: unit price matches the catalogue, no negative net revenue, pending share is bounded.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from pyspark.sql import functions as F  # Spark column functions

from .ratio import _ratio  # safe ratio


def order_checks(ol, products, check) -> None:  # runs the order-line checks against the staged lines in scope
    """Records checks on staged order lines: unit price matches catalogue, no negative net, bounded pending share."""
    # -- order lines
    o = ol.join(F.broadcast(products.select("product_id", "list_price_ghs")),  # attach list prices (small table)
                "product_id", "left").agg(  # keep lines without a product
        F.count("*").alias("n"),  # lines in scope
        F.sum(F.when(F.col("promo_code") == "FREEGIFT", F.col("unit_price_ghs") == 0)  # free gifts must cost nothing
              .otherwise(F.col("unit_price_ghs") == F.col("list_price_ghs")).cast("int"))  # others must match the catalogue
         .alias("price_ok"),  # lines with the expected price
        F.sum((F.col("net_ghs") < 0).cast("int")).alias("negative_net"),  # lines with negative net revenue
        F.sum((~F.col("status_is_final")).cast("int")).alias("pending"),  # lines whose status is not final
    ).first()  # one result row
    share = _ratio(o["price_ok"], o["n"])  # share of lines priced as expected
    check("order_unit_price_matches_catalogue", "error", share, 0.995, share >= 0.995,  # name, severity, observed, threshold, verdict
          "a unit or currency change in the export would break this")  # explanation
    check("no_negative_net_revenue", "error", o["negative_net"], 0, o["negative_net"] == 0)  # nothing may be negative
    check("pending_status_share", "warn", _ratio(o["pending"], o["n"]), 0.25,  # name, severity, observed, threshold
          _ratio(o["pending"], o["n"]) <= 0.25, "pending lines are counted as booked revenue")  # verdict and explanation
