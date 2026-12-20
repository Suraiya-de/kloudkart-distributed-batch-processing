# Hourly activity mart: events and order revenue per hour and category, on a complete grid with zeros for quiet hours.
from pyspark.sql import (  # DataFrame for type hints; F is Spark's built-in function library
    DataFrame,
)
from pyspark.sql import functions as F

from .hourly_events import _events_hourly  # event counts per hour and category
from .hourly_grid import _hour_grid  # complete hour x category grid
from .hourly_orders import _orders_hourly  # order metrics per hour and category


def hourly_activity(events: DataFrame, order_lines: DataFrame, bulk: DataFrame,  # builds the hourly mart for the scope
                    scope: str | None, run_id: str) -> DataFrame:  # scope = month (yyyy-MM) or None for everything
    """Builds the hourly mart: event and order metrics per hour and category on a full grid, zeros for quiet hours."""
    e = _events_hourly(events, scope)  # event side of the mart
    o = _orders_hourly(order_lines, bulk, scope)  # order side of the mart
    # Complete grid: every hour x category, so quiet hours are zeros, not gaps.
    grid = _hour_grid(events, order_lines, scope)  # one row per hour and category
    dec0 = F.lit(0).cast("decimal(18,2)")  # typed zero for money columns
    zero_long = ["views", "searches", "cart_adds", "wishlists", "purchase_events", "orders",  # integer columns to zero-fill ...
                 "bulk_orders", "order_lines", "units", "corrected_lines"]  # ... continued
    zero_dec = ["gross_ghs", "discount_ghs", "net_ghs", "bulk_net_ghs", "returned_net_ghs",  # money columns to zero-fill ...
                "cancelled_net_ghs", "pending_net_ghs"]  # ... continued
    out = grid.join(e, ["hour_start", "category"], "left").join(o, ["hour_start", "category"], "left")  # attach both sides
    out = out.fillna(0, subset=zero_long)  # missing integer metrics become 0
    for c in zero_dec:  # each money column
        out = out.withColumn(c, F.coalesce(F.col(c), dec0))  # missing money becomes a typed 0.00
    return out.select("hour_start", "category", *zero_long[:5], "orders", "bulk_orders",  # key and the five event counts, then orders
                      "order_lines", "units", *zero_dec, "corrected_lines",  # line and unit counts, money columns, corrections
                      F.lit(run_id).alias("ingest_run_id"))  # the run that wrote the rows
