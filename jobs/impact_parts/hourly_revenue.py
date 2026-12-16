# Hourly retail revenue under each variant definition (each variant reintroduces exactly one data problem).
from pyspark.sql import DataFrame  # type of the frames handled here
from pyspark.sql import functions as F  # column helpers

from kloudkart.marts import bulk_buyers  # flags bulk (reseller) customers

from .hourly_common import _with_all  # adds the whole-site rows
from .variants import REVENUE_VARIANTS  # names of the revenue variants


def hourly_revenue_variants(lines: DataFrame) -> DataFrame:  # Hourly retail revenue under each variant definition
    """Returns hourly retail revenue per category and whole site, one column per variant that reintroduces a problem."""
    bulk = bulk_buyers(lines)  # customers whose orders look like resale
    ol = (lines.join(F.broadcast(bulk), "customer_id", "left")  # attaches the bulk-buyer flag
          .withColumn("is_bulk", F.coalesce("is_bulk", F.lit(False))))  # False when not a bulk buyer
    booked = F.col("status").isin("delivered", "pending")  # lines that count as revenue
    retail = ~F.col("is_bulk")  # lines from ordinary customers
    net = F.col("net_ghs").cast("double")  # corrected net revenue of a line
    net_exported = (F.col("gross_ghs") - F.col("discount_ghs_exported")).cast("double")  # net using the uncorrected discount
    zero = F.lit(0.0)  # revenue contribution when a line does not count

    def when(cond, val):  # value if the condition holds, else zero
        """Returns val where the condition holds and 0.0 otherwise, so every variant column stays numeric."""
        return F.when(cond, val).otherwise(zero)  # keeps every variant column numeric

    # Everything bucketed by the true order time ...
    at_true = ol.withColumn("hour_start", F.date_trunc("hour", "order_ts")).select(  # hour of the true order time
        "hour_start", "category",  # grouping columns
        when(booked & retail, net).alias("correct"),  # the published definition
        when(booked, net).alias("reseller"),  # bulk buyers left in
        when(booked & retail, net * F.col("export_copies")).alias("reexport"),  # re-exported lines counted per copy
        F.lit(0.0).alias("clock_skew"),  # filled from the recorded time below
        when(booked & retail, net_exported).alias("finance"),  # corrections not applied
        when((booked | (F.col("status") == "returned")) & retail, net).alias("returned"),  # returned lines counted
        F.lit(0.0).alias("analyst"))  # filled from the recorded time below
    # ... except the variants that use the time the gateway recorded.
    at_recorded = ol.withColumn("hour_start", F.date_trunc("hour", "order_ts_recorded")).select(  # hour of the recorded time
        "hour_start", "category",  # grouping columns
        *[F.lit(0.0).alias(v) for v in REVENUE_VARIANTS if v not in ("clock_skew", "analyst")],  # zero for the other variants
        when(booked & retail, net).alias("clock_skew"),  # skewed order time
        # analyst: not cancelled, every copy, recorded time, exported discount, everyone
        when(F.col("status") != "cancelled", net_exported * F.col("export_copies")).alias("analyst"))  # all problems at once
    both = at_true.unionByName(at_recorded)  # one row set carrying both groups of variants
    return _with_all(both, [], REVENUE_VARIANTS)  # sums per hour and category plus whole site
