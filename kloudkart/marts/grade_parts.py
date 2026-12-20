# Building blocks of promotion grading: the 95 % range of the retail lift, the pending share and the plain-word reasons.
from pyspark.sql import (  # Column type hint; F is Spark's built-in function library
    Column,
)
from pyspark.sql import functions as F

from .consts import T95  # the Student t table for the 95 % range


def _pending() -> Column:  # share of the window's revenue still pending (0 when unknown)
    """Returns the share of a promotion's revenue still pending as a column, treating NULL as 0."""
    return F.coalesce(F.col("pending_share"), F.lit(0.0))  # NULL becomes 0.0


def _range() -> tuple[Column, Column, Column]:  # (baseline days n, lift_low, lift_high)
    """Returns the baseline day count and the low and high ends of the 95 percent retail lift range as columns."""
    n = F.col("baseline_days")  # number of comparable ordinary days
    t = F.coalesce(F.create_map(*[F.lit(x) for kv in T95.items() for x in kv])[n - 1],  # t value for n-1 degrees of freedom ...
                   F.lit(1.96))  # ... or the normal value when the table has none
    margin = t * F.col("base_retail_net_sd") / F.sqrt(n.cast("double"))  # t * sd / sqrt(n)
    base = F.col("base_retail_net_ghs")  # baseline mean of retail net revenue
    retail = F.col("retail_net_ghs").cast("double")  # the promotion's retail net revenue
    low = F.when((n >= 2) & (base + margin > 0), retail / (base + margin) - 1)  # lift against the high end of the baseline
    high = F.when((n >= 2) & (base - margin > 0), retail / (base - margin) - 1)  # lift against the low end (NULL if it reaches 0)
    return n, low, high  # the three expressions
