# Window sums over the hourly mart: inside each promotion window, the next 24 h, and the same clock windows on baseline days.
from pyspark.sql import (  # DataFrame for type hints; F is Spark's built-in function library
    DataFrame,
)
from pyspark.sql import functions as F

METRICS = ["views", "cart_adds", "purchase_events", "orders", "bulk_orders", "units",  # hourly columns summed per window ...
           "gross_ghs", "discount_ghs", "net_ghs", "bulk_net_ghs", "pending_net_ghs",  # ... money columns ...
           "corrected_lines"]  # ... and Finance-corrected lines


def _shift(c, days):  # moves a timestamp column by a number of days (a column or literal)
    """Returns a timestamp column moved forward by a number of days (a column or a literal)."""
    return c + F.make_dt_interval(days=days)  # timestamp plus a day interval


def _window_sum(h: DataFrame, frame: DataFrame, start, end, key: list[str], suffix=""):  # sums hourly metrics inside a window
    """Sums the hourly metrics of each row's category for hours inside [start, end), grouped by the given key."""
    j = frame.join(h, (h.category == frame.scope_category)  # hourly rows of the promotion's category ...
                   & (h.hour_start >= start) & (h.hour_start < end))  # ... that start inside [start, end)
    return j.groupBy(*key).agg(*[F.sum(m).alias(m + suffix) for m in METRICS])  # one sum per metric, per key


def _baseline(h: DataFrame, pp: DataFrame, cand: DataFrame) -> DataFrame:  # per promotion: mean over its baseline days
    """Averages the same clock window across each promotion's baseline days and returns means and spread."""
    bd = (pp.join(cand, "promo_code").withColumn("b_start", _shift(F.col("starts_at"), F.col("off")))  # window start on each baseline day
          .withColumn("b_end", _shift(F.col("ends_at"), F.col("off"))))  # window end on each baseline day
    b_in = _window_sum(h, bd, bd.b_start, bd.b_end, ["promo_code", "baseline_date"])  # the same clock window on each baseline day
    b_next = _window_sum(h, bd, bd.b_end, _shift(bd.b_end, F.lit(1)), ["promo_code", "baseline_date"],  # the 24 h after that window
                         "_next24")  # suffix marking the next-24-hours columns
    return (b_in.join(b_next, ["promo_code", "baseline_date"])  # both measures per promotion and baseline day
            .groupBy("promo_code").agg(  # average across the baseline days of each promotion
                F.count("*").alias("baseline_days"),  # how many comparable days there were
                *[F.avg(F.col(m).cast("double")).alias("base_" + m) for m in METRICS],  # mean of each metric
                F.avg(F.col("net_ghs_next24").cast("double")).alias("base_next_24h_net_ghs"),  # mean net revenue of the next 24 h
                F.avg((F.col("net_ghs") - F.col("bulk_net_ghs")).cast("double"))  # mean net revenue without the bulk buyer ...
                 .alias("base_retail_net_ghs"),  # ... named base_retail_net_ghs
                F.stddev_samp((F.col("net_ghs") - F.col("bulk_net_ghs")).cast("double"))  # spread of that revenue across days ...
                 .alias("base_retail_net_sd")))  # ... named base_retail_net_sd
