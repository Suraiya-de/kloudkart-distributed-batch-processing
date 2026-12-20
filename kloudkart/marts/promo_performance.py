# Promotion performance mart: each promotion's window against the mean of comparable ordinary days, graded for trust.
from pyspark.sql import (  # types and Spark's built-in function library
    DataFrame,
    SparkSession,
)
from pyspark.sql import functions as F

from .grade import grade_promotions  # confidence grading of each promotion's figures
from .promo_assemble import (
    _assemble,  # joins window sums and baseline means into the final columns
)
from .promo_inputs import (  # promotion frame and comparable baseline days
    _baseline_candidates,
    _promo_frame,
)
from .promo_windows import (  # window sums over the hourly mart
    METRICS,
    _baseline,
    _shift,
    _window_sum,
)


def promo_performance(spark: SparkSession, promos: DataFrame, hourly: DataFrame,  # returns (performance, baseline days)
                      run_id: str) -> tuple[DataFrame, DataFrame]:  # run id stamped on every row
    """Builds the promotion mart and the baseline-days table; returns both, with each promotion graded for trust."""
    p = _promo_frame(promos)  # promotions with start day and hours
    cand = _baseline_candidates(spark, promos, p)  # comparable ordinary days per promotion
    baseline_days = cand.select("promo_code", "baseline_date",  # the promo_baseline_days table: which days were used ...
                                F.lit(run_id).alias("ingest_run_id"))  # ... stamped with the run id
    h = hourly.select("hour_start", "category", *METRICS)  # only the hourly columns that are summed
    pp = p.withColumn("scope_category", F.col("category"))  # category whose hourly rows each promotion sums
    # Inside the promotion window, and the 24 h after it (pull-forward check).
    inside = _window_sum(h, pp, pp.starts_at, pp.ends_at, ["promo_code"])  # sums inside the promotion window
    after = _window_sum(h, pp, pp.ends_at, _shift(pp.ends_at, F.lit(1)), ["promo_code"], "_next24")  # sums in the 24 h after it
    # The same clock windows on each baseline day, then averaged across days.
    base = _baseline(h, pp, cand)  # baseline means per promotion
    out = _assemble(p, inside, after, base, run_id)  # one row per promotion with lifts and increments
    return grade_promotions(out).drop("base_retail_net_sd", "bulk_net_ghs"), baseline_days  # graded result, helpers removed
