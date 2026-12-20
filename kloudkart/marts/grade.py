# Grades how far each promotion's headline figure can be trusted (confidence, 95 % lift range, reasons) - ADR-005.
from pyspark.sql import (  # DataFrame for type hints; F is Spark's built-in function library
    DataFrame,
)
from pyspark.sql import functions as F

from .consts import MAX_FIRM_PENDING_SHARE, MIN_FIRM_BASELINE_DAYS  # trust thresholds
from .grade_parts import _pending, _range  # range and pending share builders
from .grade_reasons import _reasons  # plain-word reasons builder


# retail_net_lift_low / _high: 95 % range of the retail lift from how much the comparable ordinary days disagree (baseline mean
# +- t * sd / sqrt(n)); _high is NULL when the lower end of the baseline could be zero or less. confidence: firm (enough days,
# settled, range above zero), provisional (lift clear but over a quarter of revenue pending), weak (under 4 comparable days or the
# range includes "no effect"), not_measurable (no comparable day). confidence_reasons: every reason that applies, in plain words.
def grade_promotions(perf: DataFrame) -> DataFrame:  # adds range, confidence and reasons to the promotion table
    """Adds a 95 percent lift range, a confidence grade and plain-word reasons to each promotion row."""
    n, low, high = _range()  # baseline days and the two ends of the lift range
    pending = _pending()  # share of the window's revenue still pending
    reasons = _reasons(n, low)  # plain-word reasons
    confidence = (F.when(n == 0, "not_measurable")  # no comparable day at all
                  .when((n < MIN_FIRM_BASELINE_DAYS) | (low <= 0), "weak")  # too few days, or the range includes no effect
                  .when(pending > MAX_FIRM_PENDING_SHARE, "provisional")  # clear lift but the figure will still move
                  .otherwise("firm"))  # everything settled
    return (perf.withColumn("retail_net_lift_low", low)  # lower end of the lift range
                .withColumn("retail_net_lift_high", high)  # upper end of the lift range
                .withColumn("confidence", confidence)  # the grade
                .withColumn("confidence_reasons", reasons))  # the reasons behind it
