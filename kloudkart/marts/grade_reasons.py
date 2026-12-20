# The plain-word reasons a promotion figure is less trustworthy (little baseline, pending revenue, corrections, bulk buyer).
from pyspark.sql import (  # Column type hint; F is Spark's built-in function library
    Column,
)
from pyspark.sql import functions as F

from .consts import MAX_FIRM_PENDING_SHARE, MIN_FIRM_BASELINE_DAYS  # trust thresholds
from .grade_parts import _pending  # share of revenue still pending


def _reasons(n: Column, low: Column) -> Column:  # array of every reason that applies, in plain words
    """Returns an array column listing, in plain words, every reason a promotion's figure is less trustworthy."""
    pending = _pending()  # share still pending
    bulk_share = F.when(F.col("net_ghs") > 0,  # share of revenue from the bulk buyer, only when revenue is positive
                        F.col("bulk_net_ghs").cast("double") / F.col("net_ghs").cast("double"))  # bulk revenue / total revenue

    def pct(c):  # formats a share as a whole percentage
        """Formats a share between 0 and 1 as a whole-number percentage string column."""
        return F.format_number(c * 100, 0)  # e.g. 0.37 -> "37"

    return F.array_compact(F.array(  # array without the NULL (non-applicable) entries
        F.when(n == 0, F.lit("no comparable ordinary day (same weekday, same season, no "  # no baseline at all
                             "other promotion) within 5 weeks")),  # second half of that sentence
        F.when((n > 0) & (n < MIN_FIRM_BASELINE_DAYS),  # fewer days than needed for a firm baseline
               F.concat(F.lit("only "), n.cast("string"), F.lit(" comparable ordinary day(s)"))),  # says how many days there were
        F.when(n == 1, F.lit("one comparable day: no range can be given")),  # a single day gives no spread
        F.when((n >= 2) & low.isNotNull() & (low <= 0),  # the lower end of the lift range is not above zero
               F.lit("the range includes no effect at all")),  # the lift could be zero
        F.when(pending > MAX_FIRM_PENDING_SHARE,  # too much revenue not yet final
               F.concat(pct(pending), F.lit(" % of the window's revenue is still pending "  # says how much is pending ...
                                            "(not yet delivered, cancelled or returned)"))),  # ... and what pending means
        F.when(F.col("corrections_applied") > 0,  # Finance corrected some lines
               F.concat(F.col("corrections_applied").cast("string"),  # how many lines ...
                        F.lit(" line(s) carry Finance's corrected discount"))),  # ... carry the corrected discount
        F.when(bulk_share > 0.05,  # bulk buyer is a noticeable part of the revenue
               F.concat(pct(bulk_share), F.lit(" % of the window's revenue came from the bulk "  # says how much came from bulk ...
                                               "buyer (excluded from the retail lift)"))),  # ... and that the retail lift excludes it
    ))  # end of the reasons array
