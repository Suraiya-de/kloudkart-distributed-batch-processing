# Settles the one hour the gateway clock-skew rule cannot decide, using the order's own purchase events (F-03).
import datetime as dt  # date arithmetic for the ambiguous hour

from pyspark.sql import (  # DataFrame for type hints; F is Spark's built-in function library
    DataFrame,
)
from pyspark.sql import functions as F

from .. import config as C  # project configuration (skew channel, end date, size)


# An app order recorded between 00:00 and 01:00 on the day after the defect ended is either a late-evening order from the last
# affected day (an hour ahead) or a just-after-midnight order from the first fixed day. The export cannot tell; the order's own
# purchase events can: they precede the real order time by 5-60 seconds. Only these few orders (69 in cohort_1) are looked up.
def resolve_skew_boundary(orders: DataFrame, purchases: DataFrame) -> DataFrame:  # fixes the ambiguous hour from purchase events
    """Decides the ambiguous hour after the clock-skew period using each order's purchase events, fixing order_ts."""
    lo = dt.datetime.combine(C.GATEWAY_SKEW_UNTIL + dt.timedelta(days=1), dt.time())  # start of the ambiguous hour
    hi = lo + dt.timedelta(seconds=C.GATEWAY_SKEW_SECONDS)  # end of the ambiguous hour (exclusive)
    amb = ((F.col("channel") == C.GATEWAY_SKEW_CHANNEL)  # only the affected channel ...
           & (F.col("order_ts_recorded") >= F.lit(lo)) & (F.col("order_ts_recorded") < F.lit(hi)))  # ... recorded in that hour
    last_buy = (purchases  # latest purchase event per order near the boundary
                .filter((F.col("event_ts") >= F.lit(lo - dt.timedelta(hours=2)))  # from two hours before the hour ...
                        & (F.col("event_ts") < F.lit(hi)))  # ... until its end
                .groupBy("order_id").agg(F.max("event_ts").alias("_last_buy")))  # newest purchase event of each order
    j = orders.join(F.broadcast(last_buy), "order_id", "left")  # attach it to the orders (small broadcast side)
    recorded_ok = amb & (F.unix_timestamp("order_ts_recorded")  # recorded time was right if it follows the purchase ...
                         - F.unix_timestamp("_last_buy")).between(0, 120)  # ... by 0-120 seconds
    return (j.withColumn("order_ts", F.when(recorded_ok, F.col("order_ts_recorded"))  # use the recorded time when it was right
                         .otherwise(F.col("order_ts")))  # otherwise keep the rule-based corrected time
             .withColumn("ts_correction_seconds", F.when(recorded_ok, F.lit(0))  # no correction was needed in that case
                         .otherwise(F.col("ts_correction_seconds")))  # otherwise keep the correction already computed
             .drop("_last_buy"))  # remove the helper column
