# Picks the sample (the latest SAMPLE_MONTHS months of events), the 90-day window and the promotion used by the queries.
import datetime as dt  # date arithmetic

from pyspark.sql import functions as F  # column functions

from .settings import SAMPLE_MONTHS  # how many months to sample


def load_sample(spark, s):  # returns first_month, end, sample, q90 and promo
    """Picks the latest months of events as the sample; returns first month, end, sample, 90-day start, a promotion."""
    events = spark.table(s.table("events"))  # the curated events table of this environment
    end = events.agg(F.max("event_ts")).first()[0]  # newest event timestamp
    first_month = ((end.replace(day=1) - dt.timedelta(days=31 * (SAMPLE_MONTHS - 1)))  # about six months back
                   .replace(day=1, hour=0, minute=0, second=0, microsecond=0))  # snapped to midnight of the first of that month
    sample = events.filter(F.col("event_ts") >= F.lit(first_month))  # the events that get copied into each variant
    q_end = end.replace(hour=0, minute=0, second=0, microsecond=0)  # midnight of the newest day
    q90 = q_end - dt.timedelta(days=90)  # start of the 90-day query window
    promo = (spark.table(s.table("promotions")).filter(  # promotions of this environment
        (F.col("starts_at") >= F.lit(first_month)) & (F.col("category") != "ALL"))  # inside the sample, not the all-category ones
        .orderBy("starts_at").first())  # the earliest such promotion
    return first_month, end, sample, q90, promo  # everything the experiment needs
