# Hourly event counts under each event-side variant (funnel figures, not revenue).
from pyspark.sql import DataFrame  # type of the frames handled here
from pyspark.sql import functions as F  # column helpers

from .hourly_common import _with_all  # adds the whole-site rows
from .variants import EVENT_VARIANTS  # names of the event variants


def hourly_event_variants(events: DataFrame) -> DataFrame:  # hourly view and purchase counts per variant
    """Returns hourly view and purchase event counts per category (and whole site) under each event variant."""
    t = F.col("event_type")  # shorthand for the event type column
    ev = events.withColumn("hour_start", F.date_trunc("hour", "event_ts")).select(  # hour of each event
        "hour_start", "category",  # grouping columns
        (t == "view").cast("long").alias("views"),  # every view event
        ((t == "view") & (F.col("source_system") == "legacy")).cast("long").alias("views_old_name"),  # views under the old name only
        (t == "purchase").cast("long").alias("purchase_events"),  # every purchase event
        F.when(t == "purchase", F.col("copies_received")).otherwise(0).cast("long")  # purchases counted once per received copy
         .alias("purchase_events_resent"))  # re-sent events counted twice
    return _with_all(ev, [], EVENT_VARIANTS)  # sums per hour and category plus whole site
