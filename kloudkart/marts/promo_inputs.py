# Inputs of the promotion analysis: the promotion frame with its hours, and the comparable ordinary baseline days.
from pyspark.sql import (  # types and Spark's built-in function library
    DataFrame,
    SparkSession,
)
from pyspark.sql import functions as F

from .. import config as C  # project configuration (history range, dark days)
from .consts import BASELINE_WEEKS  # how many weeks either side count as comparable
from .season import season  # retail season of a date


def _promo_frame(promos: DataFrame) -> DataFrame:  # promotions with their start day and duration in hours
    """Selects each promotion's details and adds its start date and length in whole hours."""
    return promos.select("promo_code", "promo_name", "category", "kind", "discount_pct",  # identity and type columns
                         "starts_at", "ends_at",  # the promotion window
                         F.to_date("starts_at").alias("promo_date"),  # day the promotion starts
                         ((F.unix_timestamp("ends_at") - F.unix_timestamp("starts_at")) / 3600)  # window length in hours ...
                         .cast("int").alias("hours"))  # ... as an integer


def _baseline_candidates(spark: SparkSession, promos: DataFrame, p: DataFrame) -> DataFrame:  # (promo, baseline day, offset) rows
    """Lists same-weekday, same-season ordinary days near each promotion (no promo or dark days) as baselines."""
    # Days touched by any promotion are never "ordinary".
    promo_days = promos.select(F.explode(F.sequence(  # every day any promotion touches ...
        F.to_date("starts_at"), F.to_date(F.col("ends_at") - F.expr("INTERVAL 1 SECOND"))))  # ... from start day to last day
        .alias("d")).distinct()  # one column of distinct days
    dark = spark.createDataFrame([(d,) for d in C.DARK_DAYS], "d date")  # days the site was dark
    excluded = promo_days.unionByName(dark).withColumn("_x", F.lit(True))  # days that can never be a baseline, with a marker
    offsets = spark.createDataFrame(  # day offsets in whole weeks, both before and after ...
        [(7 * k,) for k in range(-BASELINE_WEEKS, BASELINE_WEEKS + 1) if k], "off int")  # ... except zero (the promotion itself)
    return (p.crossJoin(offsets)  # every promotion with every offset
            .withColumn("baseline_date", F.date_add("promo_date", F.col("off")))  # the same weekday, some weeks away
            .filter(F.col("baseline_date").between(F.lit(C.HISTORY_START), F.lit(C.HISTORY_END)))  # must lie inside the history
            .filter(season(F.col("baseline_date")) == season(F.col("promo_date")))  # must be in the same season
            .join(F.broadcast(excluded), F.col("baseline_date") == F.col("d"), "left")  # mark promotion and dark days
            .filter(F.col("_x").isNull())  # keep only the unmarked, ordinary days
            .select("promo_code", "baseline_date", "off"))  # the candidate baseline days
