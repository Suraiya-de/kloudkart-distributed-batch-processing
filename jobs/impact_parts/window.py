# For each promotion: the in-window sum and the baseline-day mean of every metric.
from pyspark.sql import DataFrame, SparkSession  # types of the frames handled here
from pyspark.sql import functions as F  # column helpers


def window_figures(spark: SparkSession, hourly: DataFrame, metrics: list[str],  # In-window sum and baseline-day mean per promotion
                   perf: DataFrame, baseline_days: DataFrame) -> DataFrame:  # promotions and their baseline days
    """Returns one row per promotion with each metric's in-window sum and its mean over the baseline days."""
    p = perf.select("promo_code", F.col("category").alias("scope_category"), "starts_at",  # promotion code, scope and start
                    "ends_at", F.to_date("starts_at").alias("promo_date"))  # end and calendar day
    h = hourly.select("hour_start", F.col("category").alias("h_cat"), *metrics)  # hourly figures with a distinct category name

    def sums(frame, start, end, key):  # sums every metric over each row's time window
        """Sums every metric over the hours inside each row's start-to-end window for its category."""
        j = frame.join(h, (h.h_cat == frame.scope_category)  # same category as the promotion
                       & (h.hour_start >= start) & (h.hour_start < end))  # hours inside the window
        return j.groupBy(*key).agg(*[F.sum(m).alias(m) for m in metrics])  # one sum per metric

    inside = sums(p, p.starts_at, p.ends_at, ["promo_code"])  # figures inside each promotion
    bd = (p.join(baseline_days, "promo_code")  # one row per promotion and baseline day
          .withColumn("off", F.datediff("baseline_date", "promo_date"))  # days between baseline day and promotion
          .withColumn("b_start", F.col("starts_at") + F.make_dt_interval(days=F.col("off")))  # same clock window, baseline day start
          .withColumn("b_end", F.col("ends_at") + F.make_dt_interval(days=F.col("off"))))  # and end
    b = (sums(bd, bd.b_start, bd.b_end, ["promo_code", "baseline_date"])  # figures on each baseline day
         .groupBy("promo_code").agg(*[F.avg(m).alias("base_" + m) for m in metrics]))  # mean over the baseline days
    return p.select("promo_code").join(inside, "promo_code", "left").join(b, "promo_code", "left")  # one row per promotion
