# Shared step: per-category hourly sums plus a whole-site row (category 'ALL').
from pyspark.sql import DataFrame  # type of the frames handled here
from pyspark.sql import functions as F  # aggregate helpers


def _with_all(df: DataFrame, keys: list[str], metrics: list[str]) -> DataFrame:  # Per-category hourly sums plus a whole-site row
    """Sums the metrics per hour and category, adds a whole-site row labelled ALL, and returns the combined table."""
    by_cat = df.groupBy("hour_start", "category", *keys).agg(  # sums per hour and category
        *[F.sum(m).alias(m) for m in metrics])  # one sum per metric
    site = (df.groupBy("hour_start", *keys).agg(*[F.sum(m).alias(m) for m in metrics])  # sums per hour over all categories
            .withColumn("category", F.lit("ALL")))  # labelled ALL
    return by_cat.unionByName(site)  # category rows and whole-site rows together
