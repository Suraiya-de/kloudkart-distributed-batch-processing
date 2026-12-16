# Checks the promotions calendar (kinds and categories, overlapping promotions) and returns the parsed promotions.
from pyspark.sql import functions as F  # column helpers

from kloudkart import schemas  # explicit schema of the promotions CSV
from kloudkart import transform as X  # promotions parser

from .results import record, rows  # result store


def promotions(spark, s):  # records calendar findings and returns the promotions DataFrame
    """Records promotion counts and overlapping pairs from the calendar CSV and returns the parsed promotions."""
    promos = X.parse_promotions(spark.read.schema(schemas.PROMOTIONS_CSV)  # parses the promotions CSV
                                .option("header", True).csv(str(s.promotions_file)))  # with a header row
    record("promotions", rows(promos.groupBy("kind", "category").count()))  # promotions per kind and category
    a, b = promos.alias("a"), promos.alias("b")  # two copies for a self-join
    record("overlapping_promotions", rows(  # pairs of promotions that overlap in time
        a.join(b, (F.col("a.promo_code") < F.col("b.promo_code"))  # each pair once
               & (F.col("a.starts_at") < F.col("b.ends_at"))  # a starts before b ends
               & (F.col("b.starts_at") < F.col("a.ends_at")))  # and b starts before a ends
         .select("a.promo_code", "a.category", "a.starts_at",  # first promotion of the pair
                 "b.promo_code", "b.category", "b.starts_at")))  # second promotion of the pair
    return promos  # the parsed promotions, for the discount check
