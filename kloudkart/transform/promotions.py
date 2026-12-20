# Parses the raw promotion calendar into typed columns and classifies each promotion as a flash sale or a day-long sale.
from pyspark.sql import (  # DataFrame for type hints; F is Spark's built-in function library
    DataFrame,
)
from pyspark.sql import functions as F


# Promotion calendar. Times are local (= UTC); end is exclusive.
def parse_promotions(raw: DataFrame) -> DataFrame:  # turns the raw calendar into the typed promotions table
    """Converts the raw promotion calendar to typed columns and labels each promotion flash (4 hours or less) or day."""
    ts = lambda c: F.to_timestamp(F.col(c), "yyyy-MM-dd HH:mm")  # parses a text column such as "2025-11-28 00:00"
    starts, ends = ts("starts_at_local"), ts("ends_at_local")  # start and (exclusive) end as timestamps
    hours = (F.unix_timestamp(ends) - F.unix_timestamp(starts)) / 3600  # duration of the promotion in hours
    return raw.select(  # the typed column set
        "promo_code", "promo_name", "category",  # identity columns passed through
        F.col("hero_product_id").cast("int").alias("hero_product_id"),  # featured product as an integer
        F.col("discount_pct").cast("int").alias("discount_pct"),  # discount percentage as an integer
        starts.alias("starts_at"), ends.alias("ends_at"),  # typed window boundaries
        F.when(hours <= 4, "flash").otherwise("day").alias("kind"),  # up to four hours counts as a flash sale
    )  # end of the select
