# The three benchmark queries, each the shape of a real question.
from pyspark.sql import functions as F  # column functions


def queries(df, q90, promo) -> dict:  # name -> function that runs the query on df and collects the result
    """Returns three benchmark queries (90-day, 2-hour promotion, full scan) as functions that run and collect."""
    return {  # three entries
        "adwoa_90d": lambda: df.filter(F.col("event_ts") >= F.lit(q90))  # last 90 days
        .groupBy(F.to_date("event_ts").alias("d"), "category")  # per day and category
        .agg(F.sum((F.col("event_type") == "view").cast("long")),  # views
             F.sum((F.col("event_type") == "cart_add").cast("long")),  # cart additions
             F.sum((F.col("event_type") == "purchase").cast("long"))).collect(),  # purchases, then run
        "promo_2h": lambda: df.filter((F.col("event_ts") >= F.lit(promo["starts_at"]))  # from the promotion start
                                      & (F.col("event_ts") < F.lit(promo["ends_at"]))  # until its end
                                      & (F.col("category") == promo["category"]))  # one category
        .groupBy("event_type").count().collect(),  # events by type, then run
        "full_scan": lambda: df.groupBy("event_type").count().collect(),  # events by type over the whole sample
    }  # end of the queries
