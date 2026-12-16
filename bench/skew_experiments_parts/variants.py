# The four query variants compared by the experiment, each with the Spark settings it needs.
from pyspark.sql import functions as F  # column functions

from .settings import SKEW_CONF, WIDE  # skew settings and the wide column list


def joined(events, products, hint):  # events joined to products with an optional join hint, reduced to three aggregates
    """Joins events to products with an optional join hint; returns a query of row count, price sum and row width."""
    p = products.hint(hint) if hint else products  # apply the hint to the small side
    # Every column is used (via the row width), so none is pruned before the shuffle.
    width = F.length(F.concat_ws("|", *[F.col(c).cast("string") for c in WIDE]))  # forces every column to be read
    return (events.join(p, "product_id")  # the join under test
            .agg(F.count("*").alias("n"), F.sum("list_price_ghs").alias("value"),  # row count and a value sum
                 F.sum(width).alias("bytes")))  # total row width


def build_variants(events, products):  # list of (name, query builder, Spark settings)
    """Returns the four variants as (name, query builder, Spark settings) tuples for the skew experiment."""
    return [  # one entry per variant
        ("smj_no_aqe", lambda: joined(events, products, "merge"),  # sort-merge join ...
         {"spark.sql.adaptive.enabled": "false"}),  # ... with adaptive execution off
        ("smj_aqe_skew", lambda: joined(events, products, "merge"),  # the same join ...
         {"spark.sql.adaptive.enabled": "true", **SKEW_CONF}),  # ... with adaptive execution and skew splitting
        ("broadcast", lambda: joined(events, products, "broadcast"),  # catalogue broadcast to every task
         {"spark.sql.adaptive.enabled": "true"}),  # adaptive execution on
        ("agg_product", lambda: events.groupBy("product_id").count().agg(F.sum("count")),  # partial aggregation, no join
         {"spark.sql.adaptive.enabled": "true"}),  # adaptive execution on
    ]  # end of the variant list
