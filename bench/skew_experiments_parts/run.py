# The experiment: build the sample, run the four variants one after another and write the results.
import datetime as dt  # computes the sample start date

from pyspark.sql import functions as F  # column functions

from kloudkart.spark import build_session  # Spark session factory

from .measure import run_variants  # runs and measures the variants
from .report import write_report  # result files
from .settings import EVENTS, PRODUCTS, SAMPLE_MONTHS, WIDE  # tables and sample size
from .variants import build_variants  # the four query variants


def main() -> int:  # runs the experiment and returns the exit code
    """Samples recent curated events, runs the four join variants, writes the report, and returns 0."""
    spark = build_session("kk-skew-experiments", "tuned")  # tuned Spark session
    app_id = spark.sparkContext.applicationId  # id used to query the UI API
    last = spark.table(EVENTS).agg(F.max("event_ts")).first()[0]  # newest event timestamp
    since = dt.datetime(last.year, last.month, 1) - dt.timedelta(days=31 * (SAMPLE_MONTHS - 1))  # roughly six months back
    since = since.replace(day=1)  # snap to the first of that month
    # Full-width rows, as the pipeline's own joins carry them: the shuffle moves
    # every column, so the hot product's partition is as heavy as it really is.
    events = spark.table(EVENTS).filter(F.col("event_ts") >= F.lit(since)).select(*WIDE)  # the sample, full width
    products = spark.table(PRODUCTS).select("product_id", "list_price_ghs")  # the catalogue with the price column

    total = events.count()  # size of the sample
    hot = (events.groupBy("product_id").count().orderBy(F.desc("count")).first())  # the most frequent product
    print(f"sample: {total:,} events since {since:%Y-%m-%d}; hottest product "  # summary line: sample size and start
          f"{hot['product_id']} has {hot['count']:,} ({hot['count'] / total:.1%})")  # hottest product and its share

    variants = build_variants(events, products)  # the four variants
    # Never let the optimiser turn the sort-merge join back into a broadcast.
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")  # no automatic broadcast joins
    spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")  # not even after adaptive re-planning

    results = run_variants(spark, app_id, variants)  # measure each variant
    write_report(app_id, since, total, hot, results)  # save JSON and markdown
    spark.stop()  # release the session
    return 0  # success
