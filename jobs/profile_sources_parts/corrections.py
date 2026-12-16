# Checks Finance's corrections file: which lines exist, discount sums, exact duplicates and conflicting amounts.
from pyspark.sql import functions as F  # column helpers

from kloudkart import schemas  # explicit schema of the corrections CSV

from .results import record, rows  # result store


def corrections(spark, s, dd) -> None:  # records corrections findings
    """Records findings on the Finance corrections file: missing lines, discount sums, duplicates, conflicts."""
    corr = (spark.read.schema(schemas.CORRECTIONS_CSV).option("header", True)  # reads the corrections CSV with its header
            .csv(str(s.corrections_file)))  # from the configured path
    keys = dd.select("order_id", F.col("line_no").cast("string").alias("line_no"),  # order line keys as strings
                     F.lit(True).alias("exists"), F.col("discount_ghs").alias("current"),  # marker and current discount
                     (F.col("quantity") * F.col("unit_price_ghs")).alias("gross"))  # gross value of the line
    cj = corr.join(keys, ["order_id", "line_no"], "left")  # attaches the line each correction points at
    record("corrections_summary", rows(  # corrections by reason and whether the line exists
        cj.groupBy("reason", F.col("exists").isNotNull().alias("line_exists"))  # per reason and existence
          .agg(F.count("*").alias("rows"),  # correction rows
               F.countDistinct("order_id", "line_no").alias("distinct_lines"),  # distinct lines corrected
               F.sum(F.col("current").cast("double")).alias("current_discount_sum"),  # discount before correction
               F.sum(F.col("correct_discount_ghs").cast("double")).alias("corrected_sum"))))  # discount after correction
    record("corrections_exact_duplicate_rows", rows(  # fully duplicated correction rows
        corr.groupBy(*corr.columns).count().filter("count > 1")))  # any row appearing more than once
    record("corrections_same_line_different_amount", rows(  # lines with conflicting corrected amounts
        corr.groupBy("order_id", "line_no").agg(F.countDistinct("correct_discount_ghs").alias("n"))  # distinct amounts per line
            .filter("n > 1")))  # more than one amount
