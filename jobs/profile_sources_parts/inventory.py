# Check: the raw file inventory (files, rows, sizes per source and contract; resend files).
from pyspark.sql import functions as F  # column and aggregate helpers

from kloudkart import contracts  # discovers the raw files and their contracts

from .results import record, rows  # result store


def inventory(spark, s):  # records the file inventory and returns the clickstream and order file lists
    """Records the raw file inventory and returns the lists of clickstream and order export files."""
    ev_files = contracts.discover(s.clickstream_dir, "clickstream")  # all clickstream files
    or_files = contracts.discover(s.orders_dir, "orders")  # all order export files
    files = spark.createDataFrame([f.__dict__ for f in ev_files + or_files])  # one row per file
    files = (files.withColumn("micro_batch", F.col("path").contains("/mb-"))  # flags micro-batch files
             .withColumn("resend", F.col("path").contains("resend")))  # flags re-sent files
    record("files_by_contract", rows(  # files, rows and sizes per source, contract and micro-batch flag
        files.groupBy("source", "contract", "micro_batch").agg(  # grouping
            F.count("*").alias("files"), F.sum("num_rows").alias("rows"),  # number of files and rows
            F.round(F.sum("size_bytes") / 1e6, 1).alias("mb"),  # total size in MB
            F.round(F.expr("percentile(size_bytes, 0.5)") / 1e3, 1).alias("median_kb"),  # median file size in KB
            F.sum((F.col("size_bytes") < 1_000_000).cast("int")).alias("files_under_1mb"))  # files smaller than 1 MB
        .orderBy("source", "contract", "micro_batch")))  # stable ordering
    record("resend_files", rows(files.filter("resend").select("path", "num_rows")))  # the re-sent files
    return ev_files, or_files  # the file lists, for loading the data
