# Readers used by the comparison: a table's rows at a snapshot (optionally one month) and the files of the other months.
from pyspark.sql import DataFrame  # type of the returned rows
from pyspark.sql import functions as F  # column helpers for the month filters

from kloudkart import transform as X  # month_bounds gives the start and end of a month


def _rows(spark, table: str, snapshot: int, col: str | None, month: str) -> DataFrame:  # rows of one table at one snapshot
    """Returns a table's rows at one snapshot without run-lineage columns, limited to one month if col is given."""
    # Run lineage (which run wrote / corrected a row) differs by design; the
    # data must not.
    df = (spark.read.option("versionAsOf", snapshot).table(table)  # time-travels to the snapshot
          .drop("ingest_run_id", "corrected_in_run"))  # and drops the lineage columns
    if col:  # this table is scoped by a time column
        start, end = X.month_bounds(month)  # the month's half-open time range
        df = df.filter((F.col(col) >= F.lit(start)) & (F.col(col) < F.lit(end)))  # keeps only that month's rows
    return df  # the rows to compare


def _other_month_files(spark, table: str, snapshot: int, col: str, month: str) -> set[str]:  # data files holding other months
    """Returns the data files at a snapshot whose earliest time value lies outside the given month."""
    start, end = X.month_bounds(month)  # the month's half-open time range
    files = spark.sql(f"SELECT * FROM {table}.files VERSION AS OF {snapshot}")  # the data files at that snapshot
    # lower/upper bounds of the time column tell which month a file holds
    bounds = files.select("file_path", F.col("readable_metrics")[col]["lower_bound"].alias("lo"))  # each file's earliest time
    return {r[0] for r in bounds.filter((F.col("lo") < F.lit(start)) | (F.col("lo") >= F.lit(end)))  # files outside the month
            .collect()}  # their paths as a set
