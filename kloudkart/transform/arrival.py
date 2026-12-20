# Derives a row's arrival folder (day or month) from its file path and the latest moment an event in that folder can have happened.
from pyspark.sql import (  # Column is the type hint; F is Spark's built-in function library
    Column,
)
from pyspark.sql import functions as F


# '2025-11-03' for ingest_date=2025-11-03, '2025-03' for year=2025/month=03.
def _arrival_partition(path: Column) -> Column:  # arrival folder name taken from the raw file path
    """Extracts the arrival folder name (a day, or a year-month for legacy) from a raw file path column."""
    day = F.regexp_extract(path, r"ingest_date=(\d{4}-\d{2}-\d{2})", 1)  # daily platform folder, empty string when absent
    ym = F.concat_ws("-", F.regexp_extract(path, r"year=(\d{4})", 1),  # legacy monthly folder: the year part ...
                     F.regexp_extract(path, r"month=(\d{2})", 1))  # ... joined to the month part with a dash
    return F.when(day != "", day).otherwise(ym)  # prefer the daily name, fall back to the year-month


# Latest moment (exclusive) a row in this arrival folder can have happened.
def _arrival_upper_bound(partition: Column) -> Column:  # exclusive upper bound of event time for an arrival folder
    """Returns the exclusive latest event time for an arrival folder: the next day, or the next month."""
    is_day = F.length(partition) == 10  # a 10-character name is a day (yyyy-MM-dd), otherwise a month
    day_end = F.date_add(F.to_date(partition), 1)  # for a daily folder: the start of the next day
    month_end = F.add_months(F.to_date(F.concat(partition, F.lit("-01"))), 1)  # for a monthly folder: the start of the next month
    return F.when(is_day, day_end).otherwise(month_end).cast("timestamp")  # pick the right bound and make it a timestamp
