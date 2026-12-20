# Retail season of a date, as seen in the daily series (data_findings.md F-14).
from pyspark.sql import (  # Column type hint; F is Spark's built-in function library
    Column,
)
from pyspark.sql import functions as F


def season(d: Column) -> Column:  # maps a date column to december_peak, january_lull or normal
    """Maps a date column to december_peak (Dec 1-24), january_lull (Jan 1-10) or normal."""
    m, day = F.month(d), F.dayofmonth(d)  # month number and day of month
    return (F.when((m == 12) & (day <= 24), "december_peak")  # December 1-24 is the peak
            .when((m == 1) & (day <= 10), "january_lull")  # January 1-10 is the lull
            .otherwise("normal"))  # every other day is normal
