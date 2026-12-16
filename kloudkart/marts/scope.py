# Scope filter shared by the marts: restricts a timestamp column to one month, or to everything when no month is given.
from pyspark.sql import functions as F  # Spark's built-in function library

from .. import transform as X  # cleaning rules package, used here for month_bounds


def _scope(col: str, scope: str | None):  # builds the row filter for a month-scoped rebuild
    """Returns a filter keeping rows whose timestamp column falls in the month, or all rows when scope is None."""
    if scope is None:  # no scope means a full rebuild
        return F.lit(True)  # keep every row
    start, end = X.month_bounds(scope)  # first instant of the month and of the next one
    return (F.col(col) >= F.lit(start)) & (F.col(col) < F.lit(end))  # keep rows inside the half-open month interval
