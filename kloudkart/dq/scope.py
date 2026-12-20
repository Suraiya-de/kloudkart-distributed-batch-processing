# Builds the month-scope predicate used by every staging read, in a form Iceberg can push down.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

import datetime as dt  # month boundaries

from pyspark.sql import functions as F  # Spark column functions


def _in_month(col: str, scope: str | None):  # predicate for one month, or everything when scope is None
    """Returns a column filter for one 'YYYY-MM' month as a half-open range Iceberg can prune; no scope keeps all."""
    # Scope predicate Iceberg can push down (prunes partitions and files);
    # date_format(col) = 'YYYY-MM' could not, and scanned whole tables.
    if scope is None:  # no scope means every row
        return F.lit(True)  # always-true predicate
    y, m = map(int, scope.split("-"))  # year and month numbers from "YYYY-MM"
    start = dt.datetime(y, m, 1)  # first instant of the month
    end = dt.datetime(y + (m == 12), m % 12 + 1, 1)  # first instant of the next month
    return (F.col(col) >= F.lit(start)) & (F.col(col) < F.lit(end))  # half-open range on the raw column
