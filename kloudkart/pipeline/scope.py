# Scope helpers: which rows and raw files belong to a run (every month, or one month), plus small shared utilities.
from __future__ import annotations  # annotations are not evaluated at import time

from functools import reduce  # folds a list of frames into one

from pyspark.sql import DataFrame  # the Spark frame type
from pyspark.sql import functions as F  # Spark column functions

from .. import contracts, schemas  # file contracts and the contract definitions
from .. import transform as X  # month bounds and arrival-window helpers

CONTRACT_BY_KEY = {c.key: c for cs in schemas.CONTRACTS.values() for c in cs}  # every contract, looked up by its key


# ===================================================================== scope
def scope_filter(col: str, scope: str | None):  # a column filter that keeps only the scope's rows
    """Returns a filter keeping rows whose column falls in the scope's month; no scope keeps every row."""
    if scope is None:  # full rebuild: every row is in scope
        return F.lit(True)  # a condition that is always true
    start, end = X.month_bounds(scope)  # first instant of the month and of the next month
    return (F.col(col) >= F.lit(start)) & (F.col(col) < F.lit(end))  # the column falls inside that month


def files_in_arrival_window(files: list[contracts.SourceFile], scope: str | None):  # raw files that can hold the month
    """Returns only the raw files whose arrival folder can hold the scope month's events; no scope keeps all."""
    if scope is None:  # full rebuild: read every file
        return files  # nothing to drop
    first, last, legacy_months = X.arrival_window(scope)  # the arrival days and legacy months that can matter
    keep = []  # files that pass
    for f in files:  # look at each raw file
        if len(f.partition) == 10:                       # platform: one folder per day
            if first <= f.partition <= last:  # the day is inside the arrival window
                keep.append(f)  # keep this file
        elif f.partition in legacy_months:               # legacy: one folder per month
            keep.append(f)  # keep this file
    return keep  # only the files that can hold the month's events


def union_frames(dfs: list[DataFrame]) -> DataFrame:  # stacks frames with the same columns, matched by name
    """Stacks a list of DataFrames into one, matching columns by name."""
    return reduce(lambda left, right: left.unionByName(right), dfs)  # fold them together pairwise
