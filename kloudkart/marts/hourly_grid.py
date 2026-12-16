# Builds the complete hour x category grid so that quiet hours show up as zeros instead of gaps.
import datetime as dt  # date arithmetic for the grid bounds

from pyspark.sql import DataFrame  # DataFrame for type hints

from .. import config as C  # project configuration (history start and end)
from .. import transform as X  # cleaning rules package, used here for month_bounds
from .consts import CATEGORIES_ALL  # label of the whole-site row


def _hour_grid(events: DataFrame, order_lines: DataFrame, scope: str | None) -> DataFrame:  # every hour x every category
    """Returns every hour in the scope crossed with every category plus ALL, so quiet hours are not missing."""
    if scope is None:  # full rebuild: the whole history
        g_start = dt.datetime.combine(C.EARLIEST_PLAUSIBLE, dt.time())  # midnight on the first day of history
        g_end = dt.datetime.combine(C.HISTORY_END + dt.timedelta(days=1), dt.time())  # midnight after the last day of history
    else:  # month-scoped rebuild
        g_start, g_end = X.month_bounds(scope)  # the month's start and the next month's start
    spark = events.sparkSession  # the active Spark session
    cats = ([r[0] for r in order_lines.select("category").distinct().collect() if r[0]]  # every real category (collected, small)
            + [CATEGORIES_ALL])  # plus the whole-site label
    return spark.sql(  # one row per hour in the range, via sequence() and explode()
        f"SELECT explode(sequence(TIMESTAMP'{g_start}', TIMESTAMP'{g_end}' - INTERVAL 1 HOUR, "  # first hour to last hour ...
        f"INTERVAL 1 HOUR)) AS hour_start").crossJoin(  # ... in one-hour steps, then cross with the categories
        spark.createDataFrame([(c,) for c in sorted(cats)], "category string"))  # one row per category, sorted
