# Finance-corrections checks and the calendar-completeness check (every day has events unless explained).
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

import datetime as dt  # calendar arithmetic

from pyspark.sql import functions as F  # Spark column functions

from .. import config as C  # history window and dark days


def correction_checks(spark, ctx, ol, check) -> None:  # runs the corrections checks
    """Records two checks: applied corrections must show in order lines (error), unresolved rows get a warning."""
    # -- corrections
    fc = spark.table(ctx.staging(ctx.s.table("finance_corrections")))  # staged corrections with outcomes
    applied = fc.filter("outcome = 'applied'").join(  # corrections that were applied
        ol.select("order_id", "line_no", "discount_ghs"), ["order_id", "line_no"])  # to the order lines they target
    not_landed = applied.filter(F.col("discount_ghs") != F.col("correct_discount_ghs")).count()  # applied but not visible
    check("applied_corrections_landed", "error", not_landed, 0, not_landed == 0)  # every applied correction must land
    unresolved = fc.filter("outcome NOT IN ('applied', 'duplicate_in_file')").count()  # rows Finance must still resolve
    check("corrections_needing_finance_follow_up", "warn", unresolved, 0, unresolved == 0,  # warn only
          "orphans or conflicting rows; listed in curated.finance_corrections")  # explanation


def calendar_check(ev, scope, check) -> None:  # warns about days without events that nothing explains
    """Warns about days in scope (or all history) with no events and no known dark-day excuse; lists up to ten."""
    # -- calendar completeness
    if scope is None:  # whole history
        start, end = C.HISTORY_START, C.HISTORY_END  # use the history bounds
    else:  # a single month
        y, m = map(int, scope.split("-"))  # year and month numbers
        start = dt.date(y, m, 1)  # first day of the month
        end = dt.date(y + (m == 12), m % 12 + 1, 1) - dt.timedelta(days=1)  # last day of the month
    days = {r[0] for r in ev.select("event_date").distinct().collect()}  # days that have events
    missing = [d for d in (start + dt.timedelta(days=i) for i in range((end - start).days + 1))  # every day in the range
               if d not in days and d not in C.DARK_DAYS]  # without events and not an explained dark day
    check("no_unexplained_days_without_events", "warn", len(missing), 0, not missing,  # name, severity, observed, threshold, verdict
          ", ".join(map(str, missing[:10])))  # list up to ten missing days
