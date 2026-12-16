# Month helpers: the [start, end) bounds of a yyyy-MM month and the arrival folders that can hold its events.
import datetime as dt  # date arithmetic for month boundaries

from .. import config as C  # project configuration (how late events may arrive)


def month_bounds(month: str) -> tuple[dt.datetime, dt.datetime]:  # (first instant of the month, first instant of the next)
    """Returns the first instant of a yyyy-MM month and of the following month as datetimes."""
    y, m = (int(x) for x in month.split("-"))  # year and month numbers from "yyyy-MM"
    start = dt.datetime(y, m, 1)  # midnight on the first day of the month
    end = dt.datetime(y + (m == 12), m % 12 + 1, 1)  # midnight on the first day of the next month, rolling over December
    return start, end  # half-open interval [start, end)


# Arrival partitions that can hold events of `month`: returns (first_day, last_day) for daily platform folders and the set of
# legacy yyyy-MM folders.
def arrival_window(month: str) -> tuple[str, str, set[str]]:  # arrival folders to read when reprocessing one month
    """Returns the first and last arrival day and the legacy month folders that can hold a month's events."""
    start, end = month_bounds(month)  # the month's bounds
    last = (end + dt.timedelta(days=C.ARRIVAL_LATENESS_DAYS)).date()  # last day a late event can still arrive
    legacy = {start.strftime("%Y-%m"), (end - dt.timedelta(days=1)).strftime("%Y-%m"),  # legacy folders: the month itself ...
              last.strftime("%Y-%m")}  # ... and the month of the last possible late arrival
    return start.date().isoformat(), last.isoformat(), legacy  # first day, last day, legacy folder names
