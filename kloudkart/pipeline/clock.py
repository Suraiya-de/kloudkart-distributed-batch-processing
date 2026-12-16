# today(): the current UTC date.
from __future__ import annotations  # annotations are not evaluated at import time

import datetime as dt  # date and time types


def today() -> dt.date:  # the current date in UTC
    """Returns the current date in UTC."""
    return dt.datetime.now(dt.timezone.utc).date()  # now in UTC, cut down to the date
