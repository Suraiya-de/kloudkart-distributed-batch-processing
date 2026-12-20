# Warehouse location, the exported history window and the arrival-lateness margin.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

import datetime as dt  # date arithmetic for the history window
import os  # reads the KK_LAKE_DIR environment variable
from pathlib import Path  # typed filesystem paths

CATALOG = "lake"  # name of the Iceberg catalog every table lives in

# Where the warehouse lives; read from the environment here, nothing is created.
LAKE_DIR = Path(os.environ.get("KK_LAKE_DIR", "/home/jovyan/lake"))  # warehouse folder, read once at import time

# The history the platform team exported. Used to bound "plausible" timestamps
# and to enumerate months for the single-month reprocess.
HISTORY_START = dt.date(2024, 10, 1)  # first day of the exported history
HISTORY_END = dt.date(2026, 9, 30)  # last day of the exported history

# A shopper session that started late on 30 Sep 2024 has views dated that
# evening; they are real (data_findings.md). Nothing earlier is plausible.
EARLIEST_PLAUSIBLE = HISTORY_START - dt.timedelta(days=1)  # one day of grace before the history starts

# Events are filed by the day (platform) or month (legacy) they ARRIVED, not the
# day they happened. The diagnosis measured ordinary lateness at up to 3 days
# and the February 2026 re-send at up to 7 (data_findings.md, F-07); 10 days
# gives a margin. A month is reprocessed by reading every arrival partition from
# its first day to this many days after its last day, then keeping only events
# that happened in the month. Every run re-measures the lateness and fails if
# it ever exceeds this margin (dq check arrival_lateness_within_window).
ARRIVAL_LATENESS_DAYS = 10  # days after a month's end that late events may still arrive
