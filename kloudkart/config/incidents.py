# Dates and constants for the platform cut-over, the gateway clock defect and the staging branch.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

import datetime as dt  # calendar dates for the incident windows

# The storefront moved platforms on this date (data_findings.md, F-01).
PLATFORM_LIVE = dt.date(2025, 7, 14)  # first day on the new platform
# Cut-over weekend: the storefront was dark, no orders and no events. These days
# are real gaps, not lost data, and are excluded from every baseline.
DARK_DAYS = (dt.date(2025, 7, 12), dt.date(2025, 7, 13))  # days with no data by design

# Payment-gateway clock defect (data_findings.md, F-03): app orders placed from
# 2025-03-01 to 2026-04-30 (inclusive, local days) carry an order_ts one hour
# ahead of the moment the order was placed. Detected by joining every order to
# its own purchase events; corrected in the curated table, raw value kept.
GATEWAY_SKEW_FROM = dt.date(2025, 3, 1)  # first local day affected by the gateway clock defect
GATEWAY_SKEW_UNTIL = dt.date(2026, 4, 30)  # last local day affected (inclusive)
GATEWAY_SKEW_SECONDS = 3600  # how far ahead the gateway clock ran
GATEWAY_SKEW_CHANNEL = "app"  # only orders from this channel carry the skew

# Name of the Iceberg branch every write goes to before it is published.
STAGING_BRANCH = "staging"  # branch that receives writes until the quality gate passes
