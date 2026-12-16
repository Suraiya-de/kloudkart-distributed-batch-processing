# Cleaning-rule test: the single event-key scan refuses copies of an event that disagree.

import datetime as dt  # builds event timestamps
from decimal import Decimal  # exact decimal prices

import pytest  # provides the raises helper
from pyspark.sql import functions as F  # column helpers for the scope filter

from kloudkart import transform as X  # the cleaning functions under test


def test_single_scan_refuses_conflicting_copies(spark):  # conflicting copies must stop the job
    """Proves the single event-key scan raises an error when copies of one event disagree on their content."""
    ts = dt.datetime(2026, 2, 10, 10)  # one shared event time
    cols = ("event_id string, event_ts timestamp, event_type string, session_id string, "  # event identity columns
            "customer_id bigint, product_id int, price_ghs decimal(12,2), device string, "  # customer, product and price
            "city string, referrer string, order_id string, arrival_partition string, "  # context and arrival columns
            "source_file string, file_seq int, reject_reason string, period_month string")  # file, reject and month columns
    a = ("ev1", ts, "view", "s-1", None, 1, Decimal("1.00"), "ios", "Accra", "direct", None,  # first copy, price 1.00
         "2026-02-10", "f1", 0, None, "2026-02")  # arrival, file, sequence, no reject, month
    b = a[:6] + (Decimal("9.99"),) + a[7:]  # second copy identical except the price
    with pytest.raises(Exception, match="conflicting duplicate"):  # expects the conflict error
        X.scan_event_keys(spark.createDataFrame([a, b], cols), F.lit(True)).collect()  # forces the scan to run
