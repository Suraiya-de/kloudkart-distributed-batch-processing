# Cleaning-rule test: the single event-key scan gives the same duplicates as find_duplicates and counts every row.

import datetime as dt  # builds event timestamps
from decimal import Decimal  # exact decimal prices

from pyspark.sql import functions as F  # column helpers for the scope filter

from kloudkart import transform as X  # the cleaning functions under test


# scan_event_keys = find_duplicates + per-month/reason accounting, in one pass
def test_single_scan_gives_same_duplicates_and_counts_every_row(spark):  # one scan matches find_duplicates and counts all rows
    """Proves the single event-key scan finds the same duplicates as find_duplicates and counts every input row."""
    ts = dt.datetime(2026, 2, 10, 10)  # one shared event time
    cols = ("event_id string, event_ts timestamp, event_type string, session_id string, "  # event identity columns
            "customer_id bigint, product_id int, price_ghs decimal(12,2), device string, "  # customer, product and price
            "city string, referrer string, order_id string, arrival_partition string, "  # context and arrival columns
            "source_file string, file_seq int, reject_reason string, period_month string")  # file, reject and month columns
    base = ("s-1", None, 1, Decimal("1.00"), "ios", "Accra", "direct", None)  # the shared middle columns of every row
    rows = [  # seven rows covering duplicates, rejects and another month
        ("ev1", ts, "view") + base + ("2026-02-16", "f2", 1, None, "2026-02"),  # ev1 late copy
        ("ev1", ts, "view") + base + ("2026-02-10", "f1", 0, None, "2026-02"),  # ev1 first copy
        ("ev2", ts, "view") + base + ("2026-02-10", "f1", 0, None, "2026-02"),  # ev2 single copy
        # rejected rows are counted but never treated as duplicates, even if repeated
        ("ev3", ts, "view") + base + ("2026-02-10", "f1", 0, "missing_product", "2026-02"),  # ev3 rejected, copy one
        ("ev3", ts, "view") + base + ("2026-02-16", "f2", 1, "missing_product", "2026-02"),  # ev3 rejected, copy two
        # another month, out of scope for a 2026-02 run: counted, not de-duplicated
        ("ev4", ts, "view") + base + ("2026-03-01", "f3", 2, None, "2026-03"),  # ev4 in March, copy one
        ("ev4", ts, "view") + base + ("2026-03-02", "f4", 3, None, "2026-03"),  # ev4 in March, copy two
    ]  # end of the rows
    df = spark.createDataFrame(rows, cols)  # builds the frame
    acct, dups = X.split_event_keys(  # splits the scan into accounting rows and duplicate keys
        X.scan_event_keys(df, F.col("period_month") == "2026-02").localCheckpoint())  # scans with February as the scope
    counts = {(r["period_month"], r["reject_reason"]): r["count"] for r in acct}  # row counts per month and reason
    assert counts == {("2026-02", None): 3, ("2026-02", "missing_product"): 2,  # February: 3 valid, 2 rejected
                      ("2026-03", None): 2}  # March: 2 valid rows counted
    assert sum(counts.values()) == len(rows)  # every input row is accounted for exactly once
    in_scope_valid = df.filter("period_month = '2026-02' AND reject_reason IS NULL")  # the rows duplicates are judged on
    expected = X.find_duplicates(in_scope_valid.drop("reject_reason", "period_month"))  # reference answer from find_duplicates
    assert (sorted(map(tuple, dups.collect())) == sorted(map(tuple, expected.collect()))  # scan duplicates equal the reference
            == [("ev1", 0, 2)])  # and both are exactly the one ev1 key
