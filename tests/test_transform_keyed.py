# Cleaning-rule tests: key-based de-duplication matches window de-duplication and refuses conflicting copies.

import datetime as dt  # builds event timestamps
from decimal import Decimal  # exact decimal prices

import pytest  # provides the raises helper

from helpers_dedupe import _dedupe_input  # builds a frame with the pre-dedupe columns
from kloudkart import transform as X  # the cleaning functions under test


def test_keyed_dedupe_matches_window_dedupe(spark):  # both methods must give the same answer
    """Proves key-based de-duplication returns the same rows and copy counts as window de-duplication."""
    ts = dt.datetime(2026, 2, 10, 10)  # one shared event time
    row = ("ev1", ts, "view", "s-1", None, 1, Decimal("1.00"), "ios", "Accra", "direct", None)  # first eleven columns
    df = _dedupe_input(spark, [  # two copies of ev1 plus one ev2
        row + ("2026-02-16", "clickstream/ingest_date=2026-02-16/part-00001-resend.parquet"),  # late resend of ev1
        row + ("2026-02-10", "clickstream/ingest_date=2026-02-10/part-00000.parquet"),  # original ev1
        ("ev2", ts, "view", "s-1", None, 1, Decimal("1.00"), "ios", "Accra", "direct", None,  # a different event
         "2026-02-10", "clickstream/ingest_date=2026-02-10/part-00000.parquet")])  # arriving in the original file
    attrs = X.file_attributes(spark, [  # file sequence numbers ordered by arrival date
        ("/data/clickstream/ingest_date=2026-02-16/part-00001-resend.parquet", "2026-02-16"),  # the resend file
        ("/data/clickstream/ingest_date=2026-02-10/part-00000.parquet", "2026-02-10")])  # the original file
    df = df.join(attrs.select("source_file", "file_seq"), "source_file")  # adds the file sequence to each row
    keyed = X.dedupe_events_keyed(df, X.find_duplicates(df)).drop("file_seq")  # key-based result without the helper column
    window = X.dedupe_events(df).drop("file_seq")  # window-based result without the helper column
    assert (sorted(map(tuple, keyed.select(*window.columns).collect())) ==  # keyed rows, columns aligned and sorted
            sorted(map(tuple, window.collect())))  # equal the window rows, sorted
    assert {r.event_id: r.copies_received for r in keyed.collect()} == {"ev1": 2, "ev2": 1}  # copy counts are right


def test_keyed_dedupe_refuses_conflicting_copies(spark):  # conflicting copies must stop the job
    """Proves finding duplicates raises an error when copies of one event disagree on their content."""
    ts = dt.datetime(2026, 2, 10, 10)  # one shared event time
    a = ("ev1", ts, "view", "s-1", None, 1, Decimal("1.00"), "ios", "Accra", "direct", None,  # first copy, price 1.00
         "2026-02-10", "f1", 0)  # arrival day, file and file sequence of the first copy
    b = ("ev1", ts, "view", "s-1", None, 1, Decimal("9.99"), "ios", "Accra", "direct", None,  # second copy, price 9.99
         "2026-02-16", "f2", 1)  # arrival day, file and file sequence of the second copy
    cols = ("event_id string, event_ts timestamp, event_type string, session_id string, "  # event identity columns
            "customer_id bigint, product_id int, price_ghs decimal(12,2), device string, "  # customer, product and price
            "city string, referrer string, order_id string, arrival_partition string, "  # context and arrival columns
            "source_file string, file_seq int")  # source file and its sequence number
    with pytest.raises(Exception, match="conflicting duplicate"):  # expects the conflict error
        X.find_duplicates(spark.createDataFrame([a, b], cols)).collect()  # forces the duplicate search to run
