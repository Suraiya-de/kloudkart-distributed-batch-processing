# Cleaning-rule tests: window de-duplication of events keeps the first arrival and refuses conflicting copies.

import datetime as dt  # builds event timestamps
from decimal import Decimal  # exact decimal prices

import pytest  # provides the raises helper
from helpers_dedupe import _dedupe_input  # builds a frame with the pre-dedupe columns

from kloudkart import transform as X  # the cleaning functions under test


def test_dedupe_keeps_first_arrival_and_counts_copies(spark):  # the earliest copy wins and copies are counted
    """Proves de-duplication keeps the earliest-arriving copy of an event and records how many copies arrived."""
    ts = dt.datetime(2026, 2, 10, 10)  # one shared event time
    row = ("ev1", ts, "view", "s-1", None, 1, Decimal("1.00"), "ios", "Accra", "direct", None)  # first eleven columns
    df = _dedupe_input(spark, [row + ("2026-02-16", "f-resend"), row + ("2026-02-10", "f-orig"),  # a late resend, the original
                               ("ev2", ts, "view", "s-1", None, 1, Decimal("1.00"), "ios",  # and a different event
                                "Accra", "direct", None, "2026-02-10", "f-orig")])  # whose only copy is the original
    out = {r.event_id: r for r in X.dedupe_events(df).collect()}  # runs the de-duplication, indexes by event id
    assert len(out) == 2  # two distinct events remain
    assert out["ev1"].source_file == "f-orig" and out["ev1"].copies_received == 2  # first arrival kept, two copies seen
    assert out["ev2"].copies_received == 1  # the single event has one copy


def test_dedupe_refuses_conflicting_copies(spark):  # copies that disagree on content must stop the job
    """Proves de-duplication raises an error when copies of one event disagree on their content."""
    ts = dt.datetime(2026, 2, 10, 10)  # one shared event time
    a = ("ev1", ts, "view", "s-1", None, 1, Decimal("1.00"), "ios", "Accra", "direct", None,  # first copy, price 1.00
         "2026-02-10", "f1")  # arrival day and file of the first copy
    b = ("ev1", ts, "view", "s-1", None, 1, Decimal("9.99"), "ios", "Accra", "direct", None,  # second copy, price 9.99
         "2026-02-16", "f2")  # arrival day and file of the second copy
    with pytest.raises(Exception, match="conflicting duplicate"):  # expects the conflict error
        X.dedupe_events(_dedupe_input(spark, [a, b])).collect()  # forces the lazy de-duplication to run
