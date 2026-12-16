# Data-quality test: every awkward Finance correction row receives exactly one outcome.

import datetime as dt  # builds order timestamps
from decimal import Decimal  # exact decimal money amounts

from kloudkart import dq  # the data-quality functions under test


def test_corrections_every_awkward_row_gets_an_outcome(spark):  # each kind of bad row maps to its outcome
    """Proves each Finance correction row gets one outcome: applied, duplicate, unmatched, conflicting or invalid."""
    raw = spark.createDataFrame([  # the raw correction file rows
        ("KK-1", "1", "10.00", "promo discount not recorded on app orders", "2026-09-18", 2),  # a good correction
        ("KK-1", "1", "10.00", "promo discount not recorded on app orders", "2026-09-18", 3),  # dup
        ("KK-9", "1", "50.00", "customer complaint refund", "2026-09-18", 4),                 # orphan
        ("KK-2", "1", "5.00", "x", "2026-09-18", 5),                                          # conflict
        ("KK-2", "1", "6.00", "x", "2026-09-18", 6),                                          # conflict
        ("KK-3", "1", "500.00", "x", "2026-09-18", 7),                                        # > gross
        ("KK-4", "one", "1.00", "x", "2026-09-18", 8),                                        # unreadable
    ], "order_id string, line_no string, correct_discount_ghs string, reason string, "  # schema, first columns
       "raised_on string, file_row int")  # schema, last columns
    lines = spark.createDataFrame([  # the order lines the corrections refer to
        ("KK-1", 1, dt.datetime(2026, 3, 5, 19), Decimal("100.00"), Decimal("0.00")),  # line for the good correction
        ("KK-2", 1, dt.datetime(2026, 3, 5, 19), Decimal("100.00"), Decimal("0.00")),  # line for the conflicting pair
        ("KK-3", 1, dt.datetime(2026, 3, 5, 19), Decimal("100.00"), Decimal("0.00")),  # line the discount exceeds
    ], "order_id string, line_no int, order_ts timestamp, gross_ghs decimal(14,2), "  # schema, first columns
       "discount_before decimal(12,2)")  # schema, last column
    got = {r.file_row: r.outcome for r in dq.classify_corrections(raw, lines).collect()}  # outcome per file row
    assert got == {2: "applied", 3: "duplicate_in_file", 4: "no_matching_order_line",  # first three outcomes
                   5: "conflicting_amounts", 6: "conflicting_amounts", 7: "invalid", 8: "invalid"}  # remaining outcomes
