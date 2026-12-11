"""Schema contracts (drill 2) and Finance correction classification."""

import datetime as dt
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from kloudkart import contracts, dq, schemas


def test_platform_and_legacy_files_match_their_contracts():
    c, diff = contracts.match_contract("orders", schemas.ORDERS_PLATFORM.arrow)
    assert c.key == "orders/platform" and diff == []


@pytest.mark.parametrize("mutate, expect", [
    (lambda s: s.set(s.get_field_index("discount_ghs"), pa.field("discount", pa.decimal128(12, 2))),
     "missing column 'discount_ghs'"),
    (lambda s: s.set(s.get_field_index("unit_price_ghs"), pa.field("unit_price_ghs", pa.float64())),
     "column 'unit_price_ghs' is double"),
    (lambda s: s.append(pa.field("currency", pa.string())), "unexpected column 'currency'"),
])
def test_changed_export_stops_loudly(tmp_path, mutate, expect):
    schema = mutate(schemas.ORDERS_PLATFORM.arrow)
    d = tmp_path / "orders" / "export_date=2026-10-02"
    d.mkdir(parents=True)
    pq.write_table(schema.empty_table(), d / "part-00000.parquet")
    with pytest.raises(contracts.SchemaContractViolation, match=expect):
        contracts.discover(tmp_path / "orders", "orders")


def test_file_outside_known_folder_layout_is_refused(tmp_path):
    d = tmp_path / "orders" / "new_drop"
    d.mkdir(parents=True)
    pq.write_table(schemas.ORDERS_PLATFORM.arrow.empty_table(), d / "x.parquet")
    with pytest.raises(contracts.SchemaContractViolation, match="arrival folder"):
        contracts.discover(tmp_path / "orders", "orders")


def test_corrections_every_awkward_row_gets_an_outcome(spark):
    raw = spark.createDataFrame([
        ("KK-1", "1", "10.00", "promo discount not recorded on app orders", "2026-09-18", 2),
        ("KK-1", "1", "10.00", "promo discount not recorded on app orders", "2026-09-18", 3),  # dup
        ("KK-9", "1", "50.00", "customer complaint refund", "2026-09-18", 4),                 # orphan
        ("KK-2", "1", "5.00", "x", "2026-09-18", 5),                                          # conflict
        ("KK-2", "1", "6.00", "x", "2026-09-18", 6),                                          # conflict
        ("KK-3", "1", "500.00", "x", "2026-09-18", 7),                                        # > gross
        ("KK-4", "one", "1.00", "x", "2026-09-18", 8),                                        # unreadable
    ], "order_id string, line_no string, correct_discount_ghs string, reason string, "
       "raised_on string, file_row int")
    lines = spark.createDataFrame([
        ("KK-1", 1, dt.datetime(2026, 3, 5, 19), Decimal("100.00"), Decimal("0.00")),
        ("KK-2", 1, dt.datetime(2026, 3, 5, 19), Decimal("100.00"), Decimal("0.00")),
        ("KK-3", 1, dt.datetime(2026, 3, 5, 19), Decimal("100.00"), Decimal("0.00")),
    ], "order_id string, line_no int, order_ts timestamp, gross_ghs decimal(14,2), "
       "discount_before decimal(12,2)")
    got = {r.file_row: r.outcome for r in dq.classify_corrections(raw, lines).collect()}
    assert got == {2: "applied", 3: "duplicate_in_file", 4: "no_matching_order_line",
                   5: "conflicting_amounts", 6: "conflicting_amounts", 7: "invalid", 8: "invalid"}
