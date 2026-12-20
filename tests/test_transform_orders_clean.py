# Cleaning-rule tests for orders: platform customer ids, re-export de-duplication and the arrival window.

import datetime as dt  # builds order timestamps

from helpers_transform import _order, _write  # order builder and parquet writer

from kloudkart import schemas  # the platform order contract
from kloudkart import transform as X  # the cleaning functions under test


def test_platform_customer_ids_are_numeric_and_bad_ones_quarantined(spark, tmp_path):  # only C-prefixed ids are valid
    """Proves platform ids like C0001234 become numbers and malformed ones get reject reason bad_customer_id."""
    files = _write(tmp_path, "orders/export_date=2025-09-02", schemas.ORDERS_PLATFORM, [  # writes two platform orders
        _order(order_id="KK-1", customer_id="C0001234", order_ts=dt.datetime(2025, 8, 3, 10)),  # a well-formed id
        _order(order_id="KK-2", customer_id="1234", order_ts=dt.datetime(2025, 8, 3, 10))])  # an id missing its prefix
    products = spark.createDataFrame([(10001, "Phones and Accessories")], "product_id int, category string")  # product list
    got = {r.order_id: r for r in X.order_reject_reason(  # adds reject reasons and indexes the rows by order id
        X.read_orders(spark, schemas.ORDERS_PLATFORM, files), products).collect()}  # reading the files first
    assert got["KK-1"].customer_id == 1234 and got["KK-1"].reject_reason is None  # good id becomes a number, no reason
    assert got["KK-2"].reject_reason == "bad_customer_id"  # bad id is labelled


def test_reexport_latest_copy_wins(spark):  # a later export of the same order line replaces the earlier one
    """Proves that when an order line is exported twice, the latest export wins and the copies are counted."""
    rows = [("KK-1", 1, "pending", dt.datetime(2025, 12, 2, 2, 15), "a"),  # first export of KK-1 line 1, pending
            ("KK-1", 1, "delivered", dt.datetime(2026, 1, 5, 2, 15), "b"),  # later re-export, now delivered
            ("KK-2", 1, "delivered", dt.datetime(2025, 12, 2, 2, 15), "a")]  # an order exported only once
    df = spark.createDataFrame(rows, "order_id string, line_no int, status string, "  # builds the frame, first columns
                                     "exported_at timestamp, source_file string")  # and the remaining columns
    out = {r.order_id: r for r in X.dedupe_order_lines(df).collect()}  # de-duplicates, indexes by order id
    assert out["KK-1"].status == "delivered" and out["KK-1"].export_copies == 2  # latest status wins, two copies seen
    assert out["KK-2"].export_copies == 1  # the single export has one copy


def test_arrival_window_covers_lateness():  # a month's window reaches into the next month for late files
    """Proves the arrival window for a month extends into the next month and names the legacy months it covers."""
    first, last, legacy = X.arrival_window("2026-01")  # asks for the window of January 2026
    assert first == "2026-01-01" and last == "2026-02-11"  # starts on the 1st and ends 41 days later
    assert legacy == {"2026-01", "2026-02"}  # the legacy partitions are January and February
