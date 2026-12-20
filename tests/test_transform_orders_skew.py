# Cleaning-rule tests: the app gateway clock-skew window and its boundary hour settled by purchase events.

import datetime as dt  # builds order timestamps

import pytest  # provides parametrize
from helpers_transform import _order, _write  # order builder and parquet writer

from kloudkart import schemas  # the order contracts
from kloudkart import transform as X  # the cleaning functions under test


@pytest.mark.parametrize("recorded, channel, expected_shift", [  # five cases around the defect window
    (dt.datetime(2025, 2, 28, 23, 30), "app", 0),       # day before the defect
    (dt.datetime(2025, 3, 1, 1, 10), "app", -3600),     # first affected local day
    (dt.datetime(2025, 3, 1, 1, 10), "web", 0),         # only the app channel
    (dt.datetime(2026, 4, 30, 23, 59), "app", -3600),   # last affected day
    (dt.datetime(2026, 5, 1, 2, 0), "app", 0),          # after the fix
])  # end of the parameter list


def test_gateway_clock_skew_window(spark, tmp_path, recorded, channel, expected_shift):  # shift applies only inside the window
    """Proves app orders inside the gateway clock-skew period are shifted back an hour and others are left alone."""
    files = _write(tmp_path, "orders/export_date=2026-06-02", schemas.ORDERS_LEGACY,  # writes one legacy order file
                   [_order(order_ts=recorded, channel=channel)])  # with the recorded time and channel under test
    r = X.read_orders(spark, schemas.ORDERS_LEGACY, files).first()  # reads and corrects the order
    assert r.ts_correction_seconds == expected_shift  # the correction equals the expected shift
    assert r.order_ts == recorded + dt.timedelta(seconds=expected_shift)  # corrected time is recorded plus the shift
    assert r.order_ts_recorded == recorded  # the original recorded time is kept


def test_skew_boundary_hour_is_settled_by_purchase_events(spark, tmp_path):  # purchase events decide the boundary hour
    """Proves orders at the skew boundary hour are corrected or kept based on their purchase event time."""
    files = _write(tmp_path, "orders/export_date=2026-06-02", schemas.ORDERS_PLATFORM, [  # writes two platform orders
        # last affected day, 23:40 real time, recorded 00:40 next day
        _order(order_id="KK-late", customer_id="C0000001",  # the order that was recorded an hour late
               order_ts=dt.datetime(2026, 5, 1, 0, 40)),  # recorded time just after the boundary
        # first fixed day, 00:40 real time, recorded correctly
        _order(order_id="KK-early", customer_id="C0000002",  # the order recorded correctly
               order_ts=dt.datetime(2026, 5, 1, 0, 40))])  # the same recorded time as the late one
    purchases = spark.createDataFrame([  # the purchase events that tell the two orders apart
        ("KK-late", dt.datetime(2026, 4, 30, 23, 39, 30)),  # the late order's purchase was before midnight
        ("KK-early", dt.datetime(2026, 5, 1, 0, 39, 30))], "order_id string, event_ts timestamp")  # the other after midnight
    raw = X.read_orders(spark, schemas.ORDERS_PLATFORM, files)  # reads the orders
    got = {r.order_id: r for r in X.resolve_skew_boundary(raw, purchases).collect()}  # resolves the boundary, indexes by id
    assert got["KK-late"].order_ts == dt.datetime(2026, 4, 30, 23, 40)  # the late order moves back an hour
    assert got["KK-late"].ts_correction_seconds == -3600  # with a one-hour correction
    assert got["KK-early"].order_ts == dt.datetime(2026, 5, 1, 0, 40)  # the early order is unchanged
    assert got["KK-early"].ts_correction_seconds == 0  # with no correction
