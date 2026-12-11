"""Unit tests for the cleaning rules, on hand-made rows that pin each finding."""

import datetime as dt
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql import functions as F

from kloudkart import schemas
from kloudkart import transform as X


def _write(tmp_path, folder, contract, rows):
    d = tmp_path / folder
    d.mkdir(parents=True)
    t = pa.Table.from_pylist(rows, schema=contract.arrow)
    pq.write_table(t, d / "part-00000.parquet")
    return [str(d / "part-00000.parquet")]


def _ev(**kw):
    base = dict(event_id="E1", session_id="S1", customer_id=None, product_id=10001,
                event_type="page_view", device="android", city="Accra", referrer="direct",
                order_id=None)
    base.update(kw)
    return base


def test_legacy_and_platform_map_to_one_vocabulary(spark, tmp_path):
    ts = dt.datetime(2025, 3, 1, 12, 0)
    leg = _write(tmp_path, "clickstream/year=2025/month=03", schemas.CLICKSTREAM_LEGACY, [
        _ev(event_id="E1", event_type="page_view", event_ts=ts, price_ghs=10.5),
        _ev(event_id="E2", event_type="cart_add", event_ts=ts, price_ghs=10.5)])
    plat = _write(tmp_path, "clickstream/ingest_date=2025-08-01", schemas.CLICKSTREAM_PLATFORM, [
        _ev(event_id="ev3", event_type="view", customer_id=0,
            event_ts=dt.datetime(2025, 8, 1, 9, tzinfo=dt.timezone.utc),
            price_pesewas=1050, app_version="5.4.4"),
        _ev(event_id="ev4", event_type="add_to_cart", customer_id=42,
            event_ts=dt.datetime(2025, 8, 1, 9, tzinfo=dt.timezone.utc),
            price_pesewas=1999, app_version=None)])
    df = X.read_clickstream(spark, schemas.CLICKSTREAM_LEGACY, leg).unionByName(
        X.read_clickstream(spark, schemas.CLICKSTREAM_PLATFORM, plat))
    got = {r.event_id: r for r in df.collect()}
    assert got["E1"].event_type == "view" and got["ev3"].event_type == "view"
    assert got["E2"].event_type == "cart_add" and got["ev4"].event_type == "cart_add"
    # pesewas -> cedis, exact decimals
    assert got["ev3"].price_ghs == Decimal("10.50") and got["ev4"].price_ghs == Decimal("19.99")
    # anonymous: NULL on legacy, 0 on platform -> NULL everywhere
    assert got["E1"].customer_id is None and got["ev3"].customer_id is None
    assert got["ev4"].customer_id == 42
    # naive legacy timestamp is Ghana local = UTC: unchanged wall clock
    assert got["E1"].event_ts == ts
    assert got["E1"].arrival_partition == "2025-03"
    assert got["ev3"].arrival_partition == "2025-08-01"


def test_unknown_event_type_is_quarantined_not_dropped(spark, tmp_path):
    plat = _write(tmp_path, "clickstream/ingest_date=2025-08-01", schemas.CLICKSTREAM_PLATFORM, [
        _ev(event_id="ev1", event_type="product_view", customer_id=1,
            event_ts=dt.datetime(2025, 8, 1, 9, tzinfo=dt.timezone.utc),
            price_pesewas=100, app_version=None)])
    products = spark.createDataFrame([(10001, "Phones and Accessories")], "product_id int, category string")
    df = X.event_reject_reason(X.read_clickstream(spark, schemas.CLICKSTREAM_PLATFORM, plat), products)
    assert df.first().reject_reason == "unknown_event_type"


def test_event_cannot_happen_after_it_arrived(spark, tmp_path):
    plat = _write(tmp_path, "clickstream/ingest_date=2025-08-01", schemas.CLICKSTREAM_PLATFORM, [
        _ev(event_id="ev1", event_type="view", customer_id=1,
            event_ts=dt.datetime(2025, 8, 2, 0, 0, 1, tzinfo=dt.timezone.utc),
            price_pesewas=100, app_version=None)])
    products = spark.createDataFrame([(10001, "Phones and Accessories")], "product_id int, category string")
    df = X.event_reject_reason(X.read_clickstream(spark, schemas.CLICKSTREAM_PLATFORM, plat), products)
    assert df.first().reject_reason == "event_after_its_arrival"


def _dedupe_input(spark, rows):
    cols = ("event_id string, event_ts timestamp, event_type string, session_id string, "
            "customer_id bigint, product_id int, price_ghs decimal(12,2), device string, "
            "city string, referrer string, order_id string, arrival_partition string, "
            "source_file string")
    return spark.createDataFrame(rows, cols)


def test_dedupe_keeps_first_arrival_and_counts_copies(spark):
    ts = dt.datetime(2026, 2, 10, 10)
    row = ("ev1", ts, "view", "s-1", None, 1, Decimal("1.00"), "ios", "Accra", "direct", None)
    df = _dedupe_input(spark, [row + ("2026-02-16", "f-resend"), row + ("2026-02-10", "f-orig"),
                               ("ev2", ts, "view", "s-1", None, 1, Decimal("1.00"), "ios",
                                "Accra", "direct", None, "2026-02-10", "f-orig")])
    out = {r.event_id: r for r in X.dedupe_events(df).collect()}
    assert len(out) == 2
    assert out["ev1"].source_file == "f-orig" and out["ev1"].copies_received == 2
    assert out["ev2"].copies_received == 1


def test_dedupe_refuses_conflicting_copies(spark):
    ts = dt.datetime(2026, 2, 10, 10)
    a = ("ev1", ts, "view", "s-1", None, 1, Decimal("1.00"), "ios", "Accra", "direct", None,
         "2026-02-10", "f1")
    b = ("ev1", ts, "view", "s-1", None, 1, Decimal("9.99"), "ios", "Accra", "direct", None,
         "2026-02-16", "f2")
    with pytest.raises(Exception, match="conflicting duplicate"):
        X.dedupe_events(_dedupe_input(spark, [a, b])).collect()


def _order(**kw):
    base = dict(order_id="KK-1", line_no=1, customer_id=7, product_id=10001, quantity=1,
                unit_price_ghs=Decimal("100.00"), discount_ghs=Decimal("0.00"), promo_code=None,
                channel="app", city="Accra", status="delivered",
                exported_at=dt.datetime(2026, 6, 2, 2, 15))
    base.update(kw)
    return base


@pytest.mark.parametrize("recorded, channel, expected_shift", [
    (dt.datetime(2025, 2, 28, 23, 30), "app", 0),       # day before the defect
    (dt.datetime(2025, 3, 1, 1, 10), "app", -3600),     # first affected local day
    (dt.datetime(2025, 3, 1, 1, 10), "web", 0),         # only the app channel
    (dt.datetime(2026, 4, 30, 23, 59), "app", -3600),   # last affected day
    (dt.datetime(2026, 5, 1, 2, 0), "app", 0),          # after the fix
])
def test_gateway_clock_skew_window(spark, tmp_path, recorded, channel, expected_shift):
    files = _write(tmp_path, "orders/export_date=2026-06-02", schemas.ORDERS_LEGACY,
                   [_order(order_ts=recorded, channel=channel)])
    r = X.read_orders(spark, schemas.ORDERS_LEGACY, files).first()
    assert r.ts_correction_seconds == expected_shift
    assert r.order_ts == recorded + dt.timedelta(seconds=expected_shift)
    assert r.order_ts_recorded == recorded


def test_platform_customer_ids_are_numeric_and_bad_ones_quarantined(spark, tmp_path):
    files = _write(tmp_path, "orders/export_date=2025-09-02", schemas.ORDERS_PLATFORM, [
        _order(order_id="KK-1", customer_id="C0001234", order_ts=dt.datetime(2025, 8, 3, 10)),
        _order(order_id="KK-2", customer_id="1234", order_ts=dt.datetime(2025, 8, 3, 10))])
    products = spark.createDataFrame([(10001, "Phones and Accessories")], "product_id int, category string")
    got = {r.order_id: r for r in X.order_reject_reason(
        X.read_orders(spark, schemas.ORDERS_PLATFORM, files), products).collect()}
    assert got["KK-1"].customer_id == 1234 and got["KK-1"].reject_reason is None
    assert got["KK-2"].reject_reason == "bad_customer_id"


def test_reexport_latest_copy_wins(spark):
    rows = [("KK-1", 1, "pending", dt.datetime(2025, 12, 2, 2, 15), "a"),
            ("KK-1", 1, "delivered", dt.datetime(2026, 1, 5, 2, 15), "b"),
            ("KK-2", 1, "delivered", dt.datetime(2025, 12, 2, 2, 15), "a")]
    df = spark.createDataFrame(rows, "order_id string, line_no int, status string, "
                                     "exported_at timestamp, source_file string")
    out = {r.order_id: r for r in X.dedupe_order_lines(df).collect()}
    assert out["KK-1"].status == "delivered" and out["KK-1"].export_copies == 2
    assert out["KK-2"].export_copies == 1


def test_arrival_window_covers_lateness():
    first, last, legacy = X.arrival_window("2026-01")
    assert first == "2026-01-01" and last == "2026-02-11"
    assert legacy == {"2026-01", "2026-02"}
