# Cleaning-rule test: legacy and platform clickstream files are mapped onto one shared vocabulary.

import datetime as dt  # builds event timestamps
from decimal import Decimal  # exact decimal prices for the comparisons

from helpers_transform import _ev, _write  # event builder and parquet writer
from kloudkart import schemas  # the legacy and platform clickstream contracts
from kloudkart import transform as X  # the cleaning functions under test


def test_legacy_and_platform_map_to_one_vocabulary(spark, tmp_path):  # both sources must end up with the same event words
    """Proves legacy and platform clickstream files map to the same event names, prices, customer ids and partitions."""
    ts = dt.datetime(2025, 3, 1, 12, 0)  # a naive legacy timestamp
    leg = _write(tmp_path, "clickstream/year=2025/month=03", schemas.CLICKSTREAM_LEGACY, [  # writes two legacy events
        _ev(event_id="E1", event_type="page_view", event_ts=ts, price_ghs=10.5),  # legacy view, price in cedis
        _ev(event_id="E2", event_type="cart_add", event_ts=ts, price_ghs=10.5)])  # legacy cart add
    plat = _write(tmp_path, "clickstream/ingest_date=2025-08-01", schemas.CLICKSTREAM_PLATFORM, [  # writes two platform events
        _ev(event_id="ev3", event_type="view", customer_id=0,  # platform view from an anonymous (0) customer
            event_ts=dt.datetime(2025, 8, 1, 9, tzinfo=dt.timezone.utc),  # timezone-aware platform timestamp
            price_pesewas=1050, app_version="5.4.4"),  # price in pesewas plus an app version
        _ev(event_id="ev4", event_type="add_to_cart", customer_id=42,  # platform cart add by a known customer
            event_ts=dt.datetime(2025, 8, 1, 9, tzinfo=dt.timezone.utc),  # timezone-aware platform timestamp
            price_pesewas=1999, app_version=None)])  # price in pesewas, no app version
    df = X.read_clickstream(spark, schemas.CLICKSTREAM_LEGACY, leg).unionByName(  # reads the legacy file, then unions with
        X.read_clickstream(spark, schemas.CLICKSTREAM_PLATFORM, plat))  # the platform file read the same way
    got = {r.event_id: r for r in df.collect()}  # indexes the rows by event id
    assert got["E1"].event_type == "view" and got["ev3"].event_type == "view"  # both view spellings become "view"
    assert got["E2"].event_type == "cart_add" and got["ev4"].event_type == "cart_add"  # both cart spellings become "cart_add"
    # pesewas -> cedis, exact decimals
    assert got["ev3"].price_ghs == Decimal("10.50") and got["ev4"].price_ghs == Decimal("19.99")  # pesewas turn into exact cedis
    # anonymous: NULL on legacy, 0 on platform -> NULL everywhere
    assert got["E1"].customer_id is None and got["ev3"].customer_id is None  # anonymous customers are NULL in both sources
    assert got["ev4"].customer_id == 42  # a known customer id is kept
    # naive legacy timestamp is Ghana local = UTC: unchanged wall clock
    assert got["E1"].event_ts == ts  # the legacy wall-clock time is unchanged
    assert got["E1"].arrival_partition == "2025-03"  # the legacy arrival partition is the month
    assert got["E1"].source_file == "clickstream/year=2025/month=03/part-00000.parquet"  # the source file is a relative path
    assert got["ev3"].arrival_partition == "2025-08-01"  # the platform arrival partition is the ingest date
