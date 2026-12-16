# Cleaning-rule tests: an unknown event type and an event dated after its arrival are flagged with a reject reason.

import datetime as dt  # builds event timestamps

from helpers_transform import _ev, _write  # event builder and parquet writer
from kloudkart import schemas  # the platform clickstream contract
from kloudkart import transform as X  # the cleaning functions under test


def test_unknown_event_type_is_quarantined_not_dropped(spark, tmp_path):  # an unknown type gets a reason, not deleted
    """Proves an unrecognised event type is kept and marked with reject reason unknown_event_type."""
    plat = _write(tmp_path, "clickstream/ingest_date=2025-08-01", schemas.CLICKSTREAM_PLATFORM, [  # one platform event
        _ev(event_id="ev1", event_type="product_view", customer_id=1,  # an event type the pipeline does not know
            event_ts=dt.datetime(2025, 8, 1, 9, tzinfo=dt.timezone.utc),  # a normal timestamp
            price_pesewas=100, app_version=None)])  # price and no app version
    products = spark.createDataFrame([(10001, "Phones and Accessories")], "product_id int, category string")  # product list
    df = X.event_reject_reason(X.read_clickstream(spark, schemas.CLICKSTREAM_PLATFORM, plat), products)  # adds reasons
    assert df.first().reject_reason == "unknown_event_type"  # the row is kept and labelled


def test_event_cannot_happen_after_it_arrived(spark, tmp_path):  # an event timestamp later than its arrival is rejected
    """Proves an event timestamped after its arrival day is marked event_after_its_arrival."""
    plat = _write(tmp_path, "clickstream/ingest_date=2025-08-01", schemas.CLICKSTREAM_PLATFORM, [  # one platform event
        _ev(event_id="ev1", event_type="view", customer_id=1,  # a valid event type
            event_ts=dt.datetime(2025, 8, 2, 0, 0, 1, tzinfo=dt.timezone.utc),  # one second after the arrival day ended
            price_pesewas=100, app_version=None)])  # price and no app version
    products = spark.createDataFrame([(10001, "Phones and Accessories")], "product_id int, category string")  # product list
    df = X.event_reject_reason(X.read_clickstream(spark, schemas.CLICKSTREAM_PLATFORM, plat), products)  # adds reasons
    assert df.first().reject_reason == "event_after_its_arrival"  # the row is labelled with the time-travel reason
