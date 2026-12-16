# Cleaning-rule tests: source paths are made relative and the file-attributes join agrees with path derivation.

import datetime as dt  # builds event timestamps

from helpers_transform import _ev, _write  # event builder and parquet writer
from kloudkart import schemas  # the platform clickstream contract
from kloudkart import transform as X  # the cleaning functions under test


def test_relative_source_paths():  # absolute paths are cut down to the dataset-relative part
    """Proves full file paths are shortened to start at the clickstream or orders folder."""
    assert X.relative_path("file:/home/jovyan/data/history/clickstream/year=2025/month=03/"  # a file: URI, first half
                           "part-00000.parquet") == "clickstream/year=2025/month=03/part-00000.parquet"  # second half, result
    assert (X.relative_path("/x/orders/export_date=2026-01-05/part-00000.parquet") ==  # a plain absolute path
            "orders/export_date=2026-01-05/part-00000.parquet")  # becomes the dataset-relative path


def test_file_attributes_join_matches_path_derivation(spark, tmp_path):  # both ways of finding the source agree
    """Proves joining file attributes gives the same source file and partition as deriving them from the path."""
    files = _write(tmp_path, "clickstream/ingest_date=2025-08-01", schemas.CLICKSTREAM_PLATFORM, [  # one platform event
        _ev(event_id="ev1", event_type="view", customer_id=1,  # a valid event
            event_ts=dt.datetime(2025, 8, 1, 9, tzinfo=dt.timezone.utc),  # a normal timestamp
            price_pesewas=100, app_version=None)])  # price and no app version
    attrs = X.file_attributes(spark, [(files[0], "2025-08-01")])  # file attributes for the single file
    a = X.read_clickstream(spark, schemas.CLICKSTREAM_PLATFORM, files, attrs).first()  # read using the attributes join
    b = X.read_clickstream(spark, schemas.CLICKSTREAM_PLATFORM, files).first()  # read deriving the path directly
    assert (a.source_file, a.arrival_partition) == (b.source_file, b.arrival_partition)  # both give the same source info
    assert a.file_seq == 0  # the only file has sequence number zero
