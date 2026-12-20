# The data steps of the scale test: read and replicate the raw events, scan their keys, write the throw-away table.
import time

from pyspark.sql import functions as F

from kloudkart import contracts
from kloudkart import transform as X  # the build's own transform code
from kloudkart.pipeline import (
    CONTRACT_BY_KEY,
    files_in_arrival_window,
    scope_filter,
    union_frames,
)
from kloudkart.tables import COMMON_PROPS  # production table properties

from .config import TABLE


def replicate(raw, n: int):
    """Returns every row n times. Copies after the first get '#<copy>' on event_id, session_id and order_id.

    Only these identity keys are made unique. customer_id and product_id stay shared on purpose: they point at
    real customers and products, so the copies join and skew like real data.
    """
    if n == 1:
        return raw
    copies = F.broadcast(raw.sparkSession.range(n).withColumnRenamed("id", "_copy"))  # 0..n-1, sent to every task
    out = raw.crossJoin(copies)
    suffix = F.when(F.col("_copy") > 0, F.concat(F.lit("#"), F.col("_copy").cast("string")))  # NULL for copy 0
    for key in ("event_id", "session_id", "order_id"):
        out = out.withColumn(key, F.when(F.col(key).isNull(), None).otherwise(F.concat_ws("", F.col(key), suffix)))
    return out.drop("_copy")


def load_events(spark, s, ns):
    """Reads and replicates the raw clickstream; returns files, checked rows, scope condition and valid rows."""
    files = files_in_arrival_window(contracts.discover(s.clickstream_dir, "clickstream"), ns.scope)
    products = spark.table("lake.curated.products").drop("ingest_run_id")
    attrs = X.file_attributes(spark, [(f.path, f.partition) for f in files])
    formats = [k for k in ("clickstream/legacy", "clickstream/platform") if contracts.files_for(files, k)]
    raw = union_frames([X.read_clickstream(spark, CONTRACT_BY_KEY[k], contracts.files_for(files, k), attrs)
                        for k in formats])
    raw = replicate(raw, ns.replicas)
    month = F.coalesce(F.date_format("event_ts", "yyyy-MM"), F.substring("arrival_partition", 1, 7))  # event month, else arrival
    checked = X.event_reject_reason(raw, products).withColumn("period_month", month)
    scope_cond = F.lit(True) if ns.scope is None else F.col("period_month") == ns.scope
    valid = checked.filter(scope_cond).filter("reject_reason IS NULL")
    return files, checked, scope_cond, valid


def key_scan(checked, scope_cond, files, ns):
    """Scans event keys once; returns duplicate keys, rows read, duplicate count and seconds.

    Raises if the rows read differ from the footer row counts times the replicas. That check is the proof that
    replicate() made exactly ns.replicas copies of every row.
    """
    t0 = time.time()
    scanned = X.scan_event_keys(checked, scope_cond).localCheckpoint(eager=True)
    acct, dups = X.split_event_keys(scanned)
    n_dups = dups.count()
    scan_s = time.time() - t0
    read_rows = sum(r["count"] for r in acct)
    footer_rows = sum(f.num_rows for f in files) * ns.replicas
    if read_rows != footer_rows:
        raise RuntimeError(f"read {read_rows:,} rows, footers x replicas say {footer_rows:,}")
    return dups, read_rows, n_dups, scan_s


def write_events(spark, ns, valid, dups):
    """Writes deduplicated events into a fresh throw-away Iceberg table; returns rows written and seconds."""
    props = {k: v for k, v in COMMON_PROPS.items() if k != "write.wap.enabled"}  # production properties minus WAP
    plist = ", ".join(f"'{k}'='{v}'" for k, v in props.items())
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bench")
    drop_table(spark)  # leftovers of an earlier run
    spark.sql(f"""
        CREATE TABLE {TABLE} USING iceberg PARTITIONED BY (months(event_ts))
        TBLPROPERTIES ({plist})
        AS SELECT * FROM lake.curated.events WHERE false""")  # empty table with the events schema
    t0 = time.time()
    good = X.finalise_events(X.dedupe_events_keyed(valid, dups), "scale-test")
    good.writeTo(TABLE).overwrite(scope_filter("event_ts", ns.scope))
    write_s = time.time() - t0
    return spark.table(TABLE).count(), write_s


def drop_table(spark):
    """Removes the throw-away table together with its files, if it exists."""
    spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
