"""Triple the volume without storing it: the events phase at N x the history.

    make scale-test ARGS="--replicas 3 --scope 2025-11"   # one month at 3x
    make scale-test ARGS="--replicas 1 --scope 2025-11"   # same month at 1x
    make scale-test ARGS="--replicas 3"                   # whole history at 3x (needs ~25 GB free)
    make scale-test ARGS="--replicas 3 --scan-only"       # whole history at 3x, key scan only (~6 GB)

The raw exports are read once and every row is emitted `replicas` times, the
copies made distinct by suffixing event_id, session_id and order_id with
`#<copy>` (copy 0 keeps the original ids). The duplicates the platform re-sent
stay duplicates inside each copy, so the expected duplicate count is exactly
`replicas` x the 1x count. Nothing is stored at 3x except the output, which goes
to the throw-away table lake.bench.events_scale (dropped with its files at the end).

The events phase is the same code the build runs (kloudkart.transform:
explicit-schema reads, validation, one key scan, keyed dedupe, the curated
write with the production table properties). It is 76 % of a full rebuild
(837 of 1,108 s, evidence/stages/tuned-full-v2.md), so it is what decides
whether the 20- and 3-minute targets survive triple the data.

Results: one JSON row per run appended to evidence/scale/scale_test.jsonl.
"""

import argparse
import datetime as dt
import json
import os
import sys
import threading
import time

sys.path.insert(0, "/home/jovyan/work")

from pyspark.sql import functions as F  # noqa: E402

from kloudkart import contracts  # noqa: E402
from kloudkart import transform as X  # noqa: E402
from kloudkart.config import load_settings  # noqa: E402
from kloudkart.pipeline import CONTRACT_BY_KEY, _files_in_arrival_window, _scope_filter, _union  # noqa: E402
from kloudkart.runtime import MIN_FREE_WHILE_RUNNING_GB, free_gb  # noqa: E402
from kloudkart.spark import build_session  # noqa: E402
from kloudkart.tables import COMMON_PROPS  # noqa: E402

OUT = "/home/jovyan/work/evidence/scale/scale_test.jsonl"
TABLE = "lake.bench.events_scale"
MIN_FREE_GB = 8      # refuse to start below this; the run's watchdog stops at 5 GB


def replicate(raw, n: int):
    """Every row n times; copies > 0 get '#<copy>' on their ids."""
    if n == 1:
        return raw
    spark = raw.sparkSession
    copies = F.broadcast(spark.range(n).withColumnRenamed("id", "_copy"))
    j = raw.crossJoin(copies)
    sfx = F.when(F.col("_copy") > 0, F.concat(F.lit("#"), F.col("_copy").cast("string")))
    for c in ("event_id", "session_id", "order_id"):
        j = j.withColumn(c, F.when(F.col(c).isNull(), None)
                         .otherwise(F.concat_ws("", F.col(c), sfx)))
    return j.drop("_copy")


def disk_watchdog(spark, seen: dict) -> threading.Event:
    """As RunContext's: cancel every job if free disk falls below the floor."""
    stop = threading.Event()

    def watch():
        while not stop.wait(5):
            free = free_gb()
            seen["min_free_gb"] = round(min(free, seen.get("min_free_gb", free)), 1)
            if free < MIN_FREE_WHILE_RUNNING_GB:
                print(f"DISK GUARD: {free:.1f} GB free, cancelling", flush=True)
                spark.sparkContext.cancelAllJobs()
                return
    threading.Thread(target=watch, daemon=True).start()
    return stop


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--replicas", type=int, default=3)
    ap.add_argument("--scope", help="one month YYYY-MM (default: the whole history)")
    ap.add_argument("--scan-only", action="store_true",
                    help="stop after the key scan (the full-history write at 3x needs ~24 GB "
                         "of shuffle and output; the scan alone needs ~6 GB)")
    ns = ap.parse_args()
    if free_gb() < MIN_FREE_GB:
        print(f"only {free_gb():.1f} GB free; need {MIN_FREE_GB} GB to start", file=sys.stderr)
        return 2

    spark = build_session(f"kk-scale-{ns.replicas}x-{ns.scope or 'full'}", "tuned")
    s = load_settings()
    seen: dict = {}
    stop_watch = disk_watchdog(spark, seen)
    t0 = time.time()
    files = _files_in_arrival_window(contracts.discover(s.clickstream_dir, "clickstream"), ns.scope)
    products = spark.table("lake.curated.products").drop("ingest_run_id")
    attrs = X.file_attributes(spark, [(f.path, f.partition) for f in files])
    raw = _union([X.read_clickstream(spark, CONTRACT_BY_KEY[k], contracts.files_for(files, k), attrs)
                  for k in ("clickstream/legacy", "clickstream/platform")
                  if contracts.files_for(files, k)])
    raw = replicate(raw, ns.replicas)
    checked = X.event_reject_reason(raw, products).withColumn(
        "period_month",
        F.coalesce(F.date_format("event_ts", "yyyy-MM"), F.substring("arrival_partition", 1, 7)))
    scope_cond = F.lit(True) if ns.scope is None else F.col("period_month") == ns.scope
    valid = checked.filter(scope_cond).filter("reject_reason IS NULL")

    t_scan = time.time()
    scanned = X.scan_event_keys(checked, scope_cond).localCheckpoint(eager=True)
    acct, dups = X.split_event_keys(scanned)
    n_dups = dups.count()
    scan_s = time.time() - t_scan
    read_rows = sum(r["count"] for r in acct)
    footer_rows = sum(f.num_rows for f in files) * ns.replicas
    if read_rows != footer_rows:
        raise RuntimeError(f"read {read_rows:,} rows, footers x replicas say {footer_rows:,}")

    if ns.scan_only:
        stop_watch.set()
        return record(spark, ns, files, read_rows, n_dups, None, time.time() - t0, scan_s,
                      None, seen)

    props = {k: v for k, v in COMMON_PROPS.items() if k != "write.wap.enabled"}
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bench")
    spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
    spark.sql(f"""CREATE TABLE {TABLE} USING iceberg PARTITIONED BY (months(event_ts))
                  TBLPROPERTIES ({", ".join(f"'{k}'='{v}'" for k, v in props.items())})
                  AS SELECT * FROM lake.curated.events WHERE false""")
    t_write = time.time()
    good = X.finalise_events(X.dedupe_events_keyed(valid, dups), "scale-test")
    good.writeTo(TABLE).overwrite(_scope_filter("event_ts", ns.scope))
    write_s = time.time() - t_write
    written = spark.table(TABLE).count()
    total_s = time.time() - t0
    stop_watch.set()
    spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
    return record(spark, ns, files, read_rows, n_dups, written, total_s, scan_s, write_s, seen)


def record(spark, ns, files, read_rows, n_dups, written, total_s, scan_s, write_s, seen) -> int:
    row = {"replicas": ns.replicas, "scope": ns.scope or "full", "scan_only": ns.scan_only,
           "app_id": spark.sparkContext.applicationId,
           "files": len(files), "raw_rows_read": read_rows, "duplicate_ids": n_dups,
           "rows_written": written, "seconds_total": round(total_s, 1),
           "seconds_key_scan": round(scan_s, 1), "seconds_write": round(write_s, 1) if write_s is not None else None,
           "min_free_disk_gb": seen.get("min_free_gb"),
           "taken_at": dt.datetime.now(dt.UTC).isoformat(timespec="seconds")}
    print(json.dumps(row))
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "a") as f:
        f.write(json.dumps(row) + "\n")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
