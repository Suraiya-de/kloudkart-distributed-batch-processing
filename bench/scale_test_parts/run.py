# The scale test itself: read, replicate, scan the keys and (unless --scan-only) write, then record the run.
import datetime as dt
import json
import sys
import time

from kloudkart.config import load_settings
from kloudkart.runtime import free_gb
from kloudkart.spark import build_session

from .config import MIN_FREE_GB, parse_args
from .data import drop_table, key_scan, load_events, write_events
from .watchdog import disk_watchdog


def record(spark, ns, out_file, stats: dict, seen: dict) -> int:
    """Prints one run's result row, appends it to the results file, stops Spark and returns 0."""
    row = {
        "replicas": ns.replicas,
        "scope": ns.scope or "full",
        "scan_only": ns.scan_only,
        "app_id": spark.sparkContext.applicationId,  # for the history server
        **stats,  # files, rows read, duplicates, rows written and the timings
        "min_free_disk_gb": seen.get("min_free_gb"),  # lowest free disk the watchdog saw
        "taken_at": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
    }
    print(json.dumps(row))
    out_file.parent.mkdir(parents=True, exist_ok=True)
    with open(out_file, "a") as f:
        f.write(json.dumps(row) + "\n")
    spark.stop()
    return 0


def main(description: str) -> int:
    """Runs the scale test (read, scan, optional write, record) and returns 0, or 2 if disk space is too low."""
    ns = parse_args(description)
    if free_gb() < MIN_FREE_GB:
        print(f"only {free_gb():.1f} GB free; need {MIN_FREE_GB} GB to start", file=sys.stderr)
        return 2

    spark = build_session(f"kk-scale-{ns.replicas}x-{ns.scope or 'full'}", "tuned")
    s = load_settings()
    seen: dict = {}  # filled by the watchdog with the lowest free disk
    stop_watch = disk_watchdog(spark, seen)
    written = write_s = None  # stay None on a scan-only run
    try:
        t0 = time.time()
        files, checked, scope_cond, valid = load_events(spark, s, ns)
        dups, read_rows, n_dups, scan_s = key_scan(checked, scope_cond, files, ns)
        if not ns.scan_only:
            written, write_s = write_events(spark, ns, valid, dups)
        total_s = time.time() - t0
    finally:  # the same cleanup on every path: success, scan-only or a failure
        stop_watch.set()
        drop_table(spark)

    stats = {
        "files": len(files), "raw_rows_read": read_rows, "duplicate_ids": n_dups, "rows_written": written,
        "seconds_total": round(total_s, 1), "seconds_key_scan": round(scan_s, 1),
        "seconds_write": round(write_s, 1) if write_s is not None else None,
    }
    return record(spark, ns, s.evidence_dir / "scale" / "scale_test.jsonl", stats, seen)
