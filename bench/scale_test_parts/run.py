# The scale test itself: read, replicate, scan the keys and (unless --scan-only) write, then record the run.
import sys  # stderr for the low-disk message
import time  # run timing

from kloudkart.config import load_settings  # reads the environment settings
from kloudkart.runtime import free_gb  # free disk space probe
from kloudkart.spark import build_session  # Spark session factory

from .args import parse_args  # command-line options
from .load import load_events  # read, replicate and validate
from .record import record  # result row
from .scan import key_scan  # duplicate-key scan
from .settings import MIN_FREE_GB, TABLE  # floor and throw-away table name
from .watchdog import disk_watchdog  # disk guard thread
from .write import write_events  # throw-away write


def main(description: str) -> int:  # runs the test and returns the exit code
    """Runs the scale test (read, scan, optional write, record) and returns 0, or 2 if disk space is too low."""
    ns = parse_args(description)  # command-line options
    if free_gb() < MIN_FREE_GB:  # not enough disk to start safely
        print(f"only {free_gb():.1f} GB free; need {MIN_FREE_GB} GB to start", file=sys.stderr)  # explain why
        return 2  # refuse to start

    spark = build_session(f"kk-scale-{ns.replicas}x-{ns.scope or 'full'}", "tuned")  # tuned Spark session named after the run
    s = load_settings()  # environment settings
    seen: dict = {}  # filled by the watchdog with the lowest free disk
    stop_watch = disk_watchdog(spark, seen)  # start the disk guard
    t0 = time.time()  # start of the measured work
    files, checked, scope_cond, valid = load_events(spark, s, ns)  # read, replicate, validate
    dups, read_rows, n_dups, scan_s = key_scan(checked, scope_cond, files, ns)  # find duplicated ids and verify the row count

    if ns.scan_only:  # stop before the expensive write
        stop_watch.set()  # end the disk guard
        return record(spark, ns, files, read_rows, n_dups, None,  # record a scan-only run: no rows written,
                      time.time() - t0, scan_s, None, seen)  # total time, scan time, no write time, disk figures

    written, write_s = write_events(spark, ns, valid, dups)  # write into the throw-away table and count
    total_s = time.time() - t0  # total measured seconds
    stop_watch.set()  # end the disk guard
    spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")  # remove the throw-away table with its files
    return record(spark, ns, files, read_rows, n_dups, written, total_s, scan_s, write_s, seen)  # record the full run
