# The key scan: one pass over the keys of every row, finding duplicated ids and checking the row count against the file footers.
import time  # times the scan

from kloudkart import transform as X  # the build's own transform code


def key_scan(checked, scope_cond, files, ns):  # returns the duplicate keys, rows read, duplicate count and scan seconds
    """Scans event keys once; returns duplicate keys, rows read, duplicate count, seconds; raises on row mismatch."""
    t_scan = time.time()  # start of the scan
    scanned = X.scan_event_keys(checked, scope_cond).localCheckpoint(eager=True)  # scan once and keep the result
    acct, dups = X.split_event_keys(scanned)  # accounting rows and duplicated keys
    n_dups = dups.count()  # number of duplicated ids
    scan_s = time.time() - t_scan  # seconds the scan took
    read_rows = sum(r["count"] for r in acct)  # rows read, as counted by the scan
    footer_rows = sum(f.num_rows for f in files) * ns.replicas  # rows the file footers promise, times the copies
    if read_rows != footer_rows:  # the two counts must agree
        raise RuntimeError(f"read {read_rows:,} rows, footers x replicas say {footer_rows:,}")  # stop on a mismatch
    return dups, read_rows, n_dups, scan_s  # the results the run records
