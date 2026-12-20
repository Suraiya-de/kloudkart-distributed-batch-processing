# Options and constants of the scale test.
import argparse

TABLE = "lake.bench.events_scale"  # throw-away Iceberg table, dropped with its files at the end
MIN_FREE_GB = 8  # refuse to start below this; the disk watchdog stops the run at 5 GB


def parse_args(description: str):
    """Reads --replicas, --scope and --scan-only from the command line and returns them as a namespace."""
    ap = argparse.ArgumentParser(description=description)
    ap.add_argument("--replicas", type=int, default=3, help="volume multiplier")
    ap.add_argument("--scope", help="one month YYYY-MM (default: the whole history)")
    ap.add_argument(
        "--scan-only", action="store_true",
        help="stop after the key scan (the full-history write at 3x needs ~24 GB "
             "of shuffle and output; the scan alone needs ~6 GB)")
    return ap.parse_args()
