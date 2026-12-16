# Command-line options of the scale test.
import argparse  # command-line parsing


def parse_args(description: str):  # reads the options; description is the --help text
    """Reads --replicas, --scope and --scan-only from the command line and returns them as a namespace."""
    ap = argparse.ArgumentParser(description=description)  # parser with the one-line description
    ap.add_argument("--replicas", type=int, default=3)  # volume multiplier
    ap.add_argument("--scope", help="one month YYYY-MM (default: the whole history)")  # restrict to one month
    ap.add_argument("--scan-only", action="store_true",  # stop after the key scan
                    help="stop after the key scan (the full-history write at 3x needs ~24 GB "  # first half of the help text
                         "of shuffle and output; the scan alone needs ~6 GB)")  # second half of the help text
    return ap.parse_args()  # parse sys.argv
