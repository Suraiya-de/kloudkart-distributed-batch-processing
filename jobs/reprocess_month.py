# Entry script: reprocess one month of the curated history without touching the others (kk month 2025-11).
# Replaces only that month's rows, re-applies corrections, recomputes promotions, publishes atomically.
import sys  # gives access to the module search path
from pathlib import Path  # locates the project folder from this file

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # the project folder, so the packages import from anywhere

from kloudkart import (  # command-line helpers and the pipeline that does the work
    cli,
    pipeline,
)

DESCRIPTION = "Reprocess one month of the curated history without touching the others."  # first line of the old docstring, used for --help


def main() -> int:  # reprocesses the requested month and returns the process exit code
    """Reprocesses only the month given by --month under the pipeline lock and returns 0."""
    ap = cli.parser(DESCRIPTION)  # builds the standard argument parser
    ap.add_argument("--month", required=True, type=cli.month_arg, help="YYYY-MM")  # the month to reprocess, validated by month_arg
    ns = ap.parse_args()  # reads the command line
    spark, _, ctx = cli.start("reprocess_month", ns)  # starts the Spark session and the run context (lock, run record)
    with ctx:  # holds the pipeline lock and records the run's end status on exit
        pipeline.run(spark, ctx, scope=ns.month)  # runs the pipeline restricted to that one month
    return 0  # success


if __name__ == "__main__":  # only when executed as a script, not when imported
    cli.exit_code(main)  # turns main()'s result into the process exit code
