# Entry script: did the last run finish, and what is published? (kk status / kk reconcile)
# Read-only and lock-free, so it is safe to run while another job is running.
import argparse  # command-line parsing for this read-only job
import sys  # module search path and exit code
from pathlib import Path  # locates the project folder from this file

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # the project folder, so the packages import from anywhere

from jobs.status_parts.published import print_published  # main vs staging report
from jobs.status_parts.quality import (
    print_audit,  # tags, quality and reconciliation report
)
from jobs.status_parts.runs import print_runs  # recent runs report
from kloudkart import config as C  # settings loader
from kloudkart.spark import build_session  # builds the Spark session

DESCRIPTION = "Answer the on-call questions: did the last run finish, and what is published?"  # first line of the old docstring, used for --help


def main() -> int:  # prints the status report and returns the process exit code
    """Prints the recent runs, what is published on main versus staging, and audit results, without taking any lock."""
    ap = argparse.ArgumentParser(description=DESCRIPTION)  # parser with the help text
    ap.add_argument("--reconciliation", action="store_true")  # also print reconciliation per month
    ap.add_argument("--runs", type=int, default=10)  # how many recent runs to list
    ns = ap.parse_args()  # reads the command line
    s = C.load_settings()  # loads the project settings
    spark = build_session("kk-status", "default")  # starts Spark with the default profile
    if not spark.catalog.tableExists(s.table("runs")):  # nothing has been built yet
        print("No pipeline tables yet: run `kk rebuild`.")  # tells the operator what to do first
        return 0  # nothing more to report

    runs = spark.table(s.table("runs"))  # the audit run log
    print_runs(runs, ns.runs)  # recent runs and their outcomes
    print_published(spark, s)  # main vs staging per table
    print_audit(spark, s, runs, ns.reconciliation)  # audit tags, quality and reconciliation
    return 0  # success


if __name__ == "__main__":  # only when executed as a script, not when imported
    sys.exit(main())  # passes main()'s result to the process exit code
