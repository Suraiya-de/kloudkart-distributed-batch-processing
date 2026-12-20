# Entry script: what each data problem would do to the promotion numbers if left uncaught (kk impact).
# Read-only and lock-free. Output: evidence/findings/<env>/impact.json and impact_by_promo.csv
import argparse  # command-line parsing for this read-only job
import sys  # module search path and exit code
from pathlib import Path  # locates the project folder from this file

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # the project folder, so the packages import from anywhere

from jobs.impact_parts.report import build_report  # assembles the report
from jobs.impact_parts.rows import promo_rows  # per-promotion figures for every variant
from jobs.impact_parts.writer import write_report  # saves the JSON and CSV
from kloudkart import config as C  # settings loader
from kloudkart.spark import build_session  # builds the Spark session

DESCRIPTION = "What each data problem would do to the promotion numbers if left uncaught."  # first line of the old docstring, used for --help


def main() -> int:  # computes the impact of each problem and writes the report
    """Works out what each uncaught data problem would do to promotion numbers, then saves and prints the report."""
    ap = argparse.ArgumentParser(description=DESCRIPTION)  # parser with the help text
    ap.parse_args()  # this job takes no options; still rejects unknown ones
    s = C.load_settings()  # loads the project settings
    spark = build_session("kk-impact", "tuned")  # starts Spark with the tuned profile
    rows = promo_rows(spark, s)  # figures per promotion under every variant
    report = build_report(rows)  # assembles the report
    write_report(s, report, rows)  # saves it and prints it
    return 0  # success


if __name__ == "__main__":  # only when executed as a script, not when imported
    sys.exit(main())  # passes main()'s result to the process exit code
