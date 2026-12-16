# Entry script: what each data problem would do to the promotion numbers if left uncaught (kk impact).
# Read-only and lock-free. Output: evidence/findings/<env>/impact.json and impact_by_promo.csv
import argparse  # command-line parsing for this read-only job
import sys  # module search path and exit code

sys.path.insert(0, "/home/jovyan/work")  # lets the kloudkart package and the helper packages be imported from the work folder

from jobs.impact_parts.report import build_report  # noqa: E402  # assembles the report
from jobs.impact_parts.rows import promo_rows  # noqa: E402  # per-promotion figures for every variant
from jobs.impact_parts.writer import write_report  # noqa: E402  # saves the JSON and CSV
from kloudkart import config as C  # noqa: E402  # settings loader
from kloudkart.spark import build_session  # noqa: E402  # builds the Spark session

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
