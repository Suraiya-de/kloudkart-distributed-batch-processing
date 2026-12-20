# Entry script: prove that reprocessing one month equals the full rebuild and touches nothing else (kk verify-month 2026-02).
# Writes evidence/verify/<env>/<month>.json and exits non-zero on any difference.
import json  # writes the evidence report
import sys  # gives access to the module search path
from pathlib import Path  # locates the project folder from this file

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # the project folder, so the packages import from anywhere

from jobs.verify_month_parts.checks import CHECKS  # tables to compare
from jobs.verify_month_parts.compare import (  # comparison and snapshot lookup
    compare_all,
    main_snapshots,
)
from kloudkart import (  # run context and the pipeline that does the reprocess
    cli,
    pipeline,
)

DESCRIPTION = "Prove that reprocessing one month equals the full rebuild, and touches"  # first line of the old docstring, used for --help


def main() -> int:  # reprocesses the month, compares it with the reference and reports
    """Reprocesses a month, compares it with the full-rebuild snapshots, writes evidence; exits 1 on any difference."""
    ap = cli.parser(DESCRIPTION)  # standard argument parser
    ap.add_argument("--month", required=True, type=cli.month_arg)  # the month to verify
    ns = ap.parse_args()  # reads the command line
    spark, s, ctx = cli.start("reprocess_month", ns)  # session, settings and run context (logged as a month reprocess)
    tables = {k: s.table(k) for k in CHECKS}  # full table names
    ref = main_snapshots(spark, tables)  # the currently published snapshots are the reference

    with ctx:  # holds the pipeline lock and records the run's end status on exit
        pipeline.run(spark, ctx, scope=ns.month)  # the normal single-month reprocess
    run_seconds = round(sum(p["seconds"] for p in ctx.phases), 1)  # how long it took

    new = main_snapshots(spark, tables)  # snapshots published by the reprocess
    report = {"month": ns.month, "run_id": ctx.run_id, "reprocess_seconds": run_seconds,  # identifies the run
              "reference_snapshots": ref, "new_snapshots": new, "tables": {}}  # and what was compared
    ok = compare_all(spark, tables, ref, new, ns.month, report)  # column-by-column and file-identity comparison
    report["identical_to_full_rebuild"] = ok  # the verdict
    out = s.evidence_dir / "verify" / s.env  # evidence folder for this environment
    out.mkdir(parents=True, exist_ok=True)  # creates it if needed
    (out / f"{ns.month}.json").write_text(json.dumps(report, indent=2, default=str))  # writes the evidence JSON
    print(f"\nmonth {ns.month}: {'IDENTICAL to full rebuild' if ok else 'DIFFERENT'} "  # verdict line, first half
          f"(reprocess took {run_seconds}s) -> {out / (ns.month + '.json')}")  # second half: timing and report path
    return 0 if ok else 1  # non-zero exit code on any difference


if __name__ == "__main__":  # only when executed as a script, not when imported
    cli.exit_code(main)  # turns main()'s result into the process exit code
