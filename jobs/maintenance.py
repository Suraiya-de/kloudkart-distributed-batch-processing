# Entry script: table maintenance (compaction, manifest rewrite, snapshot expiry, orphan clean-up) (kk maintain).
# Holds the pipeline lock, so it never runs during a build. Results: evidence/maintenance/<env>/<run_id>.json
import datetime as dt  # the current time, for the retention cut-offs
import json  # writes the evidence report
import sys  # gives access to the module search path
from pathlib import Path  # locates the project folder from this file

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # the project folder, so the packages import from anywhere

from jobs.maintenance_parts.report import (  # arguments and the summary line
    parse_args,
    print_change,
)
from jobs.maintenance_parts.table_steps import maintain_table  # all steps for one table
from kloudkart import cli  # run context and exit-code helpers

DESCRIPTION = "Table maintenance: compaction, manifest rewrite, snapshot expiry, orphan clean-up."  # first line of the old docstring, used for --help


def main() -> int:  # maintains every requested table and writes the evidence report
    """Maintains each requested table under the pipeline lock, prints a summary line and writes a JSON report."""
    ns = parse_args(DESCRIPTION)  # reads the command line
    # Maintenance frees space, so it may start with little of it.
    spark, s, ctx = cli.start("maintenance", ns, min_free_to_start_gb=2)  # session, settings and run context
    now = dt.datetime.now(dt.UTC).replace(tzinfo=None)  # one reference time (naive UTC) for all tables
    report = {}  # table name -> step results
    with ctx:  # holds the pipeline lock and records the run's end status on exit
        for name in ns.tables:  # each requested table in turn
            t = s.table(name)  # full table name
            if not spark.catalog.tableExists(t):  # table missing
                continue    # not created yet: pending migration
            steps = maintain_table(spark, s, ctx, ns, name, t, now)  # runs and measures every step
            report[name] = steps  # keeps the results for the evidence file
            print_change(name, steps)  # one summary line for the operator
        ctx.facts["maintenance"] = report  # stores the report in the run record
    out = s.evidence_dir / "maintenance" / s.env  # evidence folder for this environment
    out.mkdir(parents=True, exist_ok=True)  # creates it if needed
    (out / f"{ctx.run_id}.json").write_text(json.dumps(report, indent=2, default=str))  # writes the evidence JSON
    return 0  # success


if __name__ == "__main__":  # only when executed as a script, not when imported
    cli.exit_code(main)  # turns main()'s result into the process exit code
