# Entry script: roll published tables back to a known-good run or tag (kk rollback <run_id>).
# Only moves main to an earlier snapshot, so it can itself be undone; holds the pipeline lock and is recorded in audit.runs.
import sys  # gives access to the module search path
from pathlib import Path  # locates the project folder from this file

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # the project folder, so the packages import from anywhere

from jobs.rollback_parts.apply import (
    apply_plan,  # moves each table to its planned snapshot
)
from jobs.rollback_parts.args import (
    parse_args,  # command-line definition and validation
)
from jobs.rollback_parts.plans import (  # builds the plan from a run or a tag
    plan_from_run,
    plan_from_tag,
)
from jobs.rollback_parts.show import (
    print_plan,  # prints the plan and checks the snapshots still exist
)
from kloudkart import cli  # run context and exit-code helpers

DESCRIPTION = "Roll published tables back to a known-good state."  # first line of the old docstring, used for --help


def main() -> int:  # builds, shows and (unless dry run) applies the rollback plan
    """Builds and shows a rollback plan, then applies it unless --dry-run was given, and returns 0."""
    ns = parse_args(DESCRIPTION)  # reads and validates the command line
    spark, s, ctx = cli.start("rollback", ns)  # starts the Spark session, the settings and the run context
    with ctx:  # holds the pipeline lock and records the run's end status on exit
        plan = (plan_from_run(spark, s, ns.to_run) if ns.to_run  # plan from the snapshots one run published
                else plan_from_tag(spark, s, ns.tag, ns.tables))  # or from a tag on each named table
        if ns.tables:  # an explicit table filter was given
            plan = {n: sid for n, sid in plan.items() if n in ns.tables}  # keep only those tables
        ctx.facts["plan"] = plan  # keeps the plan in the run record
        print_plan(spark, s, plan)  # shows current vs target and refuses expired snapshots
        if ns.dry_run:  # the operator only wanted to see the plan
            print("dry run: nothing changed")  # confirms nothing was touched
            return 0  # success without changes
        apply_plan(spark, s, ctx, plan)  # performs the rollback
    return 0  # success


if __name__ == "__main__":  # only when executed as a script, not when imported
    cli.exit_code(main)  # turns main()'s result into the process exit code
