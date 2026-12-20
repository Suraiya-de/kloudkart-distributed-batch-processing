# Entry script: apply pending schema/layout migrations to the existing tables (kk migrate).
# Each migration runs once, is recorded in audit.schema_migrations, and the job holds the pipeline lock.
import json  # prints the migration results as JSON
import sys  # gives access to the module search path
from pathlib import Path  # locates the project folder from this file

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # the project folder, so the packages import from anywhere

from kloudkart import (  # command-line helpers and the migration definitions
    cli,
    migrations,
)

DESCRIPTION = "Apply pending schema/layout migrations to the existing tables."  # first line of the old docstring, used for --help


def main() -> int:  # applies pending migrations and returns the process exit code
    """Applies any pending schema or layout migrations under the pipeline lock, prints the results and returns 0."""
    ns = cli.parser(DESCRIPTION).parse_args()  # builds the standard argument parser and reads the command line
    spark, s, ctx = cli.start("migrate", ns)  # starts the Spark session, the settings and the run context
    with ctx:  # holds the pipeline lock and records the run's end status on exit
        todo = migrations.pending(spark, s)  # finds the migrations not yet recorded as applied
        print(f"{len(todo)} pending: {[m.id for m in todo]}")  # tells the operator what is about to run
        with ctx.phase("migrations"):  # times this step as a named phase of the run
            ctx.facts["migrations"] = migrations.apply_pending(spark, s, ctx.run_id)  # applies them and keeps the result as a run fact
    print(json.dumps(ctx.facts["migrations"], indent=2, default=str))  # shows what was applied
    return 0  # success


if __name__ == "__main__":  # only when executed as a script, not when imported
    cli.exit_code(main)  # turns main()'s result into the process exit code
