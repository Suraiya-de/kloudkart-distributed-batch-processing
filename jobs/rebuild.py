# Entry script: full rebuild of the curated history and marts from the raw exports (kk rebuild).
# Safe to re-run: replaces rows in one published step; nothing is visible to readers until every check has passed.
import sys  # gives access to the module search path
from pathlib import Path  # locates the project folder from this file

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # the project folder, so the packages import from anywhere

from kloudkart import (  # command-line helpers and the pipeline that does the work
    cli,
    pipeline,
)

DESCRIPTION = "Full rebuild of the curated history and marts from the raw exports."  # first line of the old docstring, used for --help


def main() -> int:  # runs the whole-history rebuild and returns the process exit code
    """Rebuilds the whole curated history and marts from the raw exports under the pipeline lock and returns 0."""
    ns = cli.parser(DESCRIPTION).parse_args()  # builds the standard argument parser and reads the command line
    spark, _, ctx = cli.start("rebuild", ns)  # starts the Spark session and the run context (lock, run record)
    with ctx:  # holds the pipeline lock and records the run's end status on exit
        pipeline.run(spark, ctx, scope=None)  # scope=None means the whole history, not a single month
    return 0  # success


if __name__ == "__main__":  # only when executed as a script, not when imported
    cli.exit_code(main)  # turns main()'s result into the process exit code
