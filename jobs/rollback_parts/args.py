# Command-line definition for jobs/rollback.py: which run or tag to restore, optional table filter, dry run.
from kloudkart import cli  # standard parser shared by all jobs


def parse_args(description: str):  # builds the parser, reads the command line and validates the combination
    """Reads the rollback command line (--to-run or --tag, tables, dry run) and exits with an error if invalid."""
    ap = cli.parser(description)  # standard parser with the common options
    src = ap.add_mutually_exclusive_group(required=True)  # exactly one of --to-run or --tag is needed
    src.add_argument("--to-run", help="run id whose published snapshots to restore")  # restore everything one run published
    src.add_argument("--tag", help="tag name to restore (needs --tables)")  # restore a named tag
    ap.add_argument("--tables", nargs="*", help="limit to these tables (short names)")  # optional table filter
    ap.add_argument("--dry-run", action="store_true")  # show the plan and change nothing
    ns = ap.parse_args()  # reads the command line
    if ns.tag and not ns.tables:  # a tag exists per table, so tables must be named
        ap.error("--tag needs --tables: tags are per table")  # prints usage and exits with an error
    return ns  # the validated arguments
