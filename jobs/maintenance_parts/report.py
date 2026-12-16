# Command-line definition and the one-line before/after summary printed for each maintained table.
from kloudkart import cli  # standard parser shared by all jobs
from kloudkart.tables import PUBLISHED_TABLES  # default list of tables to maintain


def parse_args(description: str):  # builds the parser and reads the command line
    """Builds the parser with the maintenance options (retention, orphan age, tables) and returns the parsed options."""
    ap = cli.parser(description)  # standard parser with the common options
    ap.add_argument("--retain-days", type=int, default=7)  # snapshots newer than this are kept
    ap.add_argument("--retain-last", type=int, default=10,  # snapshots kept regardless of age
                    help="snapshots kept regardless of age (tagged snapshots are always kept)")  # help text
    ap.add_argument("--orphan-age-hours", type=float, default=72)  # minimum age of an orphan file to delete
    ap.add_argument("--tables", nargs="*", default=list(PUBLISHED_TABLES))  # which tables to maintain
    ap.add_argument("--skip-compaction", action="store_true")  # skip the rewrite steps
    return ap.parse_args()  # the parsed options


def print_change(name: str, steps: dict) -> None:  # prints files, size, snapshots and disk use before -> after
    """Prints one line showing a table's files, average size, snapshots and disk use before and after maintenance."""
    b, a = steps["before"], steps["after"]  # measurements before and after
    print(f"  {name:22s} files {b['data_files']:>6} -> {a['data_files']:>6}  "  # data file counts
          f"avg {b['avg_file_bytes'] / 1e6:7.1f} -> {a['avg_file_bytes'] / 1e6:7.1f} MB  "  # average file size in MB
          f"snapshots {b['snapshots']:>4} -> {a['snapshots']:>4}  "  # snapshot counts
          f"on disk {b['files_on_disk']:>6} -> {a['files_on_disk']:>6} files, "  # files on disk
          f"{b['bytes_on_disk'] / 1e9:6.2f} -> {a['bytes_on_disk'] / 1e9:6.2f} GB")  # bytes on disk in GB
