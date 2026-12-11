"""Reprocess one month of the curated history without touching the others.

    make month M=2025-11

Reads only the raw arrival folders that can contain the month's events (the
month plus the lateness window), replaces only that month's rows in events,
order_lines and the hourly mart, re-applies Finance's corrections for that
month, recomputes the promotion table, and publishes atomically. Produces the
same rows as a full rebuild (checked by jobs/verify_month.py).
"""

import sys

sys.path.insert(0, "/home/jovyan/work")

from kloudkart import cli, pipeline  # noqa: E402


def main() -> int:
    ap = cli.parser(__doc__.splitlines()[0])
    ap.add_argument("--month", required=True, type=cli.month_arg, help="YYYY-MM")
    ns = ap.parse_args()
    spark, _, ctx = cli.start("reprocess_month", ns)
    with ctx:
        pipeline.run(spark, ctx, scope=ns.month)
    return 0


if __name__ == "__main__":
    cli.exit_code(main)
