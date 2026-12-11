"""Full rebuild of the curated history and marts from the raw exports.

    make rebuild                       # full history, tuned profile
    make rebuild PROFILE=default       # same job with Spark's defaults (tuning baseline)

Safe to re-run at any time: it replaces the tables' rows in one published
step and keeps their history, so the previous state stays reachable by time
travel. Nothing becomes visible to readers until every check has passed.
"""

import sys

sys.path.insert(0, "/home/jovyan/work")

from kloudkart import cli, pipeline  # noqa: E402


def main() -> int:
    ns = cli.parser(__doc__.splitlines()[0]).parse_args()
    spark, _, ctx = cli.start("rebuild", ns)
    with ctx:
        pipeline.run(spark, ctx, scope=None)
    return 0


if __name__ == "__main__":
    cli.exit_code(main)
