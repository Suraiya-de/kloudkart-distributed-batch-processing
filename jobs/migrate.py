"""Apply pending schema/layout migrations to the existing tables.

    make migrate

Each migration (kloudkart/migrations.py) runs once and is recorded in
audit.schema_migrations. They change table metadata (partition spec, columns)
and touch only the data they must (the last 90 days of events; the files that
hold corrected order lines), never the whole history. Holds the pipeline lock.

Builds apply pending migrations themselves as their first phase, so the tables
always match the code; this job exists to apply (and measure) a requirement
change on its own, without a rebuild.
"""

import json
import sys

sys.path.insert(0, "/home/jovyan/work")

from kloudkart import cli, migrations  # noqa: E402


def main() -> int:
    ns = cli.parser(__doc__.splitlines()[0]).parse_args()
    spark, s, ctx = cli.start("migrate", ns)
    with ctx:
        todo = migrations.pending(spark, s)
        print(f"{len(todo)} pending: {[m.id for m in todo]}")
        with ctx.phase("migrations"):
            ctx.facts["migrations"] = migrations.apply_pending(spark, s, ctx.run_id)
    print(json.dumps(ctx.facts["migrations"], indent=2, default=str))
    return 0


if __name__ == "__main__":
    cli.exit_code(main)
