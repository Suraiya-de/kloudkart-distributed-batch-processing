"""Roll published tables back to a known-good state.

    make rollback TO=<run_id>                       # every table that run published
    make rollback TO=<run_id> ARGS="--tables order_lines promo_performance"
    make rollback TAG=corrections-before ARGS="--tables order_lines"
    make rollback TO=<run_id> ARGS="--dry-run"      # show the plan, change nothing

Why "to a run" and not "to a snapshot": the curated tables and the marts are
built from each other, so rolling back one table on its own can leave the
promotion figures describing data that is no longer there. Every successful
run records, in audit.runs.published_snapshots, the exact snapshot it
published for every table. Rolling back to that run restores a set of tables
that were checked together by the same reconciliation and quality gate.

How: Iceberg's set_current_snapshot moves `main` to the chosen snapshot. It
rewrites no data and deletes nothing, so a rollback can itself be undone by
rolling forward to a later run. Snapshots older than maintenance's retention
(7 days and the last 10 by default) may already be expired; tagged snapshots
(the Finance before/after tags) are kept for 10 years.

Holds the pipeline lock and is recorded in audit.runs like any other job.
"""

import json
import sys

sys.path.insert(0, "/home/jovyan/work")

from pyspark.sql import functions as F  # noqa: E402

from kloudkart import cli  # noqa: E402
from kloudkart.tables import PUBLISHED_TABLES  # noqa: E402


def plan_from_run(spark, s, run_id: str) -> dict[str, int]:
    rows = (spark.table(s.table("runs"))
            .filter((F.col("ingest_run_id") == run_id) & (F.col("status") == "succeeded"))
            .select("published_snapshots").collect())
    if not rows or not rows[0]["published_snapshots"]:
        raise SystemExit(f"run {run_id} has no successful end record with published snapshots; "
                         f"pick one from `make status`")
    published = json.loads(rows[0]["published_snapshots"])
    by_name = {s.table(n): n for n in PUBLISHED_TABLES}
    return {by_name.get(t, t): int(sid) for t, sid in published.items()}


def plan_from_tag(spark, s, tag: str, tables: list[str]) -> dict[str, int]:
    plan = {}
    for n in tables:
        r = spark.sql(f"SELECT snapshot_id FROM {s.table(n)}.refs "
                      f"WHERE type = 'TAG' AND name = '{tag}'").collect()
        if not r:
            raise SystemExit(f"{s.table(n)} has no tag {tag!r}")
        plan[n] = r[0]["snapshot_id"]
    return plan


def main() -> int:
    ap = cli.parser(__doc__.splitlines()[0])
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--to-run", help="run id whose published snapshots to restore")
    src.add_argument("--tag", help="tag name to restore (needs --tables)")
    ap.add_argument("--tables", nargs="*", help="limit to these tables (short names)")
    ap.add_argument("--dry-run", action="store_true")
    ns = ap.parse_args()
    if ns.tag and not ns.tables:
        ap.error("--tag needs --tables: tags are per table")

    spark, s, ctx = cli.start("rollback", ns)
    with ctx:
        plan = (plan_from_run(spark, s, ns.to_run) if ns.to_run
                else plan_from_tag(spark, s, ns.tag, ns.tables))
        if ns.tables:
            plan = {n: sid for n, sid in plan.items() if n in ns.tables}
        ctx.facts["plan"] = plan
        print(f"{'table':22s} {'current main':>20s} -> {'target':>20s}")
        for n, sid in plan.items():
            t = s.table(n)
            cur = spark.sql(f"SELECT snapshot_id FROM {t}.refs WHERE name = 'main'").first()[0]
            exists = spark.sql(f"SELECT 1 FROM {t}.snapshots WHERE snapshot_id = {sid}").count()
            note = "" if exists else "   MISSING (expired by maintenance)"
            print(f"{n:22s} {cur:>20d} -> {sid:>20d}{'   (already)' if cur == sid else ''}{note}")
            if not exists:
                raise SystemExit(f"{t}: snapshot {sid} no longer exists; choose a newer run or a tag")
        if ns.dry_run:
            print("dry run: nothing changed")
            return 0
        for n, sid in plan.items():
            spark.sql(f"CALL lake.system.set_current_snapshot(table => '{s.table(n)}', "
                      f"snapshot_id => {sid})")
            ctx.published[s.table(n)] = sid
        print(f"rolled back {len(plan)} tables; `make status` shows the new state")
    return 0


if __name__ == "__main__":
    cli.exit_code(main)
