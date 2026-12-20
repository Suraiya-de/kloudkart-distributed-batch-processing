# Builds the rollback plan (table -> snapshot id) from a run id or from a per-table tag.
import json  # decodes the published_snapshots JSON stored in audit.runs

from pyspark.sql import functions as F  # column helpers for filtering the runs table

from kloudkart.tables import (
    PUBLISHED_TABLES,  # the short names of every published table
)


def plan_from_run(spark, s, run_id: str) -> dict[str, int]:  # snapshots that a successful run published, per table
    """Returns a table to snapshot id plan from what a successful run published; exits if the run has none."""
    rows = (spark.table(s.table("runs"))  # reads the audit runs table
            .filter((F.col("ingest_run_id") == run_id) & (F.col("status") == "succeeded"))  # only that run's success record
            .select("published_snapshots").collect())  # pulls the JSON map of published snapshots to the driver
    if not rows or not rows[0]["published_snapshots"]:  # no success record, or it published nothing
        raise SystemExit(f"run {run_id} has no successful end record with published snapshots; "  # stops with an explanation
                         f"pick one from `kk status`")  # tells the operator where to find valid run ids
    published = json.loads(rows[0]["published_snapshots"])  # full table name -> snapshot id
    by_name = {s.table(n): n for n in PUBLISHED_TABLES}  # maps full table names back to short names
    return {by_name.get(t, t): int(sid) for t, sid in published.items()}  # short name -> snapshot id


def plan_from_tag(spark, s, tag: str, tables: list[str]) -> dict[str, int]:  # snapshots that a named tag points at, per table
    """Returns a table to snapshot id plan from a named tag on each table; exits if a table lacks the tag."""
    plan = {}  # short table name -> snapshot id
    for n in tables:  # every table the operator asked for
        r = spark.sql(f"SELECT snapshot_id FROM {s.table(n)}.refs "  # looks the tag up in the table's refs metadata
                      f"WHERE type = 'TAG' AND name = '{tag}'").collect()  # only TAG refs with that name
        if not r:  # this table does not carry the tag
            raise SystemExit(f"{s.table(n)} has no tag {tag!r}")  # stops with an explanation
        plan[n] = r[0]["snapshot_id"]  # remembers the tagged snapshot
    return plan  # the finished plan
