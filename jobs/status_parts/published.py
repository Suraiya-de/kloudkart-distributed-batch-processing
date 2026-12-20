# Prints, for every published table, whether main (what readers see) is in sync with the staging branch.
from pyspark.sql import functions as F  # column helpers for the snapshot queries

from kloudkart import config as C  # settings module, for the staging branch name
from kloudkart.tables import (
    PUBLISHED_TABLES,  # the short names of every published table
)


def print_published(spark, s) -> None:  # shows main vs staging per table
    """Prints, for each published table, main's latest snapshot and whether main is in sync with the staging branch."""
    print("== Published (main) vs staging, per table")  # section heading
    rows = []  # one tuple per table
    for name in PUBLISHED_TABLES:  # every table the pipeline publishes
        t = s.table(name)  # full table name
        if not spark.catalog.tableExists(t):  # table missing
            continue        # not created yet: pending migration (`kk migrate`)
        refs = {r["name"]: r["snapshot_id"] for r in spark.table(f"{t}.refs").collect()}  # branch/tag name -> snapshot
        main, staging = refs.get("main"), refs.get(C.STAGING_BRANCH)  # the two snapshots to compare
        snap = (spark.table(f"{t}.snapshots").filter(F.col("snapshot_id") == main)  # the snapshot main points at
                .select("committed_at", "operation",  # when and how it was committed
                        F.col("summary")["kk.run_id"].alias("run")).first())  # and which run wrote it
        state = ("in sync" if main == staging else  # both point at the same snapshot
                 "STAGING AHEAD: unpublished writes (failed or running job)"  # staging has writes main lacks
                 if staging else "no staging branch")  # or there is no staging branch at all
        rows.append((name, main, snap["committed_at"] if snap else None,  # table, main snapshot, commit time
                     snap["operation"] if snap else None, state))  # operation and sync state
    spark.createDataFrame(rows, "table string, main_snapshot bigint, committed_at timestamp, "  # schema, first half
                                "operation string, staging string").show(truncate=False)  # schema, second half; prints the table
