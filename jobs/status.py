"""Answer the on-call questions: did the last run finish, and what is published?

    make status                 # runs, killed runs, main vs staging per table
    make reconcile              # + row reconciliation of the last good run

Read-only and lock-free: safe to run while another job is running.
"""

import argparse
import sys

sys.path.insert(0, "/home/jovyan/work")

from pyspark.sql import functions as F  # noqa: E402

from kloudkart import config as C  # noqa: E402
from kloudkart.spark import build_session  # noqa: E402
from kloudkart.tables import PUBLISHED_TABLES  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--reconciliation", action="store_true")
    ap.add_argument("--runs", type=int, default=10)
    ns = ap.parse_args()
    s = C.load_settings()
    spark = build_session("kk-status", "default")
    if not spark.catalog.tableExists(s.table("runs")):
        print("No pipeline tables yet: run `make rebuild`.")
        return 0

    runs = spark.table(s.table("runs"))
    ends = runs.filter("status != 'running'").select(
        "ingest_run_id", F.col("status").alias("end_status"), "finished_at", "seconds",
        F.col("message").alias("end_message"))
    summary = (runs.filter("status = 'running'").select("ingest_run_id", "job", "started_at", "args")
               .join(ends, "ingest_run_id", "left")
               .withColumn("outcome", F.coalesce("end_status", F.lit(
                   "NO END RECORD: killed or still running")))
               .orderBy(F.desc("started_at")))
    print("\n== Last runs (a run with no end record was killed, or is running now)")
    summary.select("started_at", "job", "ingest_run_id", "outcome", "seconds",
                   F.substring("end_message", 1, 120).alias("message")) \
           .show(ns.runs, truncate=False)

    print("== Published (main) vs staging, per table")
    rows = []
    for name in PUBLISHED_TABLES:
        t = s.table(name)
        if not spark.catalog.tableExists(t):
            continue        # not created yet: pending migration (`make migrate`)
        refs = {r["name"]: r["snapshot_id"] for r in spark.table(f"{t}.refs").collect()}
        main, staging = refs.get("main"), refs.get(C.STAGING_BRANCH)
        snap = spark.table(f"{t}.snapshots").filter(F.col("snapshot_id") == main) \
                    .select("committed_at", "operation",
                            F.col("summary")["kk.run_id"].alias("run")).first()
        state = ("in sync" if main == staging else
                 "STAGING AHEAD: unpublished writes (failed or running job)"
                 if staging else "no staging branch")
        rows.append((name, main, snap["committed_at"] if snap else None,
                     snap["operation"] if snap else None, state))
    spark.createDataFrame(rows, "table string, main_snapshot bigint, committed_at timestamp, "
                                "operation string, staging string").show(truncate=False)

    tags = spark.table(f"{s.table('order_lines')}.refs").filter("type = 'TAG'")
    print("== Audit tags on order_lines (time travel: VERSION AS OF '<tag>')")
    tags.select("name", "snapshot_id", "max_reference_age_in_ms").show(truncate=False)

    last_ok = runs.filter("status = 'succeeded'").orderBy(F.desc("finished_at")).first()
    if last_ok:
        rid = last_ok["ingest_run_id"]
        print(f"== Data-quality results of last successful run {rid}")
        spark.table(s.table("dq_results")).filter(F.col("ingest_run_id") == rid) \
             .select("check_name", "severity", "passed", "observed", "threshold") \
             .show(50, truncate=False)
        rec = spark.table(s.table("reconciliation")).filter(F.col("ingest_run_id") == rid)
        print(f"== Reconciliation totals of {rid} (unexplained must be 0)")
        rec.groupBy("source").pivot("stage").agg(F.sum("rows")).show(truncate=False)
        if ns.reconciliation:
            rec.groupBy("source", "period_month").pivot("stage").agg(F.sum("rows")) \
               .orderBy("source", "period_month").show(200, truncate=False)
    return 0


if __name__ == "__main__":
    sys.exit(main())
