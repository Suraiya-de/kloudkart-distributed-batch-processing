# Prints audit tags, and the data-quality and reconciliation results of the last successful run.
from pyspark.sql import functions as F  # column helpers for the audit queries


def print_audit(spark, s, runs, by_month: bool) -> None:  # tags first, then the last good run's results
    """Prints audit tags on order_lines, then the last successful run's quality checks and reconciliation totals."""
    tags = spark.table(f"{s.table('order_lines')}.refs").filter("type = 'TAG'")  # tags on order_lines
    print("== Audit tags on order_lines (time travel: VERSION AS OF '<tag>')")  # section heading
    tags.select("name", "snapshot_id", "max_reference_age_in_ms").show(truncate=False)  # prints the tags

    last_ok = runs.filter("status = 'succeeded'").orderBy(F.desc("finished_at")).first()  # newest successful run
    if last_ok:  # at least one run has succeeded
        rid = last_ok["ingest_run_id"]  # its id
        print(f"== Data-quality results of last successful run {rid}")  # section heading
        (spark.table(s.table("dq_results")).filter(F.col("ingest_run_id") == rid)  # that run's quality results
         .select("check_name", "severity", "passed", "observed", "threshold")  # the columns an operator needs
         .show(50, truncate=False))  # prints up to 50 checks
        rec = spark.table(s.table("reconciliation")).filter(F.col("ingest_run_id") == rid)  # its row reconciliation
        print(f"== Reconciliation totals of {rid} (unexplained must be 0)")  # section heading
        rec.groupBy("source").pivot("stage").agg(F.sum("rows")).show(truncate=False)  # totals per source and stage
        if by_month:  # --reconciliation was passed
            (rec.groupBy("source", "period_month").pivot("stage").agg(F.sum("rows"))  # totals per source, month and stage
             .orderBy("source", "period_month").show(200, truncate=False))  # ordered and printed
