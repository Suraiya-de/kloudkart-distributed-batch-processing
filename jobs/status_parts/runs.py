# Prints the list of recent runs and flags runs with no end record (killed or still running).
from pyspark.sql import functions as F  # column helpers for the run log queries


def print_runs(runs, limit: int) -> None:  # shows the last `limit` runs with their outcome
    """Prints the newest runs with their outcome, flagging runs that have no end record (killed or still running)."""
    ends = runs.filter("status != 'running'").select(  # the end records: one per finished run
        "ingest_run_id", F.col("status").alias("end_status"), "finished_at", "seconds",  # identifying and outcome columns
        F.col("message").alias("end_message"))  # the end message, renamed to avoid clashing with the start row
    summary = (runs.filter("status = 'running'").select("ingest_run_id", "job", "started_at", "args")  # the start records
               .join(ends, "ingest_run_id", "left")  # attaches each run's end record when there is one
               .withColumn("outcome", F.coalesce("end_status", F.lit(  # uses the end status, else a warning text
                   "NO END RECORD: killed or still running")))  # shown when the run never wrote an end record
               .orderBy(F.desc("started_at")))  # newest runs first
    print("\n== Last runs (a run with no end record was killed, or is running now)")  # section heading
    (summary.select("started_at", "job", "ingest_run_id", "outcome", "seconds",  # columns shown in the table
                    F.substring("end_message", 1, 120).alias("message"))  # the end message cut to 120 characters
     .show(limit, truncate=False))  # prints the newest runs without cutting cell text
