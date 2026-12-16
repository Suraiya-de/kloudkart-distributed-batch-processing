# Finds which migrations are pending and applies them in order, recording each one in the log table.
from __future__ import annotations  # lets annotations be written as plain text on older syntax

import datetime as dt  # timestamp for the log rows

from pyspark.sql import SparkSession  # Spark session type

from ..config import Settings  # settings type
from .helpers import _ensure_log  # creates the log table if needed
from .record import Migration  # migration record type
from .registry import MIGRATIONS  # the ordered list


def applied(spark: SparkSession, s: Settings) -> set[str]:  # ids of migrations already applied
    """Returns the set of migration ids already recorded in the migration log table."""
    t = _ensure_log(spark, s)  # make sure the log table exists
    return {r[0] for r in spark.table(t).select("id").collect()}  # ids recorded in the log


def pending(spark: SparkSession, s: Settings) -> list[Migration]:  # migrations still to run
    """Returns the registered migrations not yet applied, in their registry order."""
    done = applied(spark, s)  # ids already applied
    return [m for m in MIGRATIONS if m.id not in done]  # keep registry order


def apply_pending(spark: SparkSession, s: Settings, run_id: str) -> list[dict]:  # applies and logs every pending migration
    """Runs each pending migration in order, logs it in the migration table and returns a summary per migration."""
    import json  # only needed here, to store details as text
    t = _ensure_log(spark, s)  # make sure the log table exists
    results = []  # one summary per applied migration
    for m in pending(spark, s):  # in order
        print(f"  applying {m.id}: {m.description}", flush=True)  # progress line
        details = m.apply(spark, s, run_id)  # do the work
        spark.createDataFrame(  # log row for this migration
            [(m.id, m.description, dt.datetime.now(dt.timezone.utc).replace(tzinfo=None),  # id, text, naive UTC time
              run_id, json.dumps(details, default=str))],  # run and details as JSON text
            "id string, description string, applied_at timestamp, run_id string, details string"  # log table columns
        ).writeTo(t).append()  # append to the log
        results.append({"id": m.id, **details})  # summary for the caller
        print(f"  {m.id} done: {details}", flush=True)  # completion line
    return results  # all summaries
