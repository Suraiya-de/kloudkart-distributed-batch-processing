# Compares raw and curated row counts per source and month; any unexplained row stops the run.
# raw_rows = curated_rows + duplicates_removed + quarantined_<reason>..., measured independently.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from pyspark.sql import SparkSession  # Spark session type

from ..runtime import DataQualityFailure, RunContext  # failure type and run bookkeeping
from .curated_counts import curated_by_month  # curated aggregates


def reconcile_curated(spark: SparkSession, ctx: RunContext, scope: str | None) -> None:  # writes the reconciliation table
    """Checks raw rows equal curated plus duplicates plus quarantined, writes the table, raises if any row is lost."""
    s = ctx.s  # settings, for table names
    curated = curated_by_month(spark, ctx, scope)  # curated rows and duplicates per source
    out, problems = [], []  # rows to write and months that do not add up
    for source, df in curated.items():  # each source in turn
        cur = {r["m"]: r.asDict() for r in df.collect()}  # curated figures keyed by month
        raw = ctx.facts["reconciliation_raw"][source]  # raw figures recorded earlier
        for m in sorted(set(raw) | set(cur)):  # every month seen on either side
            stages = dict(raw.get(m, {"raw_rows": 0}))  # raw stages for the month
            c = cur.get(m, {"curated_rows": 0, "duplicates_removed": 0})  # curated stages for the month
            stages["curated_rows"] = int(c["curated_rows"])  # rows that made it through
            stages["duplicates_removed"] = int(c["duplicates_removed"] or 0)  # duplicates removed
            removed = sum(v for k, v in stages.items() if k.startswith("quarantined_"))  # quarantined rows
            stages["unexplained"] = (stages["raw_rows"] - stages["curated_rows"]  # raw minus curated
                                     - stages["duplicates_removed"] - removed)  # minus duplicates and quarantine
            if stages["unexplained"] != 0:  # the books do not balance
                problems.append(f"{source} {m}: {stages}")  # note the month
            out += [(ctx.run_id, source, m, k, int(v)) for k, v in stages.items()]  # one row per stage
    schema = ("ingest_run_id string, source string, period_month string, "  # reconciliation columns, part 1
              "stage string, rows bigint")  # reconciliation columns, part 2
    spark.createDataFrame(out, schema).writeTo(s.table("reconciliation")).append()  # append to the audit table
    totals: dict[str, dict[str, int]] = {}  # per-source totals across months
    for _, source, _, stage, n in out:  # every written row
        totals.setdefault(source, {}).setdefault(stage, 0)  # make sure the counter exists
        totals[source][stage] += n  # add this month's count
    ctx.facts["reconciliation_totals"] = totals  # keep for the quality checks
    if problems:  # anything unexplained stops the run
        raise DataQualityFailure("rows unaccounted for:\n  " + "\n  ".join(problems[:20]))  # list the first twenty
