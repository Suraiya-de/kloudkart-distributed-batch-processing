# apply_corrections: classifies Finance's correction list, stages the outcomes and merges applied rows (ADR-003).
from __future__ import annotations  # annotations are not evaluated at import time

from pyspark.sql import SparkSession  # the Spark session type
from pyspark.sql import functions as F  # Spark column functions

from .. import contracts, dq, schemas  # file contracts, classification, schemas
from ..runtime import RunContext  # the run context
from .corrections_merge import merge_corrections  # the MERGE into order_lines
from .corrections_tags import tag_corrections  # before/after tags
from .scope import _scope_filter  # the row filter for the scope


# Merge Finance's correction list into order_lines (staging). Every row of the list gets an outcome, and only
# `applied` rows change anything. The table is tagged before and after the merge so an auditor can time-travel
# between the two figures (ADR-003).
def apply_corrections(spark: SparkSession, ctx: RunContext, scope: str | None) -> None:  # runs the correction step
    """Classifies Finance's corrections, stages every outcome and merges applied ones into order_lines with tags."""
    s = ctx.s  # the settings object
    contracts.check_csv_header(s.corrections_file, schemas.CORRECTIONS_CSV.fieldNames())  # header must match the contract
    lines_t = ctx.staging(s.table("order_lines"))  # staging branch of order_lines
    raw = (spark.read.schema(schemas.CORRECTIONS_CSV).option("header", True)  # read the corrections CSV ...
           .option("mode", "FAILFAST").csv(str(s.corrections_file))  # ... failing on any malformed row
           .coalesce(1)   # one small file, one partition: ids follow file order
           .withColumn("file_row", (F.monotonically_increasing_id() + 2).cast("int")))  # the file's line number
    lines = spark.table(lines_t).select(  # the staged order lines the corrections refer to
        "order_id", "line_no", "order_ts", "gross_ghs",  # key, time and gross amount
        F.col("discount_ghs_exported").alias("discount_before"))  # the discount before any correction
    classified = dq.classify_corrections(raw, lines).cache()  # give every correction row an outcome
    ctx.stage(classified.select(  # stage the full outcome list
        "order_id", "line_no", "correct_discount_ghs", "reason", "raised_on", "file_row",  # the correction itself
        "outcome", "discount_before", F.lit(ctx.run_id).alias("ingest_run_id"),  # its outcome, old discount, run id
    ), s.table("finance_corrections")).overwrite(F.lit(True))  # replace the table's contents
    outcomes = {r["outcome"]: r["count"] for r in classified.groupBy("outcome").count().collect()}  # count per outcome
    ctx.facts["correction_outcomes"] = outcomes  # record them
    to_apply = classified.filter("outcome = 'applied'").filter(_scope_filter("order_ts", scope))  # applied, in scope
    n = to_apply.count()  # how many lines will change
    ctx.facts["corrections_applied_in_scope"] = n  # record it
    if n == 0:  # nothing to merge
        classified.unpersist()  # release the cached frame
        return  # skip the merge and the tags
    before = ctx.staged_snapshot(s.table("order_lines"))  # snapshot id before the merge
    merge_corrections(spark, ctx, lines_t, to_apply)  # apply the corrections
    after = ctx.staged_snapshot(s.table("order_lines"))  # snapshot id after the merge
    tag_corrections(ctx, to_apply, before, after)  # tag both figures and record the snapshot ids
    classified.unpersist()  # release the cached frame
