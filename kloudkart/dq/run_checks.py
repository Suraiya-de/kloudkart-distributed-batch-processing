# Runs every data-quality check, stores the results and stops the run if an error-severity check failed.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from pyspark.sql import SparkSession  # Spark session type

from ..runtime import DataQualityFailure, RunContext  # failure type and run bookkeeping
from .checks_calendar import (  # corrections and calendar checks
    calendar_check,
    correction_checks,
)
from .checks_events import event_checks  # event checks
from .checks_links import link_checks  # order-to-event checks
from .checks_orders import order_checks  # order-line checks
from .checks_quarantine import quarantine_checks  # quarantine-rate checks
from .recorder import make_check  # result recorder
from .results_schema import _DQ_SCHEMA  # schema of the results table
from .scope import _in_month  # month predicate


def run_checks(spark: SparkSession, ctx: RunContext, scope: str | None) -> None:  # the data-quality gate
    """Runs all quality checks, saves them to dq_results and raises DataQualityFailure if an error check failed."""
    s = ctx.s  # settings, for table names
    ev = spark.table(ctx.staging(s.table("events"))).filter(_in_month("event_ts", scope))  # staged events in scope
    ol = spark.table(ctx.staging(s.table("order_lines"))).filter(_in_month("order_ts", scope))  # staged lines in scope
    products = spark.table(ctx.staging(s.table("products")))  # staged catalogue
    results: list[tuple] = []  # every check outcome
    check = make_check(ctx, results)  # recorder that fills results
    event_checks(ev, products, check)  # event checks
    quarantine_checks(ctx, check)  # quarantine rates
    order_checks(ol, products, check)  # order-line checks
    link_checks(ev, ol, check)  # order-to-event checks
    correction_checks(spark, ctx, ol, check)  # corrections checks
    calendar_check(ev, scope, check)  # calendar completeness
    spark.createDataFrame(results, _DQ_SCHEMA).writeTo(s.table("dq_results")).append()  # store the outcomes
    failed = [r[1] for r in results if r[2] == "error" and not r[3]]  # names of failed error-severity checks
    ctx.facts["dq_failed"] = failed  # remember them for the run record
    if failed:  # any failure stops the run before publishing
        raise DataQualityFailure(  # explain where to look
            f"data-quality gate failed: {failed}. Nothing was published; main is unchanged. "  # what happened
            f"Details: SELECT * FROM {s.table('dq_results')} WHERE ingest_run_id = '{ctx.run_id}'")  # query to run
