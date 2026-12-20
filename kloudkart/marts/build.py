# The marts phase of a run: builds hourly, daily and promotion marts on the staging branch for the given scope.
from pyspark.sql import (  # SparkSession type hint; F is Spark's built-in function library
    SparkSession,
)
from pyspark.sql import functions as F

from ..runtime import RunContext  # run context: schema names, staging tables, run id
from .bulk import bulk_buyers  # detects the bulk-buyer account
from .daily import daily_category_activity  # day x category roll-up
from .hourly import hourly_activity  # hourly mart
from .promo_performance import promo_performance  # promotion mart
from .replace_scope import _replace_scope  # scope-aware replace on staging


def build(spark: SparkSession, ctx: RunContext, scope: str | None) -> None:  # builds every mart for the scope
    """Builds the hourly, daily and promotion marts from staged tables for one scope and writes them to staging."""
    s = ctx.s  # schema/table naming helper
    events = spark.table(ctx.staging(s.table("events")))  # curated events as staged by this run
    lines = spark.table(ctx.staging(s.table("order_lines")))  # curated order lines as staged by this run
    bulk = bulk_buyers(lines).cache()  # bulk buyers, cached because it is used twice
    ctx.facts["bulk_buyers"] = [r["customer_id"] for r in bulk.collect()]  # record their ids as a run fact
    hourly = hourly_activity(events, lines, bulk, scope, ctx.run_id)  # build the hourly mart
    _replace_scope(ctx, hourly, s.table("hourly_activity"), "hour_start", scope)  # write it to staging

    promos = spark.table(ctx.staging(s.table("promotions")))  # promotion calendar as staged
    perf, days = promo_performance(spark, promos, spark.table(ctx.staging(s.table("hourly_activity"))), ctx.run_id)  # promo marts
    daily = daily_category_activity(spark.table(ctx.staging(s.table("hourly_activity"))), promos,  # daily mart from the hourly one
                                    scope, ctx.run_id)  # for the same scope and run
    _replace_scope(ctx, daily, s.table("daily_category_activity"), "activity_date", scope)  # write the daily mart to staging
    ctx.stage(perf, s.table("promo_performance")).overwrite(F.lit(True))  # promotion table is rebuilt whole every run
    ctx.stage(days, s.table("promo_baseline_days")).overwrite(F.lit(True))  # so is the baseline-days table
    bulk.unpersist()  # release the cached bulk-buyer frame
