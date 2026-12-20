# run: the whole curated build in phases (migrate, validate sources, stage, events, orders, corrections, gate, marts, publish).
from __future__ import annotations  # annotations are not evaluated at import time

from pyspark.sql import SparkSession  # the Spark session type
from pyspark.sql import functions as F  # Spark column functions

from .. import (  # sources, checks, marts, schema migrations
    contracts,
    dq,
    marts,
    migrations,
)
from ..runtime import RunContext  # the run context
from ..tables import (
    PUBLISHED_TABLES,  # the tables that get a staging branch and are published
)
from .corrections import apply_corrections  # step 5: Finance corrections
from .events import build_events  # step 3: events
from .orders import build_order_lines  # step 4: order lines
from .reference import load_reference  # step 2: reference tables


# One code path for both scopes (scope None = every month, scope "YYYY-MM" = one month); all writes go to staging.
def run(spark: SparkSession, ctx: RunContext, scope: str | None) -> None:  # runs the build for the scope
    """Runs the whole curated build in phases from migrations to publish, for every month or one month."""
    s = ctx.s  # the settings object
    with ctx.phase("schema_migrations"):  # phase 0: bring the tables up to date
        # Tables and code move together: a build always runs against the
        # schema this code writes (no-op once every migration is applied).
        ctx.facts["migrations_applied"] = migrations.apply_pending(spark, s, ctx.run_id)  # apply any pending migrations
    with ctx.phase("discover_and_validate_sources"):  # phase 1: find and check the raw files
        ev_files = contracts.discover(s.clickstream_dir, "clickstream")  # clickstream files that match a contract
        or_files = contracts.discover(s.orders_dir, "orders")  # order export files that match a contract
        dq.record_source_files(spark, ctx, ev_files + or_files)  # list them in audit.source_files
        ctx.facts["raw_files"] = {"clickstream": len(ev_files), "orders": len(or_files)}  # record the file counts
    tables = [s.table(t) for t in PUBLISHED_TABLES]  # full names of every published table
    with ctx.phase("open_staging_branches"):  # reset every staging branch to main
        ctx.open_staging(tables)  # discards anything a failed run left behind
    with ctx.phase("reference"):  # phase 2: product catalogue and promotion calendar
        products, _ = load_reference(spark, ctx)  # stage the reference tables
        products = F.broadcast(spark.table(ctx.staging(s.table("products"))))  # small table: broadcast the staged copy
    with ctx.phase("events"):  # phase 3: events
        build_events(spark, ctx, ev_files, products, scope)  # raw -> validate -> de-duplicate -> staging
    with ctx.phase("order_lines"):  # phase 4: order lines
        build_order_lines(spark, ctx, or_files, products, scope)  # raw -> validate -> de-duplicate -> staging
    with ctx.phase("finance_corrections"):  # phase 5: Finance corrections
        apply_corrections(spark, ctx, scope)  # merged into order lines, tagged before and after
    with ctx.phase("reconcile_and_quality_gate"):  # phase 6: a failure here means no publish
        dq.reconcile_curated(spark, ctx, scope)  # raw rows must equal curated plus explained removals
        dq.run_checks(spark, ctx, scope)  # the data-quality checks
    with ctx.phase("marts"):  # phase 7: hourly activity and promotion performance
        marts.build(spark, ctx, scope)  # build the marts on staging
    with ctx.phase("publish"):  # phase 8: make it visible
        ctx.publish(tables)  # fast-forward main on every table
