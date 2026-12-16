# build_events: raw clickstream -> curated events for the scope (read, validate, de-duplicate, account, write, quarantine).
from __future__ import annotations  # annotations are not evaluated at import time

from pyspark.sql import DataFrame, SparkSession  # Spark types

from .. import contracts, dq  # file contracts and reconciliation counts
from .. import transform as X  # final column selection for events
from ..runtime import RunContext  # the run context
from .events_account import check_accounting  # row accounting checks
from .events_dedupe import dedupe  # duplicate removal strategies
from .events_read import read_and_check  # read and validate the raw files
from .quarantine import _write_quarantine  # stages rejected rows
from .scope import _scope_filter  # the row filter for the scope


# Raw clickstream -> curated events for the scope. Two passes over the raw files, each reading only the columns it needs:
#   (a)+(b) one narrow aggregate with two grouping sets: row accounting per month and reject reason, and duplicate
#       detection on keys only;
#   (c) the curated write: one full-width shuffle, the one Iceberg needs to cluster rows by partition for the file
#       layout (hash, not range: a range shuffle samples its input first, i.e. two more scans).
# The earlier design (window over full rows, `--conf spark.kk.dedupe=window`) is kept for the before/after
# measurement in runtime_report.md.
def build_events(spark: SparkSession, ctx: RunContext, files: list[contracts.SourceFile],  # run inputs
                 products: DataFrame, scope: str | None) -> None:  # product table and month scope
    """Reads raw clickstream, validates, de-duplicates, checks counts, then writes events and quarantine to staging."""
    s = ctx.s  # the settings object
    files, checked, scope_cond = read_and_check(spark, ctx, files, products, scope)  # read and validate the raw files
    in_scope = checked.filter(scope_cond)  # rows that belong to the scope
    valid = in_scope.filter("reject_reason IS NULL")  # rows that passed validation
    acct, deduped = dedupe(spark, ctx, checked, scope_cond, valid)  # row accounting and de-duplicated events
    check_accounting(ctx, files, acct)  # every row read must be accounted for before anything is written
    # (c) the curated write, replacing exactly the scope
    good = X.finalise_events(deduped, ctx.run_id)  # pick the curated columns and stamp the run id
    (ctx.stage(good, s.table("events"))  # a writer aimed at the events staging branch
     .overwrite(_scope_filter("event_ts", scope)))  # replace exactly the scope's events on staging
    # rejected rows -> quarantine (scanned again only if there are any)
    rejected = [r for r in acct if r["reject_reason"] and (scope is None or r["period_month"] == scope)]  # reject counts
    _write_quarantine(ctx, "clickstream", in_scope.filter("reject_reason IS NOT NULL").drop("file_seq"),  # rejected rows
                      scope, has_rows=bool(rejected))  # scope, and whether there is anything to write
    dq.record_reconciliation_counts(ctx, "clickstream", acct, scope)  # row accounting for the reconciliation table
