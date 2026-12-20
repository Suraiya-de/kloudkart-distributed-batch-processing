# build_order_lines: raw order exports -> curated order lines for the scope (validate, de-duplicate, account, write).
from __future__ import annotations  # annotations are not evaluated at import time

from pyspark.sql import DataFrame, SparkSession  # Spark types
from pyspark.sql import functions as F  # Spark column functions

from .. import contracts, dq  # file contracts and data-quality helpers
from .. import transform as X  # order reading, validation and de-duplication
from ..runtime import RunContext  # the run context
from .quarantine import _write_quarantine  # stages rejected rows
from .scope import CONTRACT_BY_KEY, scope_filter, union_frames  # scope helpers


# Order exports are small (one file per month); every export is read so a re-export of any month is always seen,
# then rows are scoped by the (corrected) order month.
def build_order_lines(spark: SparkSession, ctx: RunContext, files: list[contracts.SourceFile],  # run inputs
                      products: DataFrame, scope: str | None) -> None:  # product table and month scope
    """Reads raw order exports, validates, de-duplicates, checks row counts and writes order lines and quarantine."""
    s = ctx.s  # the settings object
    raw = union_frames([X.read_orders(spark, CONTRACT_BY_KEY[k], contracts.files_for(files, k))  # read each export format
                  for k in ("orders/legacy", "orders/platform") if contracts.files_for(files, k)])  # that has files
    # Events are already on staging, so the boundary hour of the clock fix can
    # be settled from each order's own purchase events.
    purchases = (spark.table(ctx.staging(s.table("events"))).filter("event_type = 'purchase'")  # staged purchase events
                 .select("order_id", "event_ts"))  # keep the order id and the event time
    raw = X.resolve_skew_boundary(raw, purchases)  # settle the clock-skew boundary hour from those events
    checked = X.order_reject_reason(raw, products).withColumn(  # label each row with why it is rejected, if it is
        "period_month",  # add the month the row belongs to
        F.coalesce(F.date_format("order_ts", "yyyy-MM"),  # the order's own month, or ...
                   F.regexp_extract("source_file", r"export_date=(\d{4}-\d{2})", 1))).cache()  # ... the export's month
    in_scope = checked.filter(F.lit(True) if scope is None else F.col("period_month") == scope)  # rows in the scope
    good = X.finalise_order_lines(  # pick the curated columns and stamp the run id
        X.dedupe_order_lines(in_scope.filter("reject_reason IS NULL")), ctx.run_id)  # on the de-duplicated valid rows
    (ctx.stage(good, s.table("order_lines"))  # a writer aimed at the order_lines staging branch
     .overwrite(scope_filter("order_ts", scope)))  # replace exactly the scope's order lines on staging
    acct = checked.groupBy("period_month", "reject_reason").count().collect()  # row accounting per month and reason
    footer_rows = sum(f.num_rows for f in files)  # rows the file footers promise
    read_rows = sum(r["count"] for r in acct)  # rows Spark actually read
    if read_rows != footer_rows:  # a reader dropped or invented rows
        raise dq.DataQualityFailure(  # stop the run
            f"orders: Spark read {read_rows:,} rows but footers say {footer_rows:,}.")  # say what differs
    ctx.facts["order_raw_rows_read"] = read_rows  # record the verified row count
    rejected = [r for r in acct if r["reject_reason"] and (scope is None or r["period_month"] == scope)]  # reject counts
    _write_quarantine(ctx, "orders", in_scope.filter("reject_reason IS NOT NULL"),  # stage the rejected rows
                      scope, has_rows=bool(rejected))  # scope, and whether there is anything to write
    dq.record_reconciliation_counts(ctx, "orders", acct, scope)  # row accounting for the reconciliation table
    checked.unpersist()  # release the cached frame
