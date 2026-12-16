# Event de-duplication: the keyed strategy (one narrow scan) or the earlier window strategy kept for measurement.
from __future__ import annotations  # annotations are not evaluated at import time

from pyspark.sql import DataFrame, SparkSession  # Spark types

from .. import transform as X  # scan, split and de-duplicate helpers
from ..runtime import RunContext  # the run context


def dedupe(spark: SparkSession, ctx: RunContext, checked: DataFrame, scope_cond, valid: DataFrame):  # -> (acct, deduped)
    """Returns row accounting and de-duplicated valid events, using the keyed or window strategy per Spark config."""
    strategy = spark.conf.get("spark.kk.dedupe", "keyed")  # which design to use; `keyed` unless overridden
    ctx.facts["dedupe_strategy"] = strategy  # record the choice
    if strategy == "window":  # the earlier design
        # Earlier design, kept for the before/after rows in runtime_report.md:
        # a separate accounting scan, then a window over full rows.
        acct = [r.asDict() for r in  # row accounting as plain dicts
                checked.groupBy("period_month", "reject_reason").count().collect()]  # counted per month and reason
        deduped = X.dedupe_events(valid)  # window over full rows
    else:  # the current design
        # (a)+(b) one scan: row accounting and duplicate keys together.
        # localCheckpoint materialises the small result once, so neither the
        # collect below nor the write's broadcast join re-reads the raw files.
        scanned = X.scan_event_keys(checked, scope_cond).localCheckpoint(eager=True)  # one narrow scan, kept in memory
        acct, dups = X.split_event_keys(scanned)  # row accounting, and the duplicated event ids
        ctx.facts["duplicated_event_ids"] = dups.count()  # record how many ids were duplicated
        deduped = X.dedupe_events_keyed(valid, dups)  # drop the extra copies using the duplicate keys
    return acct, deduped  # the accounting rows and the de-duplicated valid events
