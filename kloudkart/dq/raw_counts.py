# Keeps raw row counts per month and reject reason until the curated side is known.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from ..runtime import RunContext  # run bookkeeping holding the facts dictionary


# =========================================================== reconciliation
def record_reconciliation_counts(ctx: RunContext, source: str, acct: list, scope: str | None):  # stores raw counts in ctx.facts
    """Totals raw rows per month and reject reason into ctx.facts; rows from other months are counted separately."""
    # Keep raw counts per month and reject reason until the curated side is known.
    raw: dict[str, dict[str, int]] = {}  # month -> stage -> row count
    out_of_scope = 0  # rows read but belonging to other months
    for r in acct:  # every accounting row
        m, reason, n = r["period_month"], r["reject_reason"], r["count"]  # month, why rejected (if so), how many
        if scope is not None and m != scope:  # a row from outside the requested month
            out_of_scope += n  # count it separately
            continue  # and leave it out of the month's totals
        d = raw.setdefault(m, {"raw_rows": 0})  # this month's stage counters
        d["raw_rows"] += n  # every row counts as raw
        if reason:  # the row was rejected
            d[f"quarantined_{reason}"] = d.get(f"quarantined_{reason}", 0) + n  # count it under its reason
    ctx.facts.setdefault("reconciliation_raw", {})[source] = raw  # remember the raw side for this source
    ctx.facts.setdefault("rows_read_for_other_months", {})[source] = out_of_scope  # and the out-of-scope count
