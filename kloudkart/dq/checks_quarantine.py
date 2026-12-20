# Quarantine-rate checks: the share of raw rows rejected per source must stay tiny.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

from ..runtime import RunContext  # run bookkeeping holding the reconciliation totals
from .ratio import _ratio  # safe ratio


def quarantine_checks(ctx: RunContext, check) -> None:  # one check per source
    """Records one check per source that its share of quarantined raw rows stays at or below 0.1 percent."""
    # -- quarantine rates from the reconciliation
    for source, st in ctx.facts["reconciliation_totals"].items():  # per-source totals from the reconciliation
        q = sum(v for k, v in st.items() if k.startswith("quarantined_"))  # rows quarantined for any reason
        rate = _ratio(q, st.get("raw_rows", 0))  # quarantined share of raw rows
        check(f"quarantine_rate_{source}", "error", rate, 0.001, rate <= 0.001,  # name, severity, observed, threshold, verdict
              f"{q:,} rows quarantined")  # explanation
