# Correction tags: tags order_lines before and after the MERGE so an auditor can time-travel between the figures.
from __future__ import annotations  # annotations are not evaluated at import time

from pyspark.sql import DataFrame  # the Spark frame type

from ..runtime import RunContext  # the run context


def tag_corrections(ctx: RunContext, to_apply: DataFrame, before: int, after: int) -> None:  # tags and records snapshots
    """Tags order_lines snapshots before and after the corrections and records both snapshot ids in ctx.facts."""
    s = ctx.s  # the settings object
    raised = sorted({str(r["raised_on"]) for r in to_apply.select("raised_on").distinct().collect()})  # distinct raise dates
    for day in raised:  # one pair of tags per date Finance raised corrections
        ctx.tag(s.table("order_lines"), f"finance-{day}-before", before)  # the figures before that day's batch
        ctx.tag(s.table("order_lines"), f"finance-{day}-after", after)  # the figures after the merge
    ctx.tag(s.table("order_lines"), "corrections-before", before)  # the overall before tag
    ctx.tag(s.table("order_lines"), "corrections-after", after)  # the overall after tag
    ctx.facts["corrections_snapshots"] = {"before": before, "after": after}  # record both snapshot ids
