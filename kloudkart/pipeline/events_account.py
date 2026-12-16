# Event row accounting: every row read must be matched to a validated file and equal the files' footer row counts.
from __future__ import annotations  # annotations are not evaluated at import time

from .. import contracts, dq  # file contracts and data-quality errors
from ..runtime import RunContext  # the run context


def check_accounting(ctx: RunContext, files: list[contracts.SourceFile], acct: list) -> None:  # raises if rows are lost
    """Raises DataQualityFailure if rows are from unknown files or the rows read differ from the file footers."""
    # Every row read is accounted for, before anything is written.
    unmatched = [r for r in acct if r["reject_reason"] == "unknown_source_file"]  # rows from an unknown file
    if unmatched:  # the file list and the rows disagree
        raise dq.DataQualityFailure(  # stop before writing anything
            f"clickstream: {sum(r['count'] for r in unmatched):,} rows could not be matched to "  # how many rows
            "the validated file list (file URI format changed?). Nothing was written.")  # likely cause
    footer_rows = sum(f.num_rows for f in files)  # rows the file footers promise
    read_rows = sum(r["count"] for r in acct)  # rows Spark actually read
    if read_rows != footer_rows:  # a reader dropped or invented rows
        raise dq.DataQualityFailure(  # stop before writing anything
            f"clickstream: Spark read {read_rows:,} rows but the files' footers say "  # what Spark read
            f"{footer_rows:,}. A reader is dropping or inventing rows.")  # what the footers say
    ctx.facts["events_raw_rows_read"] = read_rows  # record the verified row count
