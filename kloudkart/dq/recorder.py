# Builds the check() recorder: it stores one result tuple per quality check and prints a status line.
from __future__ import annotations  # lets annotations be written as plain text on older syntax

import datetime as dt  # timestamp for each result

from ..runtime import RunContext  # run bookkeeping (run id)


def make_check(ctx: RunContext, results: list):  # returns a check() function that appends to results
    """Returns a check() function that appends each quality-check result to the given results list."""
    def check(name, severity, observed, threshold, passed, detail=""):  # records one check outcome
        """Stores one check result (name, severity, verdict, values, UTC time) and prints an ok, warn or FAIL line."""
        results.append((ctx.run_id, name, severity, bool(passed),  # run, check, severity and verdict
                        None if observed is None else float(observed),  # measured value, if any
                        None if threshold is None else float(threshold), detail,  # limit and explanation
                        dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)))  # naive UTC check time
        mark = "ok  " if passed else ("FAIL" if severity == "error" else "warn")  # status label
        print(f"   [{mark}] {name}: observed={observed} threshold={threshold} {detail}")  # show the outcome
    return check  # the recorder closure
