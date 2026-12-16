# Sums the per-stage rows into per-phase totals.
from __future__ import annotations  # lets annotations be evaluated lazily

from collections import defaultdict  # phase totals start at zero automatically


def phase_totals(rows) -> dict:  # sums the rows per phase
    """Adds up the stage rows per phase (time, data, spill, stage and task counts) and returns the totals."""
    phases = defaultdict(lambda: defaultdict(float))  # phase -> metric -> total
    for r in rows:  # every stage row
        p = phases[r["phase"]]  # totals of the row's phase
        for k in ("seconds", "input_bytes", "shuffle_read_bytes", "shuffle_write_bytes",  # the summed metrics
                  "spill_memory_bytes", "spill_disk_bytes", "output_bytes"):  # (continued)
            p[k] += r[k] or 0  # None counts as zero
        p["stages"] += 1  # number of stages in the phase
        p["tasks"] += r["tasks"]  # number of tasks in the phase
    return phases  # the finished totals
