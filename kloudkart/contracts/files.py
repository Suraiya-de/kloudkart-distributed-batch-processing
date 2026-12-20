# Small helpers: pick the file paths of one contract, and choose a thread count from the CPU count.
from __future__ import (
    annotations,  # lets annotations be written as plain text on older syntax
)

import os  # CPU count

from .records import SourceFile  # file record type


def files_for(sources: list[SourceFile], contract: str) -> list[str]:  # paths of the files that match one contract key
    """Returns the paths of the source files that were matched to one contract key."""
    return [s.path for s in sources if s.contract == contract]  # keep only that contract's files


def cpu_threads() -> int:  # thread count for I/O-bound work
    """Returns a thread count for I/O-bound work: twice the CPU count, never fewer than four."""
    return max(4, (os.cpu_count() or 4) * 2)  # twice the CPUs, at least four
