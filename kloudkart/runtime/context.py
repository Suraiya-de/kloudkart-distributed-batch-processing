# RunContext: one run's bookkeeping, assembled from small mixins (state, lifecycle, disk, lock, log, evidence, branches).
from __future__ import annotations  # annotations are not evaluated at import time

from .base import RunBase  # state and phase()
from .branches import BranchMixin  # staging branches, publish, tags
from .disk import DiskWatchdogMixin  # disk watchdog
from .evidence import EvidenceMixin  # evidence JSON file
from .lifecycle import LifecycleMixin  # __enter__ / __exit__
from .lock import LockMixin  # single-writer lock
from .runlog import RunLogMixin  # audit.runs rows


# Every job runs inside a RunContext:
#     with RunContext(spark, settings, job="rebuild", args=vars(ns)) as ctx:
#         with ctx.phase("events"): ...
#         ctx.publish(tables)
class RunContext(RunBase, LifecycleMixin, DiskWatchdogMixin, LockMixin,  # the state class plus the mixins ...
                 RunLogMixin, EvidenceMixin, BranchMixin):  # ... whose methods together make up the context
    pass  # all behaviour comes from the parent classes
