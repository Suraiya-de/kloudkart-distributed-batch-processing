# Start and end of a run: __enter__ checks disk, takes the lock and logs; __exit__ logs, writes evidence, unlocks.
from __future__ import annotations  # annotations are not evaluated at import time

import time  # elapsed seconds in the final log line
import traceback  # prints the exception that ended a failed run
from typing import (
    TYPE_CHECKING,  # type-only import guard (RunContext imports this module)
)

from .disk import (  # disk floor and the free-space probe
    MIN_FREE_WHILE_RUNNING_GB,
    free_gb,
)
from .errors import DiskSpaceGuard  # raised when there is too little disk to start

if TYPE_CHECKING:  # never runs: avoids a circular import with .context
    from .context import RunContext


class LifecycleMixin:  # adds the `with RunContext(...)` entry and exit to RunContext
    def __enter__(self) -> RunContext:  # begins the run
        """Starts a run: checks free disk, takes the lock, starts the disk watchdog, logs 'running' and returns self."""
        free = free_gb()  # free disk space now, in GB
        if free < self.min_free_to_start:  # too little space to start safely
            raise DiskSpaceGuard(  # refuse to start
                f"only {free:.1f} GB free on the lake/temp disk; a run needs at least "  # what is wrong
                f"{self.min_free_to_start:.0f} GB to start. Free space (or run `kk maintain`) "  # what is needed
                "and retry. Nothing was written.")  # reassurance
        if self.take_lock:  # most runs are single-writer
            self._acquire_lock()  # raises PipelineLocked if another run is active
        self._start_disk_watchdog()  # begin watching free disk in the background
        self._log_run("running")  # write the `running` row
        print(f"[{self.run_id}] started ({self.job}, profile={self.profile}, "  # first half of the start line
              f"data={self.s.data_root}, env={self.s.env})", flush=True)  # second half
        return self  # the object bound by `as ctx`

    def __exit__(self, exc_type, exc, tb) -> bool:  # ends the run, whatever happened
        """Ends a run: logs the final status, writes evidence, releases the lock, and never swallows the exception."""
        status = "succeeded" if exc is None else "failed"  # final status
        msg = None if exc is None else f"{exc_type.__name__}: {str(exc)[:2000]}"  # error text, trimmed
        if exc is not None:  # a failure: show the traceback in the log
            traceback.print_exception(exc_type, exc, tb)  # print it
        self._watch_stop.set()  # stop the disk watchdog
        if self._disk_tripped and exc is not None:  # the failure came from the disk guard
            msg = (f"DiskSpaceGuard: free disk fell below {MIN_FREE_WHILE_RUNNING_GB:.0f} GB, "  # what happened
                   f"all Spark jobs cancelled; main is unchanged. Original error: {msg}")  # and what it means
        try:  # write the end row, then always do the rest
            self._log_run(status, message=msg)  # the `succeeded`/`failed` row
        finally:  # even if logging raised
            self._write_evidence(status, msg)  # write the JSON evidence file
            self._release_lock()  # let the next run start
        print(f"[{self.run_id}] {status} in {time.time() - self._t0:,.1f}s", flush=True)  # final log line
        return False   # never swallow the exception: the job must exit non-zero
