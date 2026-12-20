# The single-writer lock: an OS file lock (flock), so a killed job releases it automatically.
from __future__ import annotations  # annotations are not evaluated at import time

import fcntl  # POSIX advisory file locks
import os  # the process id written into the lock file

from .errors import PipelineLocked  # raised when another run holds the lock


class LockMixin:  # adds lock acquire/release to RunContext
    def _acquire_lock(self) -> None:  # takes the lock or raises PipelineLocked
        """Takes the single-writer file lock or raises PipelineLocked naming the current holder."""
        self.s.lock_file.parent.mkdir(parents=True, exist_ok=True)  # make sure the lock folder exists
        fh = open(self.s.lock_file, "a+")  # noqa: SIM115  open (or create) the lock file without truncating it; it stays open to hold the lock
        try:  # try to take an exclusive, non-blocking lock
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)  # fails at once if another process holds it
        except BlockingIOError:  # somebody else holds the lock
            fh.seek(0)  # go back to the start to read who holds it
            holder = fh.read().strip() or "unknown"  # the holder's run id line, if it wrote one
            fh.close()  # we did not get the lock, so release the file handle
            raise PipelineLocked(  # report the conflict
                f"another pipeline run holds {self.s.lock_file} ({holder}). "  # which file and who
                "Only one writer may run at a time; wait for it or check "  # why it is refused
                "`kk status`.") from None  # what to do next; hide the low-level traceback
        fh.seek(0)  # we hold the lock: rewrite the file from the start
        fh.truncate()  # clear whatever the previous holder wrote
        fh.write(f"{self.run_id} pid={os.getpid()} since={self.started:%Y-%m-%dT%H:%M:%SZ}\n")  # say who holds it
        fh.flush()  # make the holder line visible to others at once
        self._lock_fh = fh  # keep the handle open: closing it would release the lock

    def _release_lock(self) -> None:  # releases the lock if this run holds it
        """Unlocks and closes the lock file if this run holds it; safe to call twice."""
        if self._lock_fh:  # only if a lock was taken
            fcntl.flock(self._lock_fh, fcntl.LOCK_UN)  # unlock the file
            self._lock_fh.close()  # close the handle
            self._lock_fh = None  # forget it so a second release does nothing
