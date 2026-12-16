# Disk guard rails: free-space thresholds, a free_gb() helper and a watchdog that cancels Spark jobs on low disk.
from __future__ import annotations  # annotations are not evaluated at import time

import os  # reads the KK_* threshold environment variables and checks that paths exist
import shutil  # measures free disk space
import threading  # runs the watchdog on a background thread

from ..config import LAKE_DIR  # the lake folder whose disk is guarded

# Disk guard rails (the host disk is shared with everything else on the
# laptop). A run needs ~5 GB of temporary shuffle space at full volume.
MIN_FREE_TO_START_GB = float(os.environ.get("KK_MIN_FREE_TO_START_GB", "12"))  # refuse to start below this many GB
MIN_FREE_WHILE_RUNNING_GB = float(os.environ.get("KK_MIN_FREE_WHILE_RUNNING_GB", "5"))  # cancel jobs below this many GB
GUARDED_PATHS = (str(LAKE_DIR), "/tmp")  # the disks whose free space is watched


def free_gb() -> float:  # the smallest free space, in GB, across the guarded paths that exist
    """Returns the smallest free disk space, in GB, across the guarded paths that exist."""
    return min(shutil.disk_usage(p).free for p in GUARDED_PATHS if os.path.exists(p)) / 1e9  # bytes to GB


class DiskWatchdogMixin:  # adds the background disk watchdog to RunContext
    def _start_disk_watchdog(self) -> None:  # starts the thread; see the note below on what it does
        """Starts a background thread that cancels all Spark jobs if free disk drops below the running floor."""
        # Cancel every Spark job if free disk falls below the floor. Writes only ever go to the
        # staging branch, so cancelling mid-write is safe: main is untouched and the partial files
        # are orphans that `kk maintain` removes.
        def watch():  # the loop that runs on the background thread
            """Loops every 5 seconds, tracks minimum free disk, and cancels all Spark jobs once below the floor."""
            while not self._watch_stop.wait(5):  # wake every 5 s until the run asks it to stop
                free = free_gb()  # current free space in GB
                self.facts["min_free_disk_gb"] = round(  # remember the lowest free space seen so far
                    min(free, self.facts.get("min_free_disk_gb", free)), 2)  # lower of now and the previous minimum
                if free < MIN_FREE_WHILE_RUNNING_GB:  # below the floor: trip the guard
                    self._disk_tripped = True  # tells __exit__ the failure was caused by the guard
                    print(f"[{self.run_id}] DISK GUARD: {free:.1f} GB free < "  # first half of the log line
                          f"{MIN_FREE_WHILE_RUNNING_GB} GB, cancelling all Spark jobs", flush=True)  # second half
                    self.spark.sparkContext.cancelAllJobs()  # stop every running Spark job
                    return  # the watchdog's work is done
        threading.Thread(target=watch, daemon=True, name="kk-disk-guard").start()  # run watch() in the background
