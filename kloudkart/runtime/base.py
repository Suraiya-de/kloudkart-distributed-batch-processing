# RunBase: the state a run carries (id, settings, phases, facts, lock handle) and the phase() timer.
import contextlib  # turns phase() into a `with` block
import datetime as dt  # run start time
import threading  # the stop flag for the disk watchdog
import time  # phase and run timers
import uuid  # random suffix of the run id
from typing import Iterator  # return type of phase()

from pyspark.sql import SparkSession  # the Spark session type

from ..config import Settings  # the settings object
from .disk import MIN_FREE_TO_START_GB  # default free-disk floor to start a run


class RunBase:  # state and phase timing shared by every part of RunContext
    def __init__(self, spark: SparkSession, settings: Settings, job: str,  # session, settings, job name
                 args: dict | None = None, profile: str | None = None,  # job arguments and Spark profile
                 take_lock: bool = True, min_free_to_start_gb: float | None = None):  # lock switch, disk floor
        self.spark = spark  # the Spark session
        self.s = settings  # the settings object
        self.job = job  # job name, e.g. rebuild
        self.args = args or {}  # job arguments (empty if none)
        self.profile = profile  # Spark profile name, if any
        self.take_lock = take_lock  # whether this run takes the single-writer lock
        self.min_free_to_start = (MIN_FREE_TO_START_GB if min_free_to_start_gb is None  # use the default floor ...
                                  else min_free_to_start_gb)  # ... unless the caller gave one
        now = dt.datetime.now(dt.timezone.utc)  # the start time, in UTC
        self.run_id = f"{job}-{now:%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"  # job, timestamp and a random suffix
        self.started = now  # keep the start time
        self.phases: list[dict] = []  # timings of finished phases
        self.facts: dict[str, object] = {}  # measurements the job records for the evidence file
        self.published: dict[str, int] = {}  # table -> published snapshot id
        self._lock_fh = None  # open lock-file handle while the lock is held
        self._t0 = time.time()  # wall-clock start, for elapsed seconds
        self._watch_stop = threading.Event()  # set to stop the disk watchdog
        self._disk_tripped = False  # becomes True if the disk guard cancelled the jobs

    @contextlib.contextmanager  # lets `with ctx.phase("x"):` work
    def phase(self, name: str) -> Iterator[None]:  # times one named phase of the run
        t = time.time()  # phase start
        print(f"[{self.run_id}] -> {name}", flush=True)  # log that the phase began
        # Tag every Spark job with the phase, so the UI / history server (and
        # bench/stage_report.py) attribute stages, shuffle and spill to it.
        self.spark.sparkContext.setJobGroup(name, f"{self.job}:{name}")  # label the Spark jobs with the phase
        try:  # run the body of the with block
            yield  # control passes to the caller's code
        finally:  # runs even if the body raised
            secs = round(time.time() - t, 2)  # phase duration in seconds
            self.phases.append({"phase": name, "seconds": secs})  # record it for the evidence file
            print(f"[{self.run_id}] <- {name} {secs:,.1f}s", flush=True)  # log that the phase ended
