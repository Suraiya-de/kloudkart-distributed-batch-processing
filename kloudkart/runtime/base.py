# RunBase: the state a run carries (id, settings, phases, facts, lock handle) and the phase() timer.
import datetime as dt  # run start time
import threading  # the stop flag for the disk watchdog
import time  # phase and run timers
import uuid  # random suffix of the run id

from pyspark.sql import SparkSession  # the Spark session type

from ..config import Settings  # the settings object
from .disk import MIN_FREE_TO_START_GB  # default free-disk floor to start a run
from .phases import PhaseMixin  # the phase() timer


class RunBase(PhaseMixin):  # state shared by every part of RunContext; phase timing comes from PhaseMixin
    def __init__(self, spark: SparkSession, settings: Settings, job: str,  # session, settings, job name
                 args: dict | None = None, profile: str | None = None,  # job arguments and Spark profile
                 take_lock: bool = True, min_free_to_start_gb: float | None = None):  # lock switch, disk floor
        """Sets up a run: session, settings, job, generated run id, phase list, facts and lock and disk-guard state."""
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
