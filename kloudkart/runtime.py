"""Run bookkeeping: identity, single-writer lock, phase timings, run log,
write-audit-publish branch handling.

Every job runs inside a RunContext:

    with RunContext(spark, settings, job="rebuild", args=vars(ns)) as ctx:
        with ctx.phase("events"):
            ...
        ctx.publish(tables)

What it guarantees
------------------
* One writer at a time. The lock is an OS file lock (flock), so a job that is
  killed releases it automatically: no stale lock to clear by hand.
* Nobody sees a half-written result. Writes go to each table's `staging`
  branch; `publish()` fast-forwards `main` only after every write and every
  data-quality check succeeded. A run that dies leaves `main` untouched.
* "Did it finish?" has a definite answer: a `running` row is written to
  audit.runs at start and a `succeeded`/`failed` row at the end; a run with
  no end row was killed. The same facts go to evidence/runs/<run_id>.json
  with per-phase timings for the measurement report.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import fcntl
import json
import os
import shutil
import subprocess
import threading
import time
import traceback
import uuid
from typing import Iterator

from pyspark.sql import SparkSession
from pyspark.sql import types as T

from .config import LAKE_DIR, STAGING_BRANCH, Settings


class PipelineLocked(RuntimeError):
    pass


class DataQualityFailure(RuntimeError):
    pass


class DiskSpaceGuard(RuntimeError):
    pass


# Disk guard rails (the host disk is shared with everything else on the
# laptop). A run needs ~5 GB of temporary shuffle space at full volume.
MIN_FREE_TO_START_GB = float(os.environ.get("KK_MIN_FREE_TO_START_GB", "12"))
MIN_FREE_WHILE_RUNNING_GB = float(os.environ.get("KK_MIN_FREE_WHILE_RUNNING_GB", "5"))
GUARDED_PATHS = (str(LAKE_DIR), "/tmp")


def free_gb() -> float:
    return min(shutil.disk_usage(p).free for p in GUARDED_PATHS if os.path.exists(p)) / 1e9


def _git_sha() -> str:
    try:
        return subprocess.check_output(
            ["git", "-C", "/home/jovyan/work", "rev-parse", "--short", "HEAD"],
            stderr=subprocess.DEVNULL, text=True).strip()
    except Exception:
        return "unknown"


_RUNS_SCHEMA = T.StructType([
    T.StructField("ingest_run_id", T.StringType(), False),
    T.StructField("job", T.StringType(), False),
    T.StructField("args", T.StringType()),
    T.StructField("profile", T.StringType()),
    T.StructField("started_at", T.TimestampType(), False),
    T.StructField("finished_at", T.TimestampType()),
    T.StructField("status", T.StringType(), False),
    T.StructField("seconds", T.DoubleType()),
    T.StructField("published_snapshots", T.StringType()),
    T.StructField("spark_app_id", T.StringType()),
    T.StructField("message", T.StringType()),
])


class RunContext:
    def __init__(self, spark: SparkSession, settings: Settings, job: str,
                 args: dict | None = None, profile: str | None = None,
                 take_lock: bool = True, min_free_to_start_gb: float | None = None):
        self.spark = spark
        self.s = settings
        self.job = job
        self.args = args or {}
        self.profile = profile
        self.take_lock = take_lock
        self.min_free_to_start = (MIN_FREE_TO_START_GB if min_free_to_start_gb is None
                                  else min_free_to_start_gb)
        now = dt.datetime.now(dt.timezone.utc)
        self.run_id = f"{job}-{now:%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"
        self.started = now
        self.phases: list[dict] = []
        self.facts: dict[str, object] = {}
        self.published: dict[str, int] = {}
        self._lock_fh = None
        self._t0 = time.time()
        self._watch_stop = threading.Event()
        self._disk_tripped = False

    # ------------------------------------------------------------ lifecycle
    def __enter__(self) -> "RunContext":
        free = free_gb()
        if free < self.min_free_to_start:
            raise DiskSpaceGuard(
                f"only {free:.1f} GB free on the lake/temp disk; a run needs at least "
                f"{self.min_free_to_start:.0f} GB to start. Free space (or run `make maintain`) "
                "and retry. Nothing was written.")
        if self.take_lock:
            self._acquire_lock()
        self._start_disk_watchdog()
        self._log_run("running")
        print(f"[{self.run_id}] started ({self.job}, profile={self.profile}, "
              f"data={self.s.data_root}, env={self.s.env})", flush=True)
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        status = "succeeded" if exc is None else "failed"
        msg = None if exc is None else f"{exc_type.__name__}: {str(exc)[:2000]}"
        if exc is not None:
            traceback.print_exception(exc_type, exc, tb)
        self._watch_stop.set()
        if self._disk_tripped and exc is not None:
            msg = (f"DiskSpaceGuard: free disk fell below {MIN_FREE_WHILE_RUNNING_GB:.0f} GB, "
                   f"all Spark jobs cancelled; main is unchanged. Original error: {msg}")
        try:
            self._log_run(status, message=msg)
        finally:
            self._write_evidence(status, msg)
            self._release_lock()
        print(f"[{self.run_id}] {status} in {time.time() - self._t0:,.1f}s", flush=True)
        return False   # never swallow the exception: the job must exit non-zero

    @contextlib.contextmanager
    def phase(self, name: str) -> Iterator[None]:
        t = time.time()
        print(f"[{self.run_id}] -> {name}", flush=True)
        # Tag every Spark job with the phase, so the UI / history server (and
        # bench/stage_report.py) attribute stages, shuffle and spill to it.
        self.spark.sparkContext.setJobGroup(name, f"{self.job}:{name}")
        try:
            yield
        finally:
            secs = round(time.time() - t, 2)
            self.phases.append({"phase": name, "seconds": secs})
            print(f"[{self.run_id}] <- {name} {secs:,.1f}s", flush=True)

    # ------------------------------------------------------------ disk
    def _start_disk_watchdog(self) -> None:
        """Cancel every Spark job if free disk falls below the floor.

        Writes only ever go to the staging branch, so cancelling mid-write
        is safe: main is untouched and the partial files are orphans that
        `make maintain` removes.
        """
        def watch():
            while not self._watch_stop.wait(5):
                free = free_gb()
                self.facts["min_free_disk_gb"] = round(
                    min(free, self.facts.get("min_free_disk_gb", free)), 2)
                if free < MIN_FREE_WHILE_RUNNING_GB:
                    self._disk_tripped = True
                    print(f"[{self.run_id}] DISK GUARD: {free:.1f} GB free < "
                          f"{MIN_FREE_WHILE_RUNNING_GB} GB, cancelling all Spark jobs", flush=True)
                    self.spark.sparkContext.cancelAllJobs()
                    return
        threading.Thread(target=watch, daemon=True, name="kk-disk-guard").start()

    # ------------------------------------------------------------ lock
    def _acquire_lock(self) -> None:
        self.s.lock_file.parent.mkdir(parents=True, exist_ok=True)
        fh = open(self.s.lock_file, "a+")
        try:
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            fh.seek(0)
            holder = fh.read().strip() or "unknown"
            fh.close()
            raise PipelineLocked(
                f"another pipeline run holds {self.s.lock_file} ({holder}). "
                "Only one writer may run at a time; wait for it or check "
                "`make status`.") from None
        fh.seek(0)
        fh.truncate()
        fh.write(f"{self.run_id} pid={os.getpid()} since={self.started:%Y-%m-%dT%H:%M:%SZ}\n")
        fh.flush()
        self._lock_fh = fh

    def _release_lock(self) -> None:
        if self._lock_fh:
            fcntl.flock(self._lock_fh, fcntl.LOCK_UN)
            self._lock_fh.close()
            self._lock_fh = None

    # ------------------------------------------------------------ run log
    def _log_run(self, status: str, message: str | None = None) -> None:
        try:
            if not self.spark.catalog.tableExists(self.s.table("runs")):
                return          # first ever run, before ensure_tables
            end = None if status == "running" else dt.datetime.now(dt.timezone.utc)
            row = (self.run_id, self.job, json.dumps(self.args, default=str), self.profile,
                   self.started.replace(tzinfo=None),
                   end.replace(tzinfo=None) if end else None, status,
                   None if end is None else round(time.time() - self._t0, 2),
                   json.dumps(self.published) if self.published else None,
                   self.spark.sparkContext.applicationId, message)
            self.spark.createDataFrame([row], _RUNS_SCHEMA).writeTo(self.s.table("runs")).append()
        except Exception as e:  # logging must never mask the real error
            print(f"[{self.run_id}] warning: could not write run log: {e}", flush=True)

    def _write_evidence(self, status: str, message: str | None) -> None:
        out = self.s.evidence_dir / "runs" / self.s.env
        out.mkdir(parents=True, exist_ok=True)
        conf = {k: v for k, v in self.spark.sparkContext.getConf().getAll()
                if k.startswith(("spark.sql.", "spark.master", "spark.driver.memory"))}
        doc = {
            "run_id": self.run_id, "job": self.job, "status": status, "message": message,
            "args": self.args, "profile": self.profile, "git_sha": _git_sha(),
            "data_root": str(self.s.data_root), "env": self.s.env,
            "started_at": self.started.isoformat(),
            "seconds": round(time.time() - self._t0, 2),
            "phases": self.phases, "facts": self.facts, "published": self.published,
            "spark_app_id": self.spark.sparkContext.applicationId, "spark_conf": conf,
        }
        (out / f"{self.run_id}.json").write_text(json.dumps(doc, indent=2, default=str))

    # ------------------------------------------------------------ branches
    def staging(self, table: str) -> str:
        """Identifier that reads/writes the table's staging branch."""
        return f"{table}.branch_{STAGING_BRANCH}"

    def stage(self, df, table: str):
        """Writer for `table`'s staging branch, stamped with this run's id.

        The id lands in the snapshot summary (`kk.run_id`), so every snapshot
        can be traced to the run that made it, and maintenance can tell a
        published staging branch from an abandoned one.
        """
        return df.writeTo(self.staging(table)).option("snapshot-property.kk.run_id", self.run_id)

    def open_staging(self, tables: list[str]) -> None:
        """Point every staging branch at main's current snapshot.

        Anything a previous, failed run left on staging is discarded here (its
        files become orphans that maintenance removes). That is what makes
        every job safe to simply re-run.
        """
        for t in tables:
            self.spark.sql(f"ALTER TABLE {t} CREATE OR REPLACE BRANCH {STAGING_BRANCH}")

    def staged_snapshot(self, table: str) -> int:
        return self.spark.sql(
            f"SELECT snapshot_id FROM {table}.refs WHERE name = '{STAGING_BRANCH}'").first()[0]

    def publish(self, tables: list[str]) -> None:
        """Fast-forward main to staging, table by table.

        Fast-forward refuses if main moved since the branch was opened, so a
        concurrent writer can never be overwritten silently.
        """
        for t in tables:
            self.spark.sql(f"CALL lake.system.fast_forward('{t}', 'main', '{STAGING_BRANCH}')")
            self.published[t] = self.staged_snapshot(t)
        print(f"[{self.run_id}] published {len(tables)} tables", flush=True)

    def tag(self, table: str, name: str, snapshot_id: int, retain_days: int = 3650) -> None:
        self.spark.sql(f"ALTER TABLE {table} CREATE OR REPLACE TAG `{name}` "
                       f"AS OF VERSION {snapshot_id} RETAIN {retain_days} DAYS")
