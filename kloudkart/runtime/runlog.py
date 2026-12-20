# The run log: appends a `running` row at start and a `succeeded`/`failed` row at the end of audit.runs.
from __future__ import annotations  # annotations are not evaluated at import time

import datetime as dt  # timestamps for the end row
import json  # encodes args and published snapshots as JSON text
import time  # elapsed seconds

from .runs_schema import _RUNS_SCHEMA  # the schema of one audit.runs row


class RunLogMixin:  # adds _log_run to RunContext
    def _log_run(self, status: str, message: str | None = None) -> None:  # writes one audit.runs row
        """Appends one row for this run to the runs audit table; skips if missing and only warns if logging fails."""
        try:  # logging must never mask the real error
            if not self.spark.catalog.tableExists(self.s.table("runs")):  # the table may not exist yet
                return          # first ever run, before ensure_tables
            end = None if status == "running" else dt.datetime.now(dt.UTC)  # end time, only for the end row
            row = (self.run_id, self.job, json.dumps(self.args, default=str), self.profile,  # id, job, args, profile
                   self.started.replace(tzinfo=None),  # start time without a timezone, as Spark expects
                   end.replace(tzinfo=None) if end else None, status,  # end time (if any) and the status
                   None if end is None else round(time.time() - self._t0, 2),  # elapsed seconds on the end row
                   json.dumps(self.published) if self.published else None,  # published snapshots, if any
                   self.spark.sparkContext.applicationId, message)  # Spark app id and the error message
            self.spark.createDataFrame([row], _RUNS_SCHEMA).writeTo(self.s.table("runs")).append()  # append the row
        except Exception as e:  # noqa: BLE001 - logging must never mask the real error
            print(f"[{self.run_id}] warning: could not write run log: {e}", flush=True)  # warn and carry on
