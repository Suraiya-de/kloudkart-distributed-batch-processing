# Evidence file: writes evidence/runs/<env>/<run_id>.json with the run's phases, facts and Spark settings.
from __future__ import annotations  # annotations are not evaluated at import time

import json  # writes the evidence document
import subprocess  # asks git for the current commit
import time  # elapsed seconds


def _git_sha() -> str:  # short git commit id of the work folder, or "unknown"
    """Returns the short git commit id of the work folder, or 'unknown' if git fails."""
    try:  # git may be missing or the folder may not be a repository
        return subprocess.check_output(  # run git and capture its output
            ["git", "-C", "/home/jovyan/work", "rev-parse", "--short", "HEAD"],  # the git command line
            stderr=subprocess.DEVNULL, text=True).strip()  # hide git's errors; return text without the newline
    except Exception:  # noqa: BLE001 - any failure at all
        return "unknown"  # the evidence file is still written


class EvidenceMixin:  # adds _write_evidence to RunContext
    def _write_evidence(self, status: str, message: str | None) -> None:  # saves the run's JSON evidence file
        """Writes the run's JSON evidence file (status, phases, facts, snapshots, Spark settings) under evidence/runs."""
        out = self.s.evidence_dir / "runs" / self.s.env  # evidence folder for this environment
        out.mkdir(parents=True, exist_ok=True)  # create it if missing
        conf = {k: v for k, v in self.spark.sparkContext.getConf().getAll()  # every Spark setting ...
                if k.startswith(("spark.sql.", "spark.master", "spark.driver.memory"))}  # ... that matters here
        doc = {  # the evidence document
            "run_id": self.run_id, "job": self.job, "status": status, "message": message,  # identity and outcome
            "args": self.args, "profile": self.profile, "git_sha": _git_sha(),  # inputs and code version
            "data_root": str(self.s.data_root), "env": self.s.env,  # where the data came from
            "started_at": self.started.isoformat(),  # start time
            "seconds": round(time.time() - self._t0, 2),  # total elapsed seconds
            "phases": self.phases, "facts": self.facts, "published": self.published,  # timings, facts, snapshots
            "spark_app_id": self.spark.sparkContext.applicationId, "spark_conf": conf,  # Spark app id and settings
        }  # end of the document
        (out / f"{self.run_id}.json").write_text(json.dumps(doc, indent=2, default=str))  # save it as JSON
