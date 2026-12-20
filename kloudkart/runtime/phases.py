# PhaseMixin: the phase() timer that logs, times and labels one named phase of a run.
import contextlib  # turns phase() into a `with` block
import time  # phase timers
from collections.abc import Iterator  # return type of phase()


class PhaseMixin:  # gives a run its phase() context manager (needs self.run_id, self.spark, self.job, self.phases)
    @contextlib.contextmanager  # lets `with ctx.phase("x"):` work
    def phase(self, name: str) -> Iterator[None]:  # times one named phase of the run
        """Context manager that logs and times a named phase, labels its Spark jobs and records seconds even on error."""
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
