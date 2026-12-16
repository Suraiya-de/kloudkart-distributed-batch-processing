# Turns the history server's stage list into one report row per completed stage.
from __future__ import annotations  # lets annotations be evaluated lazily

from .api import CORES  # core count used for the busy-cores figure
from .helpers import stage_groups, stage_seconds, task_spread  # per-stage helpers


def stage_row(base, st, stage_group) -> dict:  # builds the report row of one completed stage
    """Builds one report row dict for a completed stage: volumes, spill, task spread and share of cores busy."""
    sid, att = st["stageId"], st["attemptId"]  # stage id and attempt number
    skew, p50, pmax = task_spread(base, sid, att)  # task time spread of the stage
    dur = stage_seconds(st)  # stage wall time
    return {  # one row of the per-stage table
        "stage": sid, "phase": stage_group.get(sid, "(no phase)"),  # stage id and the phase it belongs to
        "name": st["name"][:60], "tasks": st["numTasks"], "seconds": dur,  # short name, task count, wall time
        "input_bytes": st.get("inputBytes", 0), "input_records": st.get("inputRecords", 0),  # input volume
        "output_bytes": st.get("outputBytes", 0),  # bytes written
        "shuffle_read_bytes": st.get("shuffleReadBytes", 0),  # bytes fetched from other tasks
        "shuffle_write_bytes": st.get("shuffleWriteBytes", 0),  # bytes written for later stages
        "spill_memory_bytes": st.get("memoryBytesSpilled", 0),  # in-memory size of the data that was spilled
        "spill_disk_bytes": st.get("diskBytesSpilled", 0),  # bytes spilled to disk
        "task_p50_ms": p50, "task_max_ms": pmax, "skew_max_over_median": skew,  # task time spread
        # Did the stage wait on stragglers? Sum of task run time over
        # (stage wall time x cores). ~1.0 = every core busy to the end, so the
        # skew ratio cost nothing; well below 1 = cores idled behind slow tasks.
        "task_seconds": st.get("executorRunTime", 0) / 1000,  # total task time in seconds
        "cores_busy": (st.get("executorRunTime", 0) / 1000 / (dur * CORES))  # share of core time in use
                      if dur and dur >= 1 else None,  # not meaningful for stages under a second
    }  # end of the row


def stage_rows(base, jobs, stages) -> list:  # rows for every completed stage
    """Returns a report row for every completed stage, skipping unfinished ones."""
    stage_group = stage_groups(jobs)  # phase of each stage
    return [stage_row(base, st, stage_group) for st in stages if st["status"] == "COMPLETE"]  # skip unfinished stages
