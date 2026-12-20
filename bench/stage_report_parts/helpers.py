# Small helpers that read one stage: its phase map, task-time spread and wall time.
from __future__ import annotations  # lets annotations be evaluated lazily

from .api import get  # the API reader


def stage_groups(jobs) -> dict:  # maps each stage id to the job group (phase) that ran it
    """Returns a dict mapping each stage id to the job group (phase) of the job that ran it."""
    stage_group = {}  # stage id -> phase name
    for j in jobs:  # every job of the application
        for sid in j.get("stageIds", []):  # every stage the job ran
            stage_group[sid] = j.get("jobGroup") or "(no phase)"  # unnamed groups are labelled
    return stage_group  # the finished mapping


def task_spread(base, sid, att):  # median and max task time of a stage, and their ratio (the skew)
    """Returns skew (max over median), median and max task time of a stage, or Nones if unavailable."""
    try:  # the summary is missing for stages without tasks
        q = get(f"{base}/stages/{sid}/{att}/taskSummary?quantiles=0.5,0.95,1.0")  # task run-time quantiles
        rt = q["executorRunTime"]  # [median, p95, max] in ms
        skew = (rt[2] / rt[0]) if rt[0] else None  # max over median, None if the median is zero
        p50, pmax = rt[0], rt[2]  # median and max task time
    except Exception:  # noqa: BLE001 - any API or shape problem
        skew, p50, pmax = None, None, None  # report the stage without task figures
    return skew, p50, pmax  # the three values the row needs


def stage_seconds(st):  # wall time of a stage from its submission and completion stamps
    """Returns a stage's wall time in seconds from its submission and completion times, or None if either is missing."""
    sub, comp = st.get("submissionTime"), st.get("completionTime")  # ISO-like timestamps, may be absent
    dur = None  # stays None when either stamp is missing
    if sub and comp:  # only compute when both exist
        from datetime import datetime  # imported here
        f = "%Y-%m-%dT%H:%M:%S.%fGMT"  # the history server's timestamp format
        dur = (datetime.strptime(comp, f) - datetime.strptime(sub, f)).total_seconds()  # elapsed seconds
    return dur  # seconds or None
