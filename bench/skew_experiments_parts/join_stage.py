# Picks the stage that shows the skew and summarises how unevenly its tasks ran.
from .ui_api import rest  # live UI API reader


def join_stage(app_id: str, stages: list[dict]) -> dict:  # task-time spread of the stage that reads the most shuffle data
    """Picks the stage reading the most shuffle data and returns its task-time spread, skew ratio and spill figures."""
    # (the join's reduce side); for variants without a shuffle join, the slowest stage.
    shuffled = [s for s in stages if s.get("shuffleReadBytes", 0) > 2**20]   # not the 1-task final sum
    if shuffled:  # a shuffle happened
        stages = [max(shuffled, key=lambda s: s["shuffleReadBytes"])]  # keep only the biggest reader
    best = None  # the row with the longest task so far
    for s in stages:  # every candidate stage
        q = rest(f"/applications/{app_id}/stages/{s['stageId']}/{s['attemptId']}"  # task summary of the stage
                 "/taskSummary?quantiles=0.5,1.0")  # median and maximum
        p50, mx = q["executorRunTime"]  # median and max task run time, ms
        rd = q.get("shuffleReadMetrics", {}).get("readBytes", [0, 0])  # shuffle bytes read per task: median and max
        row = {"stage": s["stageId"], "tasks": s["numTasks"], "name": s["name"][:60],  # identity of the stage
               "task_p50_ms": p50, "task_max_ms": mx,  # task time spread
               "skew_max_over_p50": round(mx / p50, 1) if p50 else None,  # the skew ratio
               "shuffle_read_p50_mb": round(rd[0] / 2**20, 1),  # median shuffle read per task, MB
               "shuffle_read_max_mb": round(rd[1] / 2**20, 1),  # max shuffle read per task, MB
               "spill_disk_mb": round(s.get("diskBytesSpilled", 0) / 2**20, 1)}  # data spilled to disk, MB
        if best is None or mx > best["task_max_ms"]:  # keep the row with the slowest task
            best = row  # new best
    return best  # the chosen stage's figures
