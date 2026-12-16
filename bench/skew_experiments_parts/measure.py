# Runs each variant (warm-up, then a timed run) and collects the figures of its join stage.
import time  # wall-clock timing

from .join_stage import join_stage  # skew figures of the relevant stage
from .ui_api import group_stages  # stages of a job group


def run_variants(spark, app_id, variants) -> list:  # returns one result dict per variant
    """Runs each variant with a warm-up then a timed run, and returns a list of result dicts with join-stage figures."""
    results = []  # filled below
    for name, build, conf in variants:  # every variant in turn
        saved = {k: spark.conf.get(k, None) for k in conf}  # current values, to restore afterwards
        for k, v in conf.items():  # apply the variant's settings
            spark.conf.set(k, v)  # set one option
        try:  # always restore the settings, even on failure
            build().collect()                                   # warm-up
            group = f"skew:{name}"  # job group that tags this run's jobs
            spark.sparkContext.setJobGroup(group, group, True)  # so the UI API can find them
            t0 = time.time()  # start of the timed run
            row = build().first()  # the timed run
            secs = round(time.time() - t0, 1)  # wall seconds
            spark.sparkContext.setJobGroup("", "", True)  # clear the job group
            rows = int(row[0])  # the row count (or sum) the query returned
            stages_all = group_stages(app_id, group)  # all stages of the run
            stage = join_stage(app_id, stages_all)  # the stage that shows the skew
            results.append({"variant": name, "stages": len(stages_all), "seconds": secs, "rows": rows, **stage,  # result row
                            "conf": conf})  # with the settings used
            print(f"{name:14s} {secs:6.1f}s  join stage {stage['stage']}: "  # progress line: variant, time, stage
                  f"{stage['tasks']} tasks, p50 {stage['task_p50_ms']} ms, "  # task count and median
                  f"max {stage['task_max_ms']} ms (x{stage['skew_max_over_p50']}), "  # max task time and skew
                  f"shuffle read max {stage['shuffle_read_max_mb']} MB")  # biggest shuffle read
        finally:  # restore the settings
            for k, v in saved.items():  # every option that was changed
                spark.conf.unset(k) if v is None else spark.conf.set(k, v)  # unset it or put the old value back
    return results  # all variants' results
