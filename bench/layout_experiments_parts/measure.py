# Times the three queries on one table or data frame: one warm-up, REPEATS timed runs, then the scan statistics.
import statistics  # median of the timed runs
import time  # wall-clock timing

from .queries import queries  # the benchmark queries
from .scan_stats import scan_stats  # bytes and files read
from .settings import REPEATS  # number of timed runs


def measure(spark, app_id, label: str, df, q90, promo) -> dict:  # returns per-query median time and scan figures
    """Times each benchmark query (one warm-up, then timed runs) and returns median time and scan figures per query."""
    res = {}  # query name -> figures
    for qn, q in queries(df, q90, promo).items():  # every benchmark query
        spark.sparkContext.setJobGroup(f"warm:{label}:{qn}", "warm-up", True)  # tag the warm-up jobs
        q()  # warm-up run, not timed
        times = []  # wall seconds of the timed runs
        for i in range(REPEATS):  # repeated timed runs
            g = f"{label}:{qn}:{i}"  # job group of this run
            spark.sparkContext.setJobGroup(g, g, True)  # tag its jobs so their scans can be found
            t0 = time.time()  # start of the run
            q()  # the timed run
            times.append(time.time() - t0)  # store the duration
        res[qn] = {"median_s": round(statistics.median(times), 2),  # median seconds
                   "runs_s": [round(t, 2) for t in times], **scan_stats(app_id, g)}  # all runs, plus the last run's scan figures
        r = res[qn]  # shorthand for the print below
        print(f"  {label:34s} {qn:10s} {r['median_s']:7.2f}s  "  # progress line: variant, query and time
              f"{r['bytes_in_files_read'] / 1e6:9.1f} MB in {r['files_read']} files "  # bytes and files read
              f"(skipped {r['files_skipped']}), {r['rows_out_of_scan']:,} rows scanned",  # files skipped and rows scanned
              flush=True)  # show it immediately
    return res  # all queries' figures
