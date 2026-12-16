# Closing part of the run: row counts, the run.json summary and cleanup of the spill folder.
from __future__ import annotations  # lets annotations be evaluated lazily

import json  # run.json and the printed summary
import shutil  # removes the spill folder
import time  # total run time

import duckdb  # its version goes into the summary

from .common import T0, TIMINGS  # run start time and the step timings


def finish(con, ns, spill) -> None:  # writes run.json, removes the spill files and prints the summary
    """Counts the curated outputs, writes run.json with timings, deletes the spill folder and prints the summary."""
    counts = {  # row counts of the two curated outputs
        "events_curated": con.execute(  # counts the curated events Parquet files
            f"SELECT count(*) FROM read_parquet('{ns.out}/events/*/*.parquet')").fetchone()[0],  # the single count value
        "order_lines_curated": con.execute("SELECT count(*) FROM order_lines").fetchone()[0],  # counts the order lines table
    }  # end of the counts
    total = round(time.time() - T0, 1)  # seconds since the script started
    doc = {"data": str(ns.data), "replicas": ns.replicas, "memory_limit": ns.memory_limit,  # run settings
           "threads": ns.threads, "seconds": total, "steps": TIMINGS, "counts": counts,  # threads, timings and counts
           "duckdb": duckdb.__version__}  # engine version
    (ns.out / "run.json").write_text(json.dumps(doc, indent=2))  # store the summary next to the outputs
    shutil.rmtree(spill, ignore_errors=True)  # the spill files are not needed any more
    print(json.dumps(doc, indent=2))  # show the summary
