# Shared state and helpers for the DuckDB pipeline: the timing log, the step runner and the SQL list formatter.
from __future__ import annotations  # lets annotations be evaluated lazily

import time  # wall-clock timing of each step

T0 = time.time()  # start of the whole run, used for the total seconds in run.json
TIMINGS: list[dict] = []  # one {"step", "seconds"} entry per step, written to run.json


def step(con, name: str, sql: str):  # runs one SQL script, times it and prints the timing line
    """Runs one SQL script on the DuckDB connection, records its seconds in TIMINGS and prints a timing line."""
    t = time.time()  # start of this step
    con.execute(sql)  # run the SQL on the DuckDB connection
    TIMINGS.append({"step": name, "seconds": round(time.time() - t, 2)})  # remember the duration for run.json
    print(f"  {name:32s} {time.time() - t:8.1f}s", flush=True)  # progress line with the step name and seconds


def lst(paths: list[str]) -> str:  # formats file paths as a DuckDB list literal
    """Turns a list of file paths into a DuckDB list literal like ['a','b'] so SQL can read many files at once."""
    return "[" + ",".join(f"'{p}'" for p in paths) + "]"  # ['a','b',...] with quoted paths
