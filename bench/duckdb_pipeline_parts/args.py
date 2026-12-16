# Command-line options of the DuckDB pipeline.
from __future__ import annotations  # lets annotations be evaluated lazily

import argparse  # command-line parsing
from pathlib import Path  # type of the folder options


def parse_args():  # reads and returns the command-line options
    """Reads the command line (data, out, memory limit, threads, spill cap, replicas) and returns the options."""
    ap = argparse.ArgumentParser()  # parser without a description
    ap.add_argument("--data", required=True, type=Path)  # folder holding the generated history
    ap.add_argument("--out", required=True, type=Path)  # output folder (emptied first)
    ap.add_argument("--memory-limit", default="1500MB")  # DuckDB's memory cap
    ap.add_argument("--threads", type=int, default=2)  # DuckDB worker threads
    ap.add_argument("--max-spill", default="8GB",  # cap on the spill files
                    help="cap on DuckDB's spill files: fail rather than fill the host disk")  # help text of --max-spill
    ap.add_argument("--replicas", type=int, default=1,  # volume multiplier
                    help="read the history N times with distinct ids (volume x N)")  # help text of --replicas
    return ap.parse_args()  # parse sys.argv
