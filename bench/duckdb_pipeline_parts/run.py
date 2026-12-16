# The single-machine pipeline: set up the output folder and the DuckDB session, run the SQL steps, write the summary.
from __future__ import annotations  # lets annotations be evaluated lazily

import shutil  # clears the previous output folder
from pathlib import Path  # evidence folder placeholder for Settings

from kloudkart import config as C  # project settings class

from .args import parse_args  # command-line options
from .connect import connect  # configured DuckDB connection
from .finish import finish  # row counts, run.json and cleanup
from .inputs import discover_inputs  # raw file lists
from .steps import run_steps  # the SQL steps


def main() -> int:  # runs the whole pipeline and returns the exit code
    """Runs the DuckDB pipeline: resets the output folder, runs the SQL steps, writes run.json, returns 0."""
    ns = parse_args()  # command-line options
    if ns.out.exists():  # a previous run's output would be mixed with this one
        shutil.rmtree(ns.out)  # remove it
    ns.out.mkdir(parents=True)  # fresh output folder
    spill = ns.out / "spill"  # where DuckDB may spill temporary files
    spill.mkdir()  # create it

    s = C.Settings(data_root=ns.data, env="bench", evidence_dir=Path("/tmp"))  # settings pointing at the chosen data
    lists = discover_inputs(s)  # raw files per source as SQL lists
    con = connect(ns, spill)  # configured DuckDB connection

    reps = f"range(0, {ns.replicas}) r(rep)"  # SQL that repeats the history N times
    rid = "CASE WHEN rep = 0 THEN '' ELSE '#' || rep END"   # distinct ids per replica
    run_steps(con, s, ns, rid, reps, lists)  # run every SQL step in order
    finish(con, ns, spill)  # counts, run.json, cleanup and summary
    return 0  # success
