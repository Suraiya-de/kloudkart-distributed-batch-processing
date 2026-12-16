# The report itself: read one finished application from the history server and write its JSON and markdown files.
from __future__ import annotations  # lets annotations be evaluated lazily

import argparse  # command-line parsing
import json  # raw report is stored as JSON

from .api import get  # history server reader
from .render import phase_lines, slowest_lines  # markdown sections
from .rows import stage_rows  # one row per completed stage
from .totals import phase_totals  # totals per phase


def main(root) -> int:  # root is the repository folder, computed by the entry script
    """Reads one application from the history server, writes its JSON and markdown reports, prints them, returns 0."""
    ap = argparse.ArgumentParser()  # parser for the report options
    ap.add_argument("app_id")  # application id, or "latest"
    ap.add_argument("--label")  # name of the output files (defaults to the app id)
    ap.add_argument("--top", type=int, default=12)  # how many slow stages to list
    ns = ap.parse_args()  # parse sys.argv
    app_id = ns.app_id  # the requested application
    if app_id == "latest":  # resolve the newest application
        app_id = get("/applications?limit=1")[0]["id"]  # the history server lists newest first
    app = get(f"/applications/{app_id}")  # application summary
    attempt = app["attempts"][-1]  # the last attempt holds the final duration
    base = f"/applications/{app_id}"  # prefix of the per-application API paths
    jobs = get(f"{base}/jobs")  # jobs with their job groups
    stages = get(f"{base}/stages?details=false")  # all stages without per-task details
    rows = stage_rows(base, jobs, stages)  # one row per completed stage
    phases = phase_totals(rows)  # totals per phase

    label = ns.label or app_id  # file name stem
    out = root / "evidence" / "stages"  # output folder under the repository
    out.mkdir(parents=True, exist_ok=True)  # create it when missing
    total_s = attempt.get("duration", 0) / 1000  # application wall clock in seconds
    doc = {"app_id": app_id, "name": app["name"], "duration_s": total_s,  # raw report: identity and duration
           "phases": phases, "stages": rows}  # raw report: totals and rows
    (out / f"{label}.json").write_text(json.dumps(doc, indent=2, default=str))  # write the raw JSON

    lines = phase_lines(app, app_id, label, total_s, phases) + slowest_lines(rows, ns.top)  # all markdown lines
    (out / f"{label}.md").write_text("\n".join(lines) + "\n")  # write the markdown tables
    print("\n".join(lines))  # echo them to the terminal
    return 0  # success
