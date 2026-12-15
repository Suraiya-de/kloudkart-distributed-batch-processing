#!/usr/bin/env python3
# Turns a finished Spark application into evidence: per-phase and per-stage time, input, shuffle, spill and task skew
# from the history server's REST API.  Usage: python3 bench/stage_report.py <app-id|latest> [--label tuned-full]
# Writes evidence/stages/<label>.json and .md; skew is max / median task time in a stage. Helpers: bench/stage_report_parts/.
from __future__ import annotations  # keeps annotation handling the same as before the split

import sys  # exit code and import path
from pathlib import Path  # used to locate the repository root

ROOT = Path(__file__).resolve().parent.parent  # repository root: this file lives in <root>/bench/
sys.path.insert(0, str(ROOT))  # lets `bench.stage_report_parts` be imported when run from any folder

from bench.stage_report_parts.run import main  # noqa: E402  # the report's entry function

if __name__ == "__main__":  # only when run as a script
    sys.exit(main(ROOT))  # exit with the report's status code
