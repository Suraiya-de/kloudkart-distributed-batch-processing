#!/usr/bin/env python3
# Runs a command under the container's memory limit and records what it used (cgroup peak, sampled RSS, OOM kill).
# Used for the Pandas baseline and the single-machine alternative:
#   python mem_probe.py --label pandas-0.05 --out results.jsonl -- python script.py ...
# Appends one JSON line per run; exit code 137 means killed for memory. Helpers live in bench/mem_probe_parts/.
from __future__ import annotations  # lets annotations be evaluated lazily

import sys  # exit codes and the import path
from pathlib import Path  # locates the project folder from this file

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # the project folder, so the packages import from anywhere

from bench.mem_probe_parts.run import main  # the probe's entry function

if __name__ == "__main__":  # only when run as a script
    sys.exit(main())  # exit with the measured command's exit code
