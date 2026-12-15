#!/usr/bin/env python3
# Runs a command under the container's memory limit and records what it used (cgroup peak, sampled RSS, OOM kill).
# Used for the Pandas baseline and the single-machine alternative:
#   python mem_probe.py --label pandas-0.05 --out results.jsonl -- python script.py ...
# Appends one JSON line per run; exit code 137 means killed for memory. Helpers live in bench/mem_probe_parts/.
from __future__ import annotations  # keeps annotation handling the same as before the split

import sys  # exit codes and the import path

sys.path.insert(0, "/home/jovyan/work")  # the work folder holds the bench package (also mounted in the pandas container)

from bench.mem_probe_parts.run import main  # noqa: E402  # the probe's entry function

if __name__ == "__main__":  # only when run as a script
    sys.exit(main())  # exit with the measured command's exit code
