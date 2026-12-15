#!/usr/bin/env bash
# The single-machine alternative (DuckDB), measured like everything else: inside the provided containers, limits untouched,
# wrapped by mem_probe.py.
#   bash bench/single_machine.sh laptop 1     # 2 CPU / 2 GB "laptop" container, 1x history
#   bash bench/single_machine.sh spark 1      # the 4 CPU / 6 GB Spark container, 1x
#   bash bench/single_machine.sh spark 3      # same box, the history read 3 times (3x volume)
#   KK_DUCKDB_MEM=3GB bash bench/single_machine.sh spark 1   # leave headroom for reader buffers
# Never run while a Spark job is running: they would share the host's memory.
# Results: evidence/baseline/single_machine.jsonl; outputs under scratch/duckdb_<box>_<n>x (deleted afterwards).
# Needs duckdb in .pylibs once: make baseline-deps (pinned to 1.4.1). Helpers: bench/single_machine_parts/.
set -uo pipefail  # unset variables and pipe failures are errors
cd "$(dirname "$0")/.."  # work from the repository root, wherever the script is called from
BOX=${1:-laptop}; REPLICAS=${2:-1}  # which container and how many times the history is read
source bench/single_machine_parts/box.sh  # sets COMPOSE, OUT, PY, MEM, THREADS and RUN for the chosen box
source bench/single_machine_parts/probe.sh  # defines run_probe
run_probe  # run the measured pipeline
echo "exit code: $?"  # report the exit code of the run
