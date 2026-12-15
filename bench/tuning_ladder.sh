#!/usr/bin/env bash
# Tuning steps as before/after rows: the same full rebuild of the 10 % scale history in the isolated `bench` environment
# (bench_* namespaces), once per configuration, then a stage report from the history server for each run.
#   bash bench/tuning_ladder.sh            # all steps (~25 min)
# Results: evidence/tuning/ladder.jsonl (+ evidence/stages/tuning-<step>.md). Helpers: bench/tuning_ladder_parts/.
set -uo pipefail  # unset variables and pipe failures are errors; a failing step must not stop the ladder
cd "$(dirname "$0")/.."  # work from the repository root, wherever the script is called from
DATA=${DATA:-scale_0.1}  # which generated copy to rebuild (override with DATA=...)
source bench/tuning_ladder_parts/setup.sh  # defines COMPOSE and SUBMIT, creates the folders, packages the code
source bench/tuning_ladder_parts/run_step.sh  # defines the run function

# warm-up: creates the bench tables and applies migrations, not measured
run warmup tuned  # warm-up with the tuned profile
run 1-default default  # step 1: Spark defaults
run 2-no-aqe no_aqe  # step 2: adaptive execution off
run 3-partitions-only partitions_only  # step 3: only the partition-count tuning
run 4-tuned tuned  # step 4: the full tuned profile
run 5-tuned-window-dedupe tuned --conf spark.kk.dedupe=window  # step 5: tuned, with window-based de-duplication
$SUBMIT /home/jovyan/work/bench/set_distribution.py range  # switch the events table to the v1 range-distributed layout
run 6-tuned-range-write tuned  # step 6: tuned, writing with the v1 layout
$SUBMIT /home/jovyan/work/bench/set_distribution.py hash  # switch back to the current hash layout
run 7-tuned-again tuned  # step 7: tuned again, to show repeatability
