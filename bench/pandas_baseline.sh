#!/usr/bin/env bash
# Adwoa's Pandas script on the 2 GB / 2 CPU "laptop" (the compose `pandas` service, limits untouched), at increasing scales
# of the same cohort. Each run is wrapped by mem_probe.py, which records the kernel's peak memory figure and whether the
# OOM killer fired. Results: evidence/baseline/pandas.jsonl
#   bash bench/pandas_baseline.sh                 # default ladder
#   bash bench/pandas_baseline.sh scale_0.05 dev  # chosen datasets
# Datasets are folders under /home/jovyan/data (generate them with bench/generate_scales.sh). "history" is the full scale.
set -uo pipefail  # unset variables and pipe failures are errors; a failed dataset must not stop the ladder
cd "$(dirname "$0")/.."  # work from the repository root, wherever the script is called from
COMPOSE="docker compose -p kloudkart --project-directory resources -f resources/docker-compose.yml --env-file .env"  # compose command prefix
OUT=/home/jovyan/work/evidence/baseline/pandas.jsonl  # results file, as seen inside the container
DATASETS=("$@")  # datasets given on the command line
[ ${#DATASETS[@]} -eq 0 ] && DATASETS=(scale_0.01 dev scale_0.03 scale_0.05 scale_0.1 history)  # default ladder when none given
RUN=($COMPOSE --profile baseline run --rm --entrypoint python pandas)  # a fresh 2 GB pandas container running python
PROBE=/home/jovyan/work/bench/mem_probe.py  # the memory probe, as seen inside the container
for ds in "${DATASETS[@]}"; do  # one measured run per dataset
  echo "=== pandas baseline on ${ds}"  # announce the dataset
  CMD=(python /home/jovyan/baseline/analyst_promo_report.py  # the Pandas script that is measured
       --data "/home/jovyan/data/${ds}"  # its input folder
       --out "/home/jovyan/work/evidence/baseline/report_${ds}.csv")  # its output report
  "${RUN[@]}" "$PROBE" --label "pandas:${ds}" --out "$OUT" -- "${CMD[@]}"  # run the script under the memory probe
  echo "exit code: $?"  # report the exit code of the run
done  # end of the ladder
