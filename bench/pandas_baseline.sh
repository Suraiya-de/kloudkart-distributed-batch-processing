#!/usr/bin/env bash
# Adwoa's Pandas script on the 2 GB / 2 CPU "laptop" (the compose `pandas`
# service, limits untouched), at increasing scales of the same cohort.
# Each run is wrapped by mem_probe.py, which records the kernel's peak memory
# figure and whether the OOM killer fired. Results: evidence/baseline/pandas.jsonl
#
#   bash bench/pandas_baseline.sh                 # default ladder
#   bash bench/pandas_baseline.sh scale_0.05 dev  # chosen datasets
#
# Datasets are folders under /home/jovyan/data (generate them with
# bench/generate_scales.sh). "history" is the full scale.
set -uo pipefail
cd "$(dirname "$0")/.."
COMPOSE="docker compose -p kloudkart --project-directory resources -f resources/docker-compose.yml --env-file .env"
OUT=/home/jovyan/work/evidence/baseline/pandas.jsonl
DATASETS=("$@")
[ ${#DATASETS[@]} -eq 0 ] && DATASETS=(scale_0.01 dev scale_0.03 scale_0.05 scale_0.1 history)
for ds in "${DATASETS[@]}"; do
  echo "=== pandas baseline on ${ds}"
  $COMPOSE --profile baseline run --rm --entrypoint python pandas \
    /home/jovyan/work/bench/mem_probe.py --label "pandas:${ds}" --out "$OUT" -- \
    python /home/jovyan/baseline/analyst_promo_report.py \
      --data "/home/jovyan/data/${ds}" --out "/home/jovyan/work/evidence/baseline/report_${ds}.csv"
  echo "exit code: $?"
done
