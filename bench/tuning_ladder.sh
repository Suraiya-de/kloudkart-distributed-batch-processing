#!/usr/bin/env bash
# Tuning steps as before/after rows: the same full rebuild of the 10 % scale
# history in the isolated `bench` environment (bench_* namespaces), once per
# configuration, then a stage report from the history server for each run.
#
#   bash bench/tuning_ladder.sh            # all steps (~25 min)
#
# Results: evidence/tuning/ladder.jsonl (+ evidence/stages/tuning-<step>.md)
set -uo pipefail
cd "$(dirname "$0")/.."
DATA=${DATA:-scale_0.1}
COMPOSE="docker compose -p kloudkart --project-directory resources -f resources/docker-compose.yml --env-file .env"
SUBMIT="$COMPOSE exec -T -e KK_DATA_ROOT=/home/jovyan/data/$DATA -e KK_ENV=bench spark spark-submit \
  --driver-java-options -Dlog4j.configurationFile=/home/jovyan/work/conf/log4j2.properties \
  --py-files /home/jovyan/work/dist/kloudkart.zip"
mkdir -p evidence/tuning evidence/logs
make package >/dev/null

run() {  # step-name profile [extra args...]
  local step=$1 profile=$2; shift 2
  echo "=== $step (profile=$profile $*)"
  local t0=$(date +%s)
  $SUBMIT /home/jovyan/work/jobs/rebuild.py --profile "$profile" "$@" > "evidence/logs/tuning_$step.log" 2>&1
  local code=$? t1=$(date +%s)
  local app=$(python3 -c "import json,glob,os; f=max(glob.glob('evidence/runs/bench/*.json'), key=os.path.getmtime); print(json.load(open(f))['spark_app_id'])")
  echo "{\"step\": \"$step\", \"data\": \"$DATA\", \"profile\": \"$profile\", \"args\": \"$*\", \"exit\": $code, \"wall_s\": $((t1 - t0)), \"app\": \"$app\"}" \
    | tee -a evidence/tuning/ladder.jsonl
  [ -n "$app" ] && python3 bench/stage_report.py "$app" --label "tuning-$step" > /dev/null 2>&1
}

# warm-up: creates the bench tables and applies migrations, not measured
run warmup tuned
run 1-default default
run 2-no-aqe no_aqe
run 3-partitions-only partitions_only
run 4-tuned tuned
run 5-tuned-window-dedupe tuned --conf spark.kk.dedupe=window
$SUBMIT /home/jovyan/work/bench/set_distribution.py range
run 6-tuned-range-write tuned
$SUBMIT /home/jovyan/work/bench/set_distribution.py hash
run 7-tuned-again tuned
