#!/usr/bin/env bash
# Extra copies of the same cohort at other scales, for the Pandas survival
# ladder and the Spark scaling curve. Same cohort + scale = same bytes.
#   bash bench/generate_scales.sh 0.01 0.03 0.05 0.1
set -euo pipefail
cd "$(dirname "$0")/.."
COMPOSE="docker compose -p kloudkart --project-directory resources -f resources/docker-compose.yml --env-file .env"
for sc in "$@"; do
  echo "=== scale ${sc}"
  $COMPOSE exec -T spark bash -c "test -d /home/jovyan/data/scale_${sc} || python /home/jovyan/tools/generate_history.py --cohort \"\$COHORT\" --out /home/jovyan/data/scale_${sc} --scale ${sc}"
done
