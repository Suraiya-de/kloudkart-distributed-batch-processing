#!/usr/bin/env bash
# Extra copies of the same cohort at other scales, for the Pandas survival ladder and the Spark scaling curve.
# Same cohort + scale = same bytes.   Usage: bash bench/generate_scales.sh 0.01 0.03 0.05 0.1
set -euo pipefail  # stop on any error, unset variable or failed pipe
cd "$(dirname "$0")/.."  # work from the repository root, wherever the script is called from
COMPOSE="docker compose -p kloudkart --project-directory resources -f resources/docker-compose.yml --env-file .env"  # compose command prefix
for sc in "$@"; do  # one generated copy per scale given on the command line
  echo "=== scale ${sc}"  # announce the scale
  # Generate the copy inside the Spark container, but only if the folder does not exist yet.
  $COMPOSE exec -T spark bash -c "test -d /home/jovyan/data/scale_${sc} || python /home/jovyan/tools/generate_history.py --cohort \"\$COHORT\" --out /home/jovyan/data/scale_${sc} --scale ${sc}"
done  # end of the scales
