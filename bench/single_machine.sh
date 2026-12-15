#!/usr/bin/env bash
# The single-machine alternative (DuckDB), measured like everything else:
# inside the provided containers, limits untouched, wrapped by mem_probe.py.
#
#   bash bench/single_machine.sh laptop 1     # 2 CPU / 2 GB "laptop" container, 1x history
#   bash bench/single_machine.sh spark 1      # the 4 CPU / 6 GB Spark container, 1x
#   bash bench/single_machine.sh spark 3      # same box, the history read 3 times (3x volume)
#   KK_DUCKDB_MEM=3GB bash bench/single_machine.sh spark 1   # leave headroom for reader buffers
#
# Never run while a Spark job is running: they would share the host's memory.
# Results: evidence/baseline/single_machine.jsonl; outputs under scratch/duckdb_<box>_<n>x
# (deleted afterwards).
# Needs duckdb in .pylibs once: make baseline-deps (pinned to 1.4.1).
set -uo pipefail
cd "$(dirname "$0")/.."
BOX=${1:-laptop}; REPLICAS=${2:-1}
COMPOSE="docker compose -p kloudkart --project-directory resources -f resources/docker-compose.yml --env-file .env"
OUT=/home/jovyan/work/scratch/duckdb_${BOX}_${REPLICAS}x
PY="PYTHONPATH=/home/jovyan/work/.pylibs:/home/jovyan/work:\$SPARK_HOME/python:\$(ls \$SPARK_HOME/python/lib/py4j-*.zip)"
if [ "$BOX" = laptop ]; then
  MEM=${KK_DUCKDB_MEM:-1500MB}; THREADS=2
  RUN="$COMPOSE --profile baseline run --rm --entrypoint bash pandas -c"
else
  MEM=${KK_DUCKDB_MEM:-5GB}; THREADS=4
  RUN="$COMPOSE exec -T -w /home/jovyan/work spark bash -c"
fi
$RUN "$PY python /home/jovyan/work/bench/mem_probe.py --label duckdb:${BOX}:${REPLICAS}x:${MEM} \
  --out /home/jovyan/work/evidence/baseline/single_machine.jsonl -- \
  python /home/jovyan/work/bench/duckdb_pipeline.py --data /home/jovyan/data/history \
  --out $OUT --memory-limit $MEM --threads $THREADS --replicas $REPLICAS --max-spill 8GB"
echo "exit code: $?"
