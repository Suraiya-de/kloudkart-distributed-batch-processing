# Chooses the box for single_machine.sh: memory, threads and how to start a shell in it (BOX is "laptop" or anything else).
COMPOSE="docker compose -p kloudkart --project-directory resources -f resources/docker-compose.yml --env-file .env"  # compose command prefix
OUT=/home/jovyan/work/scratch/duckdb_${BOX}_${REPLICAS}x  # output folder inside the container (deleted afterwards)
PY="PYTHONPATH=/home/jovyan/work/.pylibs:/home/jovyan/work:\$SPARK_HOME/python:\$(ls \$SPARK_HOME/python/lib/py4j-*.zip)"  # env prefix, evaluated inside the container
if [ "$BOX" = laptop ]; then  # the 2 CPU / 2 GB container
  MEM=${KK_DUCKDB_MEM:-1500MB}; THREADS=2  # DuckDB memory cap (overridable) and thread count
  RUN="$COMPOSE --profile baseline run --rm --entrypoint bash pandas -c"  # a fresh pandas container running bash -c
else  # the 4 CPU / 6 GB Spark container
  MEM=${KK_DUCKDB_MEM:-5GB}; THREADS=4  # larger memory cap (overridable) and thread count
  RUN="$COMPOSE exec -T -w /home/jovyan/work spark bash -c"  # the running Spark container running bash -c
fi  # end of the box choice
