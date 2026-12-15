# The `run_probe` function of single_machine.sh: DuckDB pipeline wrapped by mem_probe.py inside the chosen container.
run_probe() {  # runs the measurement; its exit status is the container command's
  local probe="python /home/jovyan/work/bench/mem_probe.py --label duckdb:${BOX}:${REPLICAS}x:${MEM}"  # memory probe and the label of the result
  probe="$probe --out /home/jovyan/work/evidence/baseline/single_machine.jsonl --"  # where the result line goes, then the command
  local pipe="python /home/jovyan/work/bench/duckdb_pipeline.py --data /home/jovyan/data/history"  # the pipeline and its input
  pipe="$pipe --out $OUT --memory-limit $MEM --threads $THREADS --replicas $REPLICAS --max-spill 8GB"  # output, limits and volume
  $RUN "$PY $probe $pipe"  # run it all in one bash -c inside the container
}
