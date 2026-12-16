# kk single-machine [laptop|spark] [replicas] [dataset]: the DuckDB alternative under bench/mem_probe.py, limits untouched.
# Never run while a Spark job runs (shared memory). Results: evidence/baseline/single_machine.jsonl. Needs: kk baseline-deps

# .SYNOPSIS
# Runs the DuckDB single-machine alternative in the chosen box (laptop or spark) on the chosen dataset and replicas.
function Invoke-SingleMachine([string[]]$Words) {  # words: box (default laptop), replicas (default 1), dataset (default history)
    $box = if ($Words.Count -ge 1) { $Words[0] } else { "laptop" }  # which container
    $reps = if ($Words.Count -ge 2) { $Words[1] } else { "1" }  # how many times the history is read
    $data = if ($Words.Count -ge 3) { $Words[2] } else { "history" }  # which dataset folder to read
    if ($reps -notmatch '^\d+$' -or $data -notmatch '^[\w.]+$') { Fail "usage: kk single-machine [laptop|spark] [replicas] [dataset]" }  # keeps the shell command safe
    $b = Get-SingleBox $box  # memory cap, thread count and how to start bash in that box
    $out = "/home/jovyan/work/scratch/duckdb_${box}_${reps}x"  # output folder inside the container (the pipeline deletes it afterwards)
    $env1 = 'PYTHONPATH=/home/jovyan/work/.pylibs:/home/jovyan/work:$SPARK_HOME/python:$(ls $SPARK_HOME/python/lib/py4j-*.zip)'  # evaluated by bash inside the container
    $tag = if ($data -eq "history") { "" } else { ":$data" }  # non-default datasets are named in the label
    $probe = "python /home/jovyan/work/bench/mem_probe.py --label duckdb:${box}:${reps}x:$($b.Mem)$tag --out /home/jovyan/work/evidence/baseline/single_machine.jsonl --"  # probe and result label
    $pipe = "python /home/jovyan/work/bench/duckdb_pipeline.py --data /home/jovyan/data/$data --out $out --memory-limit $($b.Mem) --threads $($b.Threads) --replicas $reps --max-spill 8GB"  # the pipeline
    $code = Invoke-ComposeSoft ($b.Run + @("$env1 $probe $pipe"))  # runs it all in one bash -c inside the container
    Write-Host "exit code: $code"  # reports how the run ended
}  # end of Invoke-SingleMachine
