# kk tuning-ladder: the same full rebuild of the 10 % scale history in the isolated `bench` environment, once per configuration.
# Set KK_DATA to rebuild another copy. Results: evidence/tuning/ladder.jsonl and evidence/stages/tuning-<step>.md (~25 min).

# .SYNOPSIS
# Runs the tuning-ladder steps in order on one dataset; a step that fails is recorded and the ladder carries on.
function Invoke-TuningLadder {  # runs every step in order; a failing step is recorded and the ladder carries on
    $script:Data = if ($env:KK_DATA) { $env:KK_DATA } else { "scale_0.1" }  # which generated copy to rebuild
    $script:KkEnv = "bench"  # bench_* namespaces, so production tables are never touched
    New-Item -ItemType Directory -Force -Path "evidence\tuning", "evidence\logs" | Out-Null  # folders for the results file and the logs
    Build-Package  # makes sure every step runs the current code
    Invoke-LadderStep "warmup" "tuned" @()  # warm-up creates the bench tables and applies migrations; it is not a measured step
    Invoke-LadderStep "1-default" "default" @()  # step 1: Spark defaults
    Invoke-LadderStep "2-no-aqe" "no_aqe" @()  # step 2: adaptive execution off
    Invoke-LadderStep "3-partitions-only" "partitions_only" @()  # step 3: only the partition-count tuning
    Invoke-LadderStep "4-tuned" "tuned" @()  # step 4: the full tuned profile
    Invoke-LadderStep "5-tuned-window-dedupe" "tuned" @("--conf", "spark.kk.dedupe=window")  # step 5: window-based de-duplication
    $null = Invoke-ComposeSoft (Get-SubmitArgs "bench/set_distribution.py" @("range"))  # switch events to the v1 range-distributed layout
    Invoke-LadderStep "6-tuned-range-write" "tuned" @()  # step 6: tuned, writing with the v1 layout
    $null = Invoke-ComposeSoft (Get-SubmitArgs "bench/set_distribution.py" @("hash"))  # switch back to the current hash layout
    Invoke-LadderStep "7-tuned-again" "tuned" @()  # step 7: tuned again, to show repeatability
}  # end of Invoke-TuningLadder
