# kk pandas-baseline: the analyst's Pandas script on the 2 GB / 2 CPU laptop container, at increasing scales of the same cohort.
# Each run is wrapped by bench/mem_probe.py (peak memory and OOM flag). Results: evidence/baseline/pandas.jsonl

# .SYNOPSIS
# Runs Adwoa's Pandas script on each dataset in a fresh 2 GB container and records peak memory in pandas.jsonl.
function Invoke-PandasBaseline([string[]]$Datasets) {  # datasets are folders under /home/jovyan/data; "history" is the full scale
    if ($Datasets.Count -eq 0) { $Datasets = @("scale_0.01", "dev", "scale_0.03", "scale_0.05", "scale_0.1", "history") }  # the default ladder
    $out = "/home/jovyan/work/evidence/baseline/pandas.jsonl"  # results file, as seen inside the container
    foreach ($ds in $Datasets) {  # one measured run per dataset; a failed run must not stop the ladder
        Write-Host "=== pandas baseline on $ds"  # announces the dataset
        $script = @("python", "/home/jovyan/baseline/analyst_promo_report.py",  # the Pandas script that is measured
                    "--data", "/home/jovyan/data/$ds",  # its input folder
                    "--out", "/home/jovyan/work/evidence/baseline/report_$ds.csv")  # its output report
        $run = @("--profile", "baseline", "run", "--rm", "-T", "--entrypoint", "python", "pandas")  # a fresh 2 GB pandas container running python
        $probe = @("/home/jovyan/work/bench/mem_probe.py", "--label", "pandas:$ds", "--out", $out, "--")  # the memory probe wrapped around the script
        $code = Invoke-ComposeSoft ($run + $probe + $script)  # runs the script under the probe and keeps the exit code
        Write-Host "exit code: $code"  # reports how the run ended
    }  # end of the ladder
}  # end of Invoke-PandasBaseline
