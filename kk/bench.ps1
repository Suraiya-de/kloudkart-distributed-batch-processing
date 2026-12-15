# Loads the benchmark command parts (dot-sourced from kk.ps1, so everything lands in the launcher's own scope).

. "$PSScriptRoot\bench_scales.ps1"  # Invoke-GenerateScales: extra copies of the cohort at other scales
. "$PSScriptRoot\bench_pandas.ps1"  # Invoke-PandasBaseline: the analyst's Pandas script on the 2 GB laptop
. "$PSScriptRoot\bench_single_box.ps1"  # Get-SingleBox: memory, threads and container for the DuckDB run
. "$PSScriptRoot\bench_single.ps1"  # Invoke-SingleMachine: the DuckDB alternative under the memory probe
. "$PSScriptRoot\bench_ladder_step.ps1"  # Invoke-LadderStep: one measured rebuild with a given profile
. "$PSScriptRoot\bench_ladder.ps1"  # Invoke-TuningLadder: every tuning step in order
