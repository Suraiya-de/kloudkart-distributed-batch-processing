# Commands that re-take the benchmark measurements: generate-scales, pandas-baseline, single-machine and tuning-ladder.

# .SYNOPSIS
# Runs the typed command if it is a benchmark command (generate-scales, pandas-baseline...) and marks it handled.
function Invoke-KkBench {  # runs the command if it is one of this group, and marks it as handled
    switch ($Command) {  # picks the branch that matches the typed command
        "generate-scales" { Invoke-GenerateScales $Rest; $script:Handled = $true }  # extra copies of the cohort at other scales
        "pandas-baseline" { Invoke-PandasBaseline $Rest; $script:Handled = $true }  # the analyst's script on the 2 GB laptop
        "single-machine" { Invoke-SingleMachine $Rest; $script:Handled = $true }  # the DuckDB alternative
        "tuning-ladder" { Invoke-TuningLadder; $script:Handled = $true }  # before/after rows for each tuning step
    }  # end of the switch
}  # end of Invoke-KkBench
