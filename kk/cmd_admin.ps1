# Commands that look after the tables and report on them, plus the benchmarks, installs and unit tests.

# .SYNOPSIS
# Runs the typed command if it is an admin command (maintain, migrate, status, profile...) and marks it handled.
function Invoke-KkAdmin {  # runs the command if it is one of this group, and marks it as handled
    switch ($Command) {  # picks the branch that matches the typed command
        "maintain" { Invoke-Submit "jobs/maintenance.py" (Get-Extra 0); $script:Handled = $true }  # compaction and clean-up
        "migrate" { Invoke-Submit "jobs/migrate.py" (Get-Extra 0); $script:Handled = $true }  # schema migration
        "profile" { Invoke-Submit "jobs/profile_sources.py" (Get-Extra 0); $script:Handled = $true }  # source profiling
        "impact" { Invoke-Submit "jobs/impact.py" (Get-Extra 0); $script:Handled = $true }  # data-problem impact on promotion lifts
        "facts" { Invoke-Submit "jobs/facts_for_docs.py" (Get-Extra 0); $script:Handled = $true }  # tables quoted in the reports
        "status" { Invoke-Submit "jobs/status.py" (Get-Extra 0); $script:Handled = $true }  # last run and published tables
        "reconcile" { Invoke-Submit "jobs/status.py" (@("--reconciliation") + (Get-Extra 0)); $script:Handled = $true }  # reconciliation
        "layout-experiments" { Invoke-Submit "bench/layout_experiments.py" (Get-Extra 0); $script:Handled = $true }  # file layouts
        "skew-experiments" { Invoke-Submit "bench/skew_experiments.py" (Get-Extra 0); $script:Handled = $true }  # hot-key skew
        "scale-test" { Invoke-Submit "bench/scale_test.py" (Get-Extra 0); $script:Handled = $true }  # events at N times the volume
    }  # end of the switch
}  # end of Invoke-KkAdmin
