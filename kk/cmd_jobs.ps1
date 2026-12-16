# Commands that build data through Spark: package, rebuild, month, verify-month and rollback.

# .SYNOPSIS
# Runs the typed command if it is a pipeline job (package, rebuild, month, verify-month, rollback) and marks it handled.
function Invoke-KkJobs {  # runs the command if it is one of this group, and marks it as handled
    switch ($Command) {  # picks the branch that matches the typed command
        "package" { Build-Package; $script:Handled = $true }  # only builds dist/kloudkart.zip
        "rebuild" { Invoke-Submit "jobs/rebuild.py" (@("--profile", $SparkProfile) + (Get-Extra 0)); $script:Handled = $true }  # full rebuild
        "month" {  # reprocess one month
            $m = Get-Month "kk month YYYY-MM"  # validates the month argument
            Invoke-Submit "jobs/reprocess_month.py" (@("--month", $m, "--profile", $SparkProfile) + (Get-Extra 1))  # submits the job
            $script:Handled = $true  # marks the command as handled
        }  # end of month
        "verify-month" {  # verify one month
            $m = Get-Month "kk verify-month YYYY-MM"  # validates the month argument
            Invoke-Submit "jobs/verify_month.py" (@("--month", $m, "--profile", $SparkProfile) + (Get-Extra 1))  # submits the job
            $script:Handled = $true  # marks the command as handled
        }  # end of verify-month
        "rollback" {  # roll tables back to an earlier run or tag
            # kk rollback <run_id>     or     kk rollback tag <tag-name>
            if ($Rest.Count -ge 2 -and $Rest[0] -eq "tag") {  # the "tag <name>" form
                Invoke-Submit "jobs/rollback.py" (@("--tag", $Rest[1]) + (Get-Extra 2))  # rolls back to the named tag
            } elseif ($Rest.Count -ge 1) {  # the "<run_id>" form
                Invoke-Submit "jobs/rollback.py" (@("--to-run", $Rest[0]) + (Get-Extra 1))  # rolls back to that run
            } else {  # no argument given
                Fail "usage: kk rollback <run_id>   or   kk rollback tag <tag-name>"  # shows the two accepted forms
            }  # end of the argument check
            $script:Handled = $true  # marks the command as handled
        }  # end of rollback
    }  # end of the switch
}  # end of Invoke-KkJobs
