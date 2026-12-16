# Commands for the nightly rebuild: nightly (what the task runs) and schedule-install, schedule-status, schedule-run, schedule-remove.

. "$PSScriptRoot\nightly_log.ps1"  # Write-NightlyLog
. "$PSScriptRoot\nightly_checks.ps1"  # Test-NightlyReady
. "$PSScriptRoot\nightly.ps1"  # Invoke-Nightly
. "$PSScriptRoot\sched_parts.ps1"  # Get-SchedulePieces and the task name
. "$PSScriptRoot\sched_install.ps1"  # Invoke-ScheduleInstall
. "$PSScriptRoot\sched_info.ps1"  # status, run and remove

# .SYNOPSIS
# Runs the typed command if it is a scheduling command (nightly, schedule-install...) and marks it handled.
function Invoke-KkSched {  # runs the command if it is one of this group, and marks it as handled
    switch ($Command) {  # picks the branch that matches the typed command
        "nightly" { Invoke-Nightly $Rest; $script:Handled = $true }  # the unattended rebuild
        "schedule-install" { Invoke-ScheduleInstall $Rest; $script:Handled = $true }  # creates the task
        "schedule-status" { Invoke-ScheduleStatus; $script:Handled = $true }  # shows the task
        "schedule-run" { Invoke-ScheduleRun; $script:Handled = $true }  # starts it now
        "schedule-remove" { Invoke-ScheduleRemove; $script:Handled = $true }  # deletes it
    }  # end of the switch
}  # end of Invoke-KkSched
