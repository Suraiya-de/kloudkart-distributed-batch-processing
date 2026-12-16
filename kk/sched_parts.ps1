# Builds the four pieces of the Windows scheduled task: what to run, when, under which rules, and as whom.

$KkTaskName = "KloudKart nightly rebuild"  # the name shown in Task Scheduler

# .SYNOPSIS
# Returns the action, trigger, settings and principal that define the nightly scheduled task.
function Get-SchedulePieces([datetime]$At) {  # returns the action, trigger, settings and principal as a hashtable
    $root = (Get-Location).Path  # the project folder, where kk.cmd lives
    $action = New-ScheduledTaskAction -Execute "$root\kk.cmd" -Argument "nightly" -WorkingDirectory $root  # runs: kk nightly
    $trigger = New-ScheduledTaskTrigger -Daily -At $At  # every day at the chosen time
    $limit = New-TimeSpan -Hours 3  # a night that runs longer than this is stopped (a rebuild takes about 20 minutes)
    $rules = @{ StartWhenAvailable = $true; WakeToRun = $true; AllowStartIfOnBatteries = $true; DontStopIfGoingOnBatteries = $true }  # catch up if missed, wake the PC, run on battery
    $settings = New-ScheduledTaskSettingsSet @rules -ExecutionTimeLimit $limit -MultipleInstances IgnoreNew  # never two nights at once
    $principal = New-ScheduledTaskPrincipal -UserId "$env:USERDOMAIN\$env:USERNAME" -LogonType Interactive -RunLevel Limited  # you, no admin rights
    return @{ Action = $action; Trigger = $trigger; Settings = $settings; Principal = $principal }  # handed to Register-ScheduledTask
}  # end of Get-SchedulePieces
