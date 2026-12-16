# kk schedule-status, schedule-run and schedule-remove: look at, start or delete the nightly task.

# .SYNOPSIS
# Returns the scheduled task for the nightly rebuild, or stops with a hint when it is not installed.
function Get-KkTask {  # returns the scheduled task, or stops with a hint when it is not installed
    $t = Get-ScheduledTask -TaskName $KkTaskName -ErrorAction SilentlyContinue  # looks it up by name
    if (-not $t) { Fail "the nightly task is not installed. Create it with: kk schedule-install 02:00" }  # tells how to create it
    return $t  # the task object
}  # end of Get-KkTask

# .SYNOPSIS
# Turns the scheduler's last-result number into words, such as success, skipped or running now.
function Get-ResultText([int]$Code) {  # turns the scheduler's last-result number into words
    $names = @{ 0 = "success"; 1 = "the rebuild failed (see the log)"; 3 = "skipped: a notebook kernel was running"; 4 = "Docker was not ready"; 267009 = "running now"; 267011 = "has not run yet" }  # the numbers this task can show
    if ($names.ContainsKey($Code)) { return "$Code ($($names[$Code]))" } else { return "$Code" }  # unknown numbers are shown as they are
}  # end of Get-ResultText

# .SYNOPSIS
# Prints the task state, next and last run, the last result in words and the newest nightly log lines.
function Invoke-ScheduleStatus {  # shows when it runs next, how the last run ended and the newest log
    $t = Get-KkTask  # the task, or a hint
    $i = Get-ScheduledTaskInfo -TaskName $KkTaskName  # last and next run times and the last result
    Write-Host "Task: $KkTaskName   state: $($t.State)"  # enabled and idle, running, or disabled
    $last = if ($i.LastTaskResult -eq 267011) { "never" } else { $i.LastRunTime }  # the scheduler shows 1999 for a task that never ran
    Write-Host "Next run: $($i.NextRunTime)   Last run: $last   Last result: $(Get-ResultText $i.LastTaskResult)"  # the history
    $log = Get-ChildItem "logs\nightly\nightly_*.log" -ErrorAction SilentlyContinue | Sort-Object LastWriteTime -Descending | Select-Object -First 1  # newest summary
    if ($log) { Write-Host "Newest log: $($log.FullName)"; Get-Content -LiteralPath $log.FullName | Select-Object -Last 5 }  # shows its last lines
}  # end of Invoke-ScheduleStatus

# .SYNOPSIS
# Starts the registered nightly task right now through the Windows scheduler.
function Invoke-ScheduleRun { $null = Get-KkTask; Start-ScheduledTask -TaskName $KkTaskName; Write-Host "Started. Follow it with: kk schedule-status" }  # runs the task now, through the scheduler

# .SYNOPSIS
# Deletes the registered nightly task from the Windows scheduler.
function Invoke-ScheduleRemove { $null = Get-KkTask; Unregister-ScheduledTask -TaskName $KkTaskName -Confirm:$false; Write-Host "Removed $KkTaskName." }  # deletes it
