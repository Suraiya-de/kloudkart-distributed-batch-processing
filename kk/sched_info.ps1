# kk schedule-status, schedule-run and schedule-remove: look at, start or delete the nightly task.

function Get-KkTask {  # returns the scheduled task, or stops with a hint when it is not installed
    $t = Get-ScheduledTask -TaskName $KkTaskName -ErrorAction SilentlyContinue  # looks it up by name
    if (-not $t) { Fail "the nightly task is not installed. Create it with: kk schedule-install 02:00" }  # tells how to create it
    return $t  # the task object
}  # end of Get-KkTask

function Invoke-ScheduleStatus {  # shows when it runs next, how the last run ended and the newest log
    $t = Get-KkTask  # the task, or a hint
    $i = Get-ScheduledTaskInfo -TaskName $KkTaskName  # last and next run times and the last result
    Write-Host "Task: $KkTaskName   state: $($t.State)"  # enabled and idle, running, or disabled
    Write-Host "Next run: $($i.NextRunTime)   Last run: $($i.LastRunTime)   Last result: $($i.LastTaskResult) (0 = success, 3 = skipped, 4 = Docker not ready)"  # the history
    $log = Get-ChildItem "logs\nightly\nightly_*.log" -ErrorAction SilentlyContinue | Sort-Object LastWriteTime -Descending | Select-Object -First 1  # newest summary
    if ($log) { Write-Host "Newest log: $($log.FullName)"; Get-Content -LiteralPath $log.FullName | Select-Object -Last 5 }  # shows its last lines
}  # end of Invoke-ScheduleStatus

function Invoke-ScheduleRun { $null = Get-KkTask; Start-ScheduledTask -TaskName $KkTaskName; Write-Host "Started. Follow it with: kk schedule-status" }  # runs the task now, through the scheduler

function Invoke-ScheduleRemove { $null = Get-KkTask; Unregister-ScheduledTask -TaskName $KkTaskName -Confirm:$false; Write-Host "Removed $KkTaskName." }  # deletes it
