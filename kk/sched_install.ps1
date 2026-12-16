# kk schedule-install [HH:mm] [--dry-run]: creates (or replaces) the daily task that runs "kk nightly". Default time: 02:00.

# .SYNOPSIS
# Registers the nightly task for the current user at the given time (default 02:00); --dry-run only shows it.
function Invoke-ScheduleInstall([string[]]$Words) {  # registers the task for the current user; --dry-run only shows it
    $time = $Words | Where-Object { $_ -match '^\d{1,2}:\d{2}$' } | Select-Object -First 1  # the first word that looks like a time
    if (-not $time) { $time = "02:00" }  # no time given: two in the morning
    try { $at = [datetime]::ParseExact($time, "H:mm", $null) } catch { Fail "not a valid time: $time (use HH:mm, e.g. 02:00)" }  # validates the time
    $p = Get-SchedulePieces $at  # action, trigger, settings and principal
    Write-Host "Task: $KkTaskName  every day at $($at.ToString('HH:mm'))  runs: $($p.Action.Execute) $($p.Action.Arguments)"  # what will exist
    Write-Host "Runs as $($p.Principal.UserId) only while you are signed in; wakes the PC; catches up if the PC was off; stops after 3 hours."  # the rules
    if ($Words -contains "--dry-run") { Write-Host "(dry run: nothing was registered)"; return }  # stops before changing anything
    try {  # registering can fail, for example when the user may not create tasks
        $null = Register-ScheduledTask -TaskName $KkTaskName -Action $p.Action -Trigger $p.Trigger -Settings $p.Settings -Principal $p.Principal -Force  # creates or replaces it
    } catch { Fail "could not register the task: $($_.Exception.Message)" }  # explains the failure
    Write-Host "Registered. Check it with: kk schedule-status   Run it now with: kk schedule-run"  # next steps
}  # end of Invoke-ScheduleInstall
