# kk nightly [--force]: the unattended rebuild that the Windows scheduled task runs. Logs go to logs\nightly\ (14 days are kept).

# .SYNOPSIS
# Runs the nightly rebuild: checks readiness, rebuilds, logs the result, trims old logs and exits with the outcome code.
function Invoke-Nightly([string[]]$Words) {  # logs, checks, rebuilds, logs again; the exit code says how the night went
    $stamp = Get-Date -Format "yyyyMMdd_HHmmss"  # names this night's files
    New-Item -ItemType Directory -Force -Path "logs\nightly" | Out-Null  # makes sure the log folder exists
    $script:NightlyLog = Join-Path (Get-Location).Path "logs\nightly\nightly_$stamp.log"  # the summary log of this run
    Set-Content -LiteralPath $script:NightlyLog -Value @()  # creates the empty file
    Write-NightlyLog "nightly rebuild starting: env=$KkEnv data=$Data profile=$SparkProfile"  # what is about to run
    $ready = Test-NightlyReady ($Words -contains "--force")  # Docker, container and notebook checks
    if ($ready -ne 0) { Write-NightlyLog "not started (exit $ready)"; exit $ready }  # stops without touching any table
    Build-Package  # makes sure the job runs the current code
    $job = "logs\nightly\rebuild_$stamp.log"  # the full Spark output goes here
    $code = Invoke-ComposeToFile (Get-SubmitArgs "jobs/rebuild.py" @("--profile", $SparkProfile)) $job  # the same rebuild as kk rebuild
    Write-NightlyLog "rebuild finished with exit code $code; full output: $job"  # the verdict
    $key = Select-String -LiteralPath $job -Pattern "succeeded in|FAILED|Violation|Failure" | Select-Object -Last 3  # the lines that tell how it ended
    foreach ($m in $key) { Write-NightlyLog "  $($m.Line.Trim())" }  # copies them into the summary log
    $old = (Get-Date).AddDays(-14)  # logs older than this are deleted
    Get-ChildItem "logs\nightly\*.log" | Where-Object { $_.LastWriteTime -lt $old } | Remove-Item -Force  # keeps the folder small
    exit $code  # the scheduler shows this as the task's Last Run Result
}  # end of Invoke-Nightly
