# Pre-flight checks for the nightly run: 0 means it is safe to start, anything else is the exit code to stop with.
# Exit codes: 3 = a notebook kernel is running (it could starve Spark of memory), 4 = Docker or the Spark container is not usable.

# .SYNOPSIS
# Checks Docker and the Spark container (and, unless Force is set, that no notebook is running); returns 0, 3 or 4.
function Test-NightlyReady([bool]$Force) {  # $Force skips the notebook check
    cmd /c "docker info >nul 2>&1"  # asks Docker for its status, hiding the output
    if ($LASTEXITCODE -ne 0) { Write-NightlyLog "Docker Desktop is not running; nothing was started."; return 4 }  # no engine, no run
    $up = Invoke-ComposeSoft @("up", "-d", "--wait", "spark") -Quiet  # starts the Spark container if needed and waits until it is healthy
    if ($up -ne 0) { Write-NightlyLog "The Spark container could not be started (docker compose exit $up)."; return 4 }  # report and stop
    $k = Invoke-ComposeSoft @("exec", "-T", "spark", "pgrep", "-f", "ipykernel_launcher") -Quiet  # exit 0 means a notebook kernel is alive
    if ($k -eq 0 -and -not $Force) {  # an open notebook can hold Spark memory; a run next to it can be OOM-killed
        Write-NightlyLog "A notebook kernel is running in the Spark container; skipped. Close the notebooks or use: kk nightly --force"  # tells what to do
        return 3  # skipped, not failed
    }  # end of the notebook check
    return 0  # all clear
}  # end of Test-NightlyReady
