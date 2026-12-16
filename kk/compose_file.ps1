# Runs docker compose with all output written to a log file (used by the nightly run and the tuning ladder).

# .SYNOPSIS
# Runs docker compose like Invoke-ComposeSoft but writes all output to a log file, and returns the exit code.
function Invoke-ComposeToFile([string[]]$ComposeArgs, [string]$Log) {  # like Invoke-ComposeSoft, but all output goes to a log file
    $path = Join-Path (Get-Location).Path $Log  # Start-Process needs an absolute path for its redirects
    $redirect = @{ RedirectStandardOutput = $path; RedirectStandardError = "$path.err" }  # stdout and stderr go to separate files, so PowerShell never sees stderr as errors
    $p = Start-Process -FilePath "docker" -ArgumentList ((Get-ComposeBase) + $ComposeArgs) -NoNewWindow -PassThru @redirect  # starts docker and keeps the process object
    $null = $p.Handle  # touching the handle makes PowerShell 5.1 keep the exit code
    $p.WaitForExit()  # waits for the job to finish
    if (Test-Path -LiteralPath "$path.err") { Get-Content -LiteralPath "$path.err" | Add-Content -LiteralPath $path; Remove-Item -LiteralPath "$path.err" }  # joins stderr onto the log
    return $p.ExitCode  # the job's exit code
}  # end of Invoke-ComposeToFile
