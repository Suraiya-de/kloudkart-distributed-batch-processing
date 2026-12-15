# Basic helpers: print an error and stop, read the .env file, and run docker compose with the project's fixed options.

function Fail([string]$Message) {  # prints a red error message and ends the launcher with exit code 2
    Write-Host "kk: $Message" -ForegroundColor Red  # shows the message in red with the kk prefix
    exit 2  # stops the whole launcher with the "usage error" code
}  # end of Fail

function Read-DotEnv {  # reads KEY=VALUE pairs from .env into a hashtable
    if (-not (Test-Path -LiteralPath ".env")) {  # the .env file must exist
        Fail ".env not found. Copy resources\.env.example to .env in this folder and fill in COHORT and JUPYTER_TOKEN (see WINDOWS.md)."  # tells the user how to create it
    }  # end of the missing-file check
    $values = @{}  # the table of settings found so far
    foreach ($line in Get-Content -LiteralPath ".env") {  # looks at every line of the file
        if ($line -match '^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*?)\s*$') {  # keeps only lines shaped like NAME=value
            $values[$Matches[1]] = $Matches[2].Trim('"').Trim("'")  # stores the value with surrounding quotes removed
        }  # end of the line-shape check
    }  # end of the loop over lines
    return $values  # hands the settings table back to the caller
}  # end of Read-DotEnv

function Get-ComposeBase {  # the docker arguments every compose call starts with
    return @("compose", "-p", "kloudkart", "--project-directory", "resources",  # the compose command, project name and folder
             "-f", "resources/docker-compose.yml", "--env-file", ".env")  # the compose file and the env file
}  # end of Get-ComposeBase

function Invoke-ComposeSoft([string[]]$ComposeArgs, [switch]$Quiet) {  # runs docker compose with the fixed options and returns its exit code
    if ($Quiet) { & docker @(Get-ComposeBase) @ComposeArgs | Out-Null }  # -Quiet: the output is thrown away
    else { & docker @(Get-ComposeBase) @ComposeArgs | Out-Host }  # otherwise the output goes to the screen, not into the return value
    return $LASTEXITCODE  # hands docker's exit code back so a benchmark loop can carry on after a failure
}  # end of Invoke-ComposeSoft

function Invoke-ComposeToFile([string[]]$ComposeArgs, [string]$Log) {  # like Invoke-ComposeSoft, but all output goes to a log file
    $path = Join-Path (Get-Location).Path $Log  # Start-Process needs an absolute path for its redirects
    $redirect = @{ RedirectStandardOutput = $path; RedirectStandardError = "$path.err" }  # stdout and stderr go to separate files, so PowerShell never sees stderr as errors
    $p = Start-Process -FilePath "docker" -ArgumentList ((Get-ComposeBase) + $ComposeArgs) -NoNewWindow -PassThru @redirect  # starts docker and keeps the process object
    $null = $p.Handle  # touching the handle makes PowerShell 5.1 keep the exit code
    $p.WaitForExit()  # waits for the job to finish
    if (Test-Path -LiteralPath "$path.err") { Get-Content -LiteralPath "$path.err" | Add-Content -LiteralPath $path; Remove-Item -LiteralPath "$path.err" }  # joins stderr onto the log
    return $p.ExitCode  # the job's exit code
}  # end of Invoke-ComposeToFile

function Invoke-Compose([string[]]$ComposeArgs) {  # like Invoke-ComposeSoft, but a failure ends the launcher
    $code = Invoke-ComposeSoft $ComposeArgs  # runs the command and keeps its exit code
    if ($code -ne 0) { exit $code }  # stops the launcher with docker's own exit code if it failed
}  # end of Invoke-Compose
