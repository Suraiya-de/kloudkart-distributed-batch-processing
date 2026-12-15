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

function Invoke-Compose([string[]]$ComposeArgs) {  # runs docker compose with the project name, folder, file and env file
    $base = @("compose", "-p", "kloudkart", "--project-directory", "resources",  # the compose command, project name and folder
              "-f", "resources/docker-compose.yml", "--env-file", ".env")  # the compose file and the env file
    & docker @base @ComposeArgs  # runs docker with the fixed options followed by the caller's arguments
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }  # stops the launcher with docker's own exit code if it failed
}  # end of Invoke-Compose
