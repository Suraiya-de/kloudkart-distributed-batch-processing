<#
Kloud Kart pipeline launcher for Windows.

Does exactly what the Makefile does, for a PC that has only Docker Desktop:
no make, no bash, no WSL distribution needed. Every job still runs inside the
provided containers with their pinned limits.

Run it through kk.cmd from a Command Prompt or PowerShell window opened in
this folder:

    kk help
    kk up
    kk generate
    kk migrate
    kk rebuild
    kk month 2026-03

Optional settings (same meaning as in the Makefile), set before a command:
    set KK_DATA=dev        (Command Prompt)   or   $env:KK_DATA = "dev"   (PowerShell)
    set KK_ENV=dev
    set KK_PROFILE=default
#>

$ErrorActionPreference = "Stop"
Set-Location -LiteralPath $PSScriptRoot

$Data = if ($env:KK_DATA) { $env:KK_DATA } else { "history" }
$KkEnv = if ($env:KK_ENV) { $env:KK_ENV } else { "prod" }
$SparkProfile = if ($env:KK_PROFILE) { $env:KK_PROFILE } else { "tuned" }

$Command = if ($args.Count -ge 1) { [string]$args[0] } else { "help" }
$Rest = @()
if ($args.Count -ge 2) { $Rest = @($args[1..($args.Count - 1)] | ForEach-Object { [string]$_ }) }

function Fail([string]$Message) {
    Write-Host "kk: $Message" -ForegroundColor Red
    exit 2
}

function Read-DotEnv {
    if (-not (Test-Path -LiteralPath ".env")) {
        Fail ".env not found. Copy resources\.env.example to .env in this folder and fill in COHORT and JUPYTER_TOKEN (see WINDOWS.md)."
    }
    $values = @{}
    foreach ($line in Get-Content -LiteralPath ".env") {
        if ($line -match '^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*?)\s*$') {
            $values[$Matches[1]] = $Matches[2].Trim('"').Trim("'")
        }
    }
    return $values
}

function Invoke-Compose([string[]]$ComposeArgs) {
    $base = @("compose", "-p", "kloudkart", "--project-directory", "resources",
              "-f", "resources/docker-compose.yml", "--env-file", ".env")
    & docker @base @ComposeArgs
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

# The jobs import the kloudkart package; ship it to Spark as a zip so the
# Python workers see exactly the code the driver runs. Built inside the
# container so the zip is identical to the one `make package` builds.
function Build-Package {
    New-Item -ItemType Directory -Force -Path "dist" | Out-Null
    Get-ChildItem -LiteralPath "kloudkart" -Recurse -Directory -Filter "__pycache__" |
        Remove-Item -Recurse -Force
    if (Test-Path -LiteralPath "dist\kloudkart.zip") { Remove-Item -LiteralPath "dist\kloudkart.zip" -Force }
    Invoke-Compose @("exec", "-T", "-w", "/home/jovyan/work", "spark",
                     "python", "-m", "zipfile", "-c", "dist/kloudkart.zip", "kloudkart")
}

function Invoke-Submit([string]$Script, [string[]]$ScriptArgs) {
    Build-Package
    $submit = @("exec", "-T",
                "-e", "KK_DATA_ROOT=/home/jovyan/data/$Data",
                "-e", "KK_ENV=$KkEnv",
                "spark", "spark-submit",
                "--driver-java-options", "-Dlog4j.configurationFile=/home/jovyan/work/conf/log4j2.properties",
                "--py-files", "/home/jovyan/work/dist/kloudkart.zip",
                "/home/jovyan/work/$Script")
    Invoke-Compose ($submit + $ScriptArgs)
}

function Get-Month([string]$Usage) {
    if ($Rest.Count -lt 1 -or $Rest[0] -notmatch '^\d{4}-\d{2}$') { Fail "usage: $Usage" }
    return $Rest[0]
}

function Get-Extra([int]$Skip) {
    if ($Rest.Count -le $Skip) { return @() }
    return @($Rest[$Skip..($Rest.Count - 1)])
}

if ($Command -eq "help") {
    Get-Content -LiteralPath $PSCommandPath -TotalCount 21 | Select-Object -Skip 1
    exit 0
}

$envFile = Read-DotEnv
if ($envFile["WORK_DIR"] -ne "..") {
    Fail "set WORK_DIR=.. in .env (it tells Docker where this folder is; found '$($envFile["WORK_DIR"])')."
}

switch ($Command) {
    "up" { Invoke-Compose @("up", "-d"); Invoke-Compose @("ps") }
    "down" { Invoke-Compose @("down") }
    "ps" { Invoke-Compose @("ps") }
    "shell" { Invoke-Compose @("exec", "spark", "bash") }
    "history-ui" {
        Invoke-Compose @("--profile", "history", "up", "-d", "spark-history")
        Write-Host "Spark history server: http://localhost:18080"
    }
    "generate-dev" {
        if (-not $envFile["COHORT"]) { Fail "COHORT is empty in .env." }
        Invoke-Compose @("exec", "-T", "spark", "python", "/home/jovyan/tools/generate_history.py",
                         "--cohort", $envFile["COHORT"], "--out", "/home/jovyan/data/dev", "--scale", "0.02")
    }
    "generate" {
        if (-not $envFile["COHORT"]) { Fail "COHORT is empty in .env." }
        Invoke-Compose @("exec", "-T", "spark", "python", "/home/jovyan/tools/generate_history.py",
                         "--cohort", $envFile["COHORT"], "--out", "/home/jovyan/data/history")
    }
    "package" { Build-Package }
    "rebuild" { Invoke-Submit "jobs/rebuild.py" (@("--profile", $SparkProfile) + (Get-Extra 0)) }
    "month" {
        $m = Get-Month "kk month YYYY-MM"
        Invoke-Submit "jobs/reprocess_month.py" (@("--month", $m, "--profile", $SparkProfile) + (Get-Extra 1))
    }
    "verify-month" {
        $m = Get-Month "kk verify-month YYYY-MM"
        Invoke-Submit "jobs/verify_month.py" (@("--month", $m, "--profile", $SparkProfile) + (Get-Extra 1))
    }
    "maintain" { Invoke-Submit "jobs/maintenance.py" (Get-Extra 0) }
    "migrate" { Invoke-Submit "jobs/migrate.py" (Get-Extra 0) }
    "profile" { Invoke-Submit "jobs/profile_sources.py" (Get-Extra 0) }
    "impact" { Invoke-Submit "jobs/impact.py" (Get-Extra 0) }
    "facts" { Invoke-Submit "jobs/facts_for_docs.py" (Get-Extra 0) }
    "status" { Invoke-Submit "jobs/status.py" (Get-Extra 0) }
    "reconcile" { Invoke-Submit "jobs/status.py" (@("--reconciliation") + (Get-Extra 0)) }
    "rollback" {
        # kk rollback <run_id>     or     kk rollback tag <tag-name>
        if ($Rest.Count -ge 2 -and $Rest[0] -eq "tag") {
            Invoke-Submit "jobs/rollback.py" (@("--tag", $Rest[1]) + (Get-Extra 2))
        } elseif ($Rest.Count -ge 1) {
            Invoke-Submit "jobs/rollback.py" (@("--to-run", $Rest[0]) + (Get-Extra 1))
        } else {
            Fail "usage: kk rollback <run_id>   or   kk rollback tag <tag-name>"
        }
    }
    "layout-experiments" { Invoke-Submit "bench/layout_experiments.py" (Get-Extra 0) }
    "skew-experiments" { Invoke-Submit "bench/skew_experiments.py" (Get-Extra 0) }
    "scale-test" { Invoke-Submit "bench/scale_test.py" (Get-Extra 0) }
    "test-deps" {
        Invoke-Compose @("exec", "-T", "spark", "pip", "install", "-q",
                         "--target", "/home/jovyan/work/.pylibs", "pytest==8.4.2")
    }
    "baseline-deps" {
        Invoke-Compose @("exec", "-T", "spark", "pip", "install", "-q",
                         "--target", "/home/jovyan/work/.pylibs", "duckdb==1.4.1")
    }
    "test" {
        Invoke-Compose @("exec", "-T", "-w", "/home/jovyan/work", "spark", "bash", "-c",
            'PYTHONPATH=/home/jovyan/work/.pylibs:$SPARK_HOME/python:$(ls $SPARK_HOME/python/lib/py4j-*.zip) python -m pytest -q -p no:cacheprovider tests')
    }
    default { Fail "unknown command '$Command'. Run: kk help" }
}
