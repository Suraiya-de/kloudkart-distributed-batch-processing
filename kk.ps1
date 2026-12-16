<#
Kloud Kart pipeline launcher for Windows.

Runs the project's commands on a PC that has only Docker Desktop: no WSL
distribution or extra tools needed. Every job runs inside the provided
containers with their pinned limits.

Run it through kk.cmd from a Command Prompt or PowerShell window opened in
this folder:

    kk help
    kk up
    kk generate
    kk migrate
    kk rebuild
    kk month 2026-03

Optional settings, set before a command:
    set KK_DATA=dev        (Command Prompt)   or   $env:KK_DATA = "dev"   (PowerShell)
    set KK_ENV=dev
    set KK_PROFILE=default
#>

$ErrorActionPreference = "Stop"  # any unhandled error stops the launcher instead of carrying on
Set-Location -LiteralPath $PSScriptRoot  # works from the project folder no matter where it was started
$KkScript = $PSCommandPath  # remembers this file's path so the help command can print the usage block above

. "$PSScriptRoot\kk\settings.ps1"  # KK_DATA, KK_ENV and KK_PROFILE with their defaults

$Command = if ($args.Count -ge 1) { [string]$args[0] } else { "help" }  # the first word typed is the command, help if none
$Rest = @()  # the words after the command (stays empty when there are none)
if ($args.Count -ge 2) { $Rest = @($args[1..($args.Count - 1)] | ForEach-Object { [string]$_ }) }  # keeps the rest as plain strings

. "$PSScriptRoot\kk\core.ps1"  # Fail, Read-DotEnv and Invoke-Compose
. "$PSScriptRoot\kk\compose_file.ps1"  # Invoke-ComposeToFile: compose with output written to a log file
. "$PSScriptRoot\kk\spark.ps1"  # Build-Package and Invoke-Submit
. "$PSScriptRoot\kk\args.ps1"  # Get-Month and Get-Extra
. "$PSScriptRoot\kk\startup.ps1"  # Invoke-KkStartup: help text, then the .env checks
. "$PSScriptRoot\kk\cmd_infra.ps1"  # containers and data generation commands
. "$PSScriptRoot\kk\cmd_jobs.ps1"  # package, rebuild, month, verify-month and rollback commands
. "$PSScriptRoot\kk\cmd_admin.ps1"  # maintenance, reports and benchmark commands
. "$PSScriptRoot\kk\cmd_test.ps1"  # dependency install and unit-test commands
. "$PSScriptRoot\kk\bench.ps1"  # the benchmark parts, then cmd_bench.ps1 below uses them
. "$PSScriptRoot\kk\cmd_bench.ps1"  # benchmark commands: generate-scales, pandas-baseline, single-machine, tuning-ladder
. "$PSScriptRoot\kk\cmd_sched.ps1"  # nightly rebuild: nightly, schedule-install, schedule-status, schedule-run, schedule-remove
. "$PSScriptRoot\kk\dispatch.ps1"  # Invoke-KkDispatch: finds the group that runs the typed command
Invoke-KkStartup  # prints help or checks .env (may end the launcher)
Invoke-KkDispatch  # runs the typed command or reports it as unknown
