# Start-up checks: print the help text when asked, then require a usable .env file with WORK_DIR set to "..".

# .SYNOPSIS
# Runs once before any command: prints the help text, or checks that .env exists and has the settings needed.
function Invoke-KkStartup {  # called once from kk.ps1 before any command runs (exit must happen in a function, not a dot-sourced script)
    if ($Command -eq "help") {  # the help command needs neither Docker nor .env
        Get-Content -LiteralPath $KkScript -TotalCount 21 | Select-Object -Skip 1  # prints the usage block at the top of kk.ps1
        exit 0  # leaves successfully after printing the help
    }  # end of the help branch
    $script:envFile = Read-DotEnv  # loads the settings from .env (stops with a hint if it is missing)
    if ($script:envFile["WORK_DIR"] -ne "..") {  # WORK_DIR must point one level up so Docker finds this folder
        Fail "set WORK_DIR=.. in .env (it tells Docker where this folder is; found '$($script:envFile["WORK_DIR"])')."  # explains the fix
    }  # end of the WORK_DIR check
}  # end of Invoke-KkStartup
