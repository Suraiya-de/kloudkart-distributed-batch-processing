# Commands that manage the containers and the data files: up, down, ps, shell, history-ui, generate-dev, generate.

# .SYNOPSIS
# Runs the typed command if it is an infrastructure command (up, down, ps, shell, generate...) and marks it handled.
function Invoke-KkInfra {  # runs the command if it is one of this group, and marks it as handled
    switch ($Command) {  # picks the branch that matches the typed command
        "up" { Invoke-Compose @("up", "-d"); Invoke-Compose @("ps"); $script:Handled = $true }  # start containers, then list them
        "down" { Invoke-Compose @("down"); $script:Handled = $true }  # stop and remove the containers
        "ps" { Invoke-Compose @("ps"); $script:Handled = $true }  # list the containers
        "shell" { Invoke-Compose @("exec", "spark", "bash"); $script:Handled = $true }  # open bash inside the Spark container
        "history-ui" {  # start the Spark history server
            Invoke-Compose @("--profile", "history", "up", "-d", "spark-history")  # starts the history server profile
            Write-Host "Spark history server: http://localhost:18080"  # tells the user where to look
            $script:Handled = $true  # marks the command as handled
        }  # end of history-ui
        "generate-dev" {  # write the 2 % development copy
            if (-not $script:envFile["COHORT"]) { Fail "COHORT is empty in .env." }  # the generator needs a cohort
            Invoke-Compose @("exec", "-T", "spark", "python", "/home/jovyan/tools/generate_history.py",  # runs the generator
                             "--cohort", $script:envFile["COHORT"], "--out", "/home/jovyan/data/dev", "--scale", "0.02")  # small dev copy
            $script:Handled = $true  # marks the command as handled
        }  # end of generate-dev
        "generate" {  # write the full two-year history
            if (-not $script:envFile["COHORT"]) { Fail "COHORT is empty in .env." }  # the generator needs a cohort
            Invoke-Compose @("exec", "-T", "spark", "python", "/home/jovyan/tools/generate_history.py",  # runs the generator
                             "--cohort", $script:envFile["COHORT"], "--out", "/home/jovyan/data/history")  # full history output
            $script:Handled = $true  # marks the command as handled
        }  # end of generate
    }  # end of the switch
}  # end of Invoke-KkInfra
