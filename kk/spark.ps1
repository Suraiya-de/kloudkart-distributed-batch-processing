# Spark helpers: zip the kloudkart package inside the container and submit a job script with spark-submit.

# The jobs import the kloudkart package; ship it to Spark as a zip so the
# Python workers see exactly the code the driver runs. Built inside the
# container so the zip is built by the same Python that runs the jobs.
# .SYNOPSIS
# Recreates dist/kloudkart.zip from the kloudkart folder so every Spark worker runs the same code.
function Build-Package {  # recreates dist/kloudkart.zip from the kloudkart folder
    New-Item -ItemType Directory -Force -Path "dist" | Out-Null  # makes sure the dist folder exists, hiding the output
    Get-ChildItem -LiteralPath "kloudkart" -Recurse -Directory -Filter "__pycache__" |  # finds every compiled-cache folder
        Remove-Item -Recurse -Force  # deletes them so they do not end up in the zip
    if (Test-Path -LiteralPath "dist\kloudkart.zip") { Remove-Item -LiteralPath "dist\kloudkart.zip" -Force }  # removes the old zip
    Invoke-Compose @("exec", "-T", "-w", "/home/jovyan/work", "spark",  # runs in the work folder of the Spark container
                     "python", "-m", "zipfile", "-c", "dist/kloudkart.zip", "kloudkart")  # zips the package with Python's zipfile
}  # end of Build-Package

# .SYNOPSIS
# Returns the docker compose arguments that run one job script with spark-submit and the zipped package.
function Get-SubmitArgs([string]$Script, [string[]]$ScriptArgs) {  # the docker compose arguments that submit one job script
    $submit = @("exec", "-T",  # runs a non-interactive command in the container
                "-e", "KK_DATA_ROOT=/home/jovyan/data/$Data",  # tells the job which dataset folder to read
                "-e", "KK_ENV=$KkEnv",  # tells the job which table namespace to use
                "spark", "spark-submit",  # the container and the program to run
                "--driver-java-options", "-Dlog4j.configurationFile=/home/jovyan/work/conf/log4j2.properties",  # logging settings
                "--py-files", "/home/jovyan/work/dist/kloudkart.zip",  # ships the zipped package to the workers
                "/home/jovyan/work/$Script")  # the job script to run
    return ($submit + $ScriptArgs)  # the job's own arguments go last
}  # end of Get-SubmitArgs

# .SYNOPSIS
# Rebuilds the package zip and then submits one job script to Spark, ending the launcher if the job fails.
function Invoke-Submit([string]$Script, [string[]]$ScriptArgs) {  # packages the code, then submits one job script
    Build-Package  # makes sure the zip is fresh
    Invoke-Compose (Get-SubmitArgs $Script $ScriptArgs)  # runs it; a failure ends the launcher
}  # end of Invoke-Submit
