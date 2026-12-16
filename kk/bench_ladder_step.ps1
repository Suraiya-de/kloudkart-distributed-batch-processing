# One rung of the tuning ladder: a full rebuild with a given profile, logged, timed, recorded, then a stage report.

# .SYNOPSIS
# Runs one full rebuild with the given Spark profile and extra options, logs and times it, then writes a stage report.
function Invoke-LadderStep([string]$Step, [string]$SparkProf, [string[]]$Extra) {  # step name, Spark profile, extra rebuild arguments
    Write-Host "=== $Step (profile=$SparkProf $Extra)"  # announces the step
    $t0 = Get-Date  # start time
    $submit = Get-SubmitArgs "jobs/rebuild.py" (@("--profile", $SparkProf) + $Extra)  # the rebuild job in the bench environment
    $code = Invoke-ComposeToFile $submit "evidence\logs\tuning_$Step.log"  # runs it, everything goes to the step's log
    $wall = [int][math]::Floor(((Get-Date) - $t0).TotalSeconds)  # wall-clock seconds, whole numbers
    $rec = Get-ChildItem "evidence\runs\bench\*.json" | Sort-Object LastWriteTime -Descending | Select-Object -First 1  # newest run record
    $app = if ($rec) { (Get-Content -Raw -LiteralPath $rec.FullName | ConvertFrom-Json).spark_app_id } else { "" }  # its Spark application id
    $row = [ordered]@{ step = $Step; data = $Data; profile = $SparkProf; args = ($Extra -join " "); exit = $code; wall_s = $wall; app = $app }  # the result row
    $line = $row | ConvertTo-Json -Compress  # as one JSON line
    Write-Host $line  # prints it
    [IO.File]::AppendAllText((Join-Path (Get-Location).Path "evidence\tuning\ladder.jsonl"), "$line`n")  # appends it to the results file (LF endings)
    if ($app) {  # a stage report needs the application id
        $env1 = "KK_HISTORY_API=http://spark-history:18080/api/v1"  # the history server as seen from the Spark container
        $rep = @("exec", "-T", "-w", "/home/jovyan/work", "-e", $env1, "spark", "python", "bench/stage_report.py", $app, "--label", "tuning-$Step")  # the report command
        $null = Invoke-ComposeSoft $rep -Quiet  # best effort and silent; it needs kk history-ui running
    }  # end of the stage report
}  # end of Invoke-LadderStep
