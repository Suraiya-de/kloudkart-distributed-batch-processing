# kk generate-scales: extra copies of the same cohort at other scales (same cohort and scale give the same bytes).

# .SYNOPSIS
# Creates one smaller copy of the raw data per scale given (for example 0.01), skipping copies that already exist.
function Invoke-GenerateScales([string[]]$Scales) {  # makes one copy per scale given, e.g. 0.01 0.03 0.05 0.1
    if ($Scales.Count -eq 0) { Fail "usage: kk generate-scales 0.01 0.03 0.05 0.1" }  # at least one scale is needed
    foreach ($sc in $Scales) {  # one generated copy per scale
        if ($sc -notmatch '^\d*\.?\d+$') { Fail "scale must be a number like 0.05, got '$sc'" }  # keeps the shell command safe
        Write-Host "=== scale $sc"  # announces the scale
        $dir = "/home/jovyan/data/scale_$sc"  # where this copy lives inside the container
        $gen = "python /home/jovyan/tools/generate_history.py --cohort `$COHORT --out $dir --scale $sc"  # the generator call; COHORT is read inside the container
        Invoke-Compose @("exec", "-T", "spark", "bash", "-c", "test -d $dir || $gen")  # generates only if the folder does not exist yet
    }  # end of the loop over scales
}  # end of Invoke-GenerateScales
