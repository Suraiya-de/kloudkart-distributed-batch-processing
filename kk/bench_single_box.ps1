# Chooses the container for the DuckDB run: "laptop" is the 2 CPU / 2 GB pandas service, anything else the 4 CPU / 6 GB Spark one.

# .SYNOPSIS
# Returns the memory cap, thread count and docker arguments for starting bash in the laptop or the spark box.
function Get-SingleBox([string]$Box) {  # returns the memory cap, thread count and docker arguments that start a bash in that box
    $mem = $env:KK_DUCKDB_MEM  # the optional override for DuckDB's memory cap
    if ($Box -eq "laptop") {  # the 2 CPU / 2 GB container
        if (-not $mem) { $mem = "1500MB" }  # default cap that leaves room for reader buffers
        $run = @("--profile", "baseline", "run", "--rm", "-T", "--entrypoint", "bash", "pandas", "-c")  # a fresh pandas container running bash -c
        return @{ Mem = $mem; Threads = 2; Run = $run }  # small box: two threads
    }  # end of the laptop branch
    if (-not $mem) { $mem = "5GB" }  # default cap for the larger box
    $run = @("exec", "-T", "-w", "/home/jovyan/work", "spark", "bash", "-c")  # the running Spark container running bash -c
    return @{ Mem = $mem; Threads = 4; Run = $run }  # big box: four threads
}  # end of Get-SingleBox
