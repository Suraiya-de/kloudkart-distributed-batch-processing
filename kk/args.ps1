# Argument helpers: read a YYYY-MM month from the command line and collect the extra arguments to pass to a job.

function Get-Month([string]$Usage) {  # returns the first argument if it looks like YYYY-MM, otherwise stops with usage
    if ($Rest.Count -lt 1 -or $Rest[0] -notmatch '^\d{4}-\d{2}$') { Fail "usage: $Usage" }  # missing or malformed month
    return $Rest[0]  # hands back the validated month text
}  # end of Get-Month

function Get-Extra([int]$Skip) {  # returns the arguments after the first $Skip ones
    if ($Rest.Count -le $Skip) { return @() }  # nothing left over: an empty list
    return @($Rest[$Skip..($Rest.Count - 1)])  # everything from position $Skip to the end
}  # end of Get-Extra
