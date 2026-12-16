# Finds the command group that knows the typed command and runs it; reports an unknown command otherwise.

# .SYNOPSIS
# Offers the typed command to each command group in turn and reports an unknown command if none handles it.
function Invoke-KkDispatch {  # called once from kk.ps1 after the start-up checks
    $script:Handled = $false  # becomes true once one of the groups has run the command
    foreach ($group in @("Invoke-KkInfra", "Invoke-KkJobs", "Invoke-KkAdmin", "Invoke-KkTest", "Invoke-KkBench", "Invoke-KkSched")) {  # the command groups, in order
        & $group  # runs the group, which runs the command only if it recognises it
        if ($script:Handled) { break }  # stops looking once a group has handled the command
    }  # end of the loop over groups
    if (-not $script:Handled) { Fail "unknown command '$Command'. Run: kk help" }  # nobody knew the command
}  # end of Invoke-KkDispatch
