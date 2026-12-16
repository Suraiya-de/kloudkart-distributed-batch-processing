# Log helper for the nightly run: every message goes to the screen and to the night's log file.

# .SYNOPSIS
# Prints one timestamped line and appends it to the current nightly log file.
function Write-NightlyLog([string]$Message) {  # prints one timestamped line and appends it to the log file
    $line = "{0:yyyy-MM-dd HH:mm:ss}  {1}" -f (Get-Date), $Message  # time first, then the message
    Write-Host $line  # shows it when someone runs the command by hand
    Add-Content -LiteralPath $script:NightlyLog -Value $line  # keeps it for the morning after
}  # end of Write-NightlyLog
