@echo off
rem Windows launcher: runs kk.ps1 with the PowerShell built into Windows.
rem Usage: kk help
rem echo off: stop the batch file from printing each command as it runs
rem the powershell line below starts kk.ps1 (in the same folder as this file, %~dp0) and passes on every argument (%*)
rem -NoProfile skips the user's PowerShell profile; -ExecutionPolicy Bypass lets the unsigned script run
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0kk.ps1" %*
rem exit with the same exit code PowerShell returned, so callers can tell success from failure
exit /b %ERRORLEVEL%
