@echo off
rem Windows launcher: runs kk.ps1 with the PowerShell built into Windows.
rem Usage: kk help
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0kk.ps1" %*
exit /b %ERRORLEVEL%
