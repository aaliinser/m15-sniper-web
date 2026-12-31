@echo off
title Quotex signals
cd /d "%~dp0"

echo ============================================================
echo   Quotex signals for the M15 Sniper page
echo ============================================================
echo.

python --version >nul 2>&1
if errorlevel 1 goto NOPYTHON

python -c "import sys; sys.exit(0 if sys.version_info >= (3, 12) else 1)" >nul 2>&1
if errorlevel 1 goto OLDPYTHON

python -m pip install --quiet --disable-pip-version-check pyquotex requests
if errorlevel 1 goto PIPFAIL

python quotex_pc_runner.py
echo.
echo The runner stopped. Press any key to close.
pause >nul
exit /b 0

:NOPYTHON
echo Python is not installed on this PC.
echo.
echo Install it once from https://www.python.org/downloads/
echo IMPORTANT: on the first install screen tick "Add python.exe to PATH".
echo Then double-click this file again.
echo.
pause >nul
exit /b 1

:OLDPYTHON
echo Your Python is older than 3.12.
echo.
echo Install Python 3.12 or newer from https://www.python.org/downloads/
echo and double-click this file again.
echo.
pause >nul
exit /b 1

:PIPFAIL
echo Could not install the two small packages (pyquotex, requests).
echo Check the internet connection and run this file again.
echo.
pause >nul
exit /b 1
