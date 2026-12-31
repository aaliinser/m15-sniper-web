@echo off
title Quotex signals
cd /d "%~dp0"
set PIP_OPTS=--disable-pip-version-check --timeout 120 --retries 10

echo ============================================================
echo   Quotex signals for the M15 Sniper page
echo ============================================================
echo.

python --version >nul 2>&1
if errorlevel 1 goto NOPYTHON

python -c "import sys; sys.exit(0 if sys.version_info >= (3, 12) else 1)" >nul 2>&1
if errorlevel 1 goto OLDPYTHON

echo [1/4] Updating pip ...
python -m pip install --upgrade pip %PIP_OPTS%
if errorlevel 1 goto PIPFAIL

echo [2/4] Installing requests ...
python -m pip install requests %PIP_OPTS%
if errorlevel 1 goto DEPSFAIL

echo [3/4] Installing the Quotex library ...
python -m pip install "https://github.com/cleitonleonel/pyquotex/archive/refs/heads/master.zip" %PIP_OPTS%
if errorlevel 1 goto QXFAIL

echo [4/4] Checking the install ...
python -c "import requests, pyquotex" >nul 2>&1
if errorlevel 1 goto QXFAIL

echo.
echo Everything installed. Starting the signal engine.
echo.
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
echo.
echo Could not update pip. Check the internet connection and run this file again.
echo.
pause >nul
exit /b 1

:DEPSFAIL
echo.
echo Could not install "requests". The connection to pypi.org may be slow.
echo Try again in a minute, or run this line yourself in the same folder:
echo    python -m pip install requests %PIP_OPTS%
echo.
pause >nul
exit /b 1

:QXFAIL
echo.
echo Could not install the Quotex library.
echo.
echo Try this line yourself in the same folder (copy and paste it):
echo    python -m pip install "https://github.com/cleitonleonel/pyquotex/archive/refs/heads/master.zip" %PIP_OPTS%
echo.
echo If it still fails, download this file in the browser:
echo    https://github.com/cleitonleonel/pyquotex/archive/refs/heads/master.zip
echo put it in this folder, and run:
echo    python -m pip install pyquotex-master.zip
echo.
pause >nul
exit /b 1
