@echo off
title Quotex signals
cd /d "%~dp0"
set PIP_OPTS=--disable-pip-version-check --timeout 120 --retries 15
set LOCALZIP=

echo ============================================================
echo   Quotex signals for the M15 Sniper page
echo ============================================================
echo.

python --version >nul 2>&1
if errorlevel 1 goto NOPYTHON

python -c "import sys; sys.exit(0 if sys.version_info >= (3, 12) else 1)" >nul 2>&1
if errorlevel 1 goto OLDPYTHON

rem --- look for a pyquotex zip sitting in this folder ---
for %%f in (pyquotex*.zip master.zip) do if exist "%%f" if not defined LOCALZIP set LOCALZIP=%%f

echo [1/4] Installing the small helper packages ...
python -m pip install requests curl_cffi beautifulsoup4 fake-useragent certifi %PIP_OPTS%
if errorlevel 1 goto DEPSFAIL

echo [2/4] Putting the Quotex library in place ...
if exist "pyquotex\__init__.py" goto QXREADY
if not defined LOCALZIP goto QXNET

echo       unpacking %LOCALZIP% ...
powershell -NoProfile -ExecutionPolicy Bypass -Command "Expand-Archive -Force -Path '%LOCALZIP%' -DestinationPath '.'"

:QXCOPY
for /d %%d in (pyquotex-*) do if exist "%%d\pyquotex\__init__.py" if not exist "pyquotex\__init__.py" xcopy /E /I /Y "%%d\pyquotex" "pyquotex" >nul
if not exist "pyquotex\__init__.py" goto QXFAIL
goto QXREADY

:QXNET
echo       no zip in this folder, downloading the library ...
python -m pip install hatchling trove-classifiers %PIP_OPTS%
python -m pip install --no-build-isolation "https://github.com/cleitonleonel/pyquotex/archive/refs/heads/master.zip" %PIP_OPTS%
if errorlevel 1 goto QXFAIL

:QXREADY
echo [3/4] Checking the install ...
python -c "import requests, pyquotex" >nul 2>&1
if errorlevel 1 goto QXFAIL

echo [4/4] Starting the signal engine ...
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

:DEPSFAIL
echo.
echo Could not install the helper packages (requests, curl_cffi, beautifulsoup4,
echo fake-useragent, certifi). The connection to pypi.org is slow.
echo Run this bat again in a minute. If it keeps failing, run this line yourself:
echo    python -m pip install requests curl_cffi beautifulsoup4 fake-useragent certifi %PIP_OPTS%
echo.
pause >nul
exit /b 1

:QXFAIL
echo.
echo Could not set up the Quotex library.
echo.
echo Do this, it always works:
echo   1. Download in your browser:
echo      https://github.com/cleitonleonel/pyquotex/archive/refs/heads/master.zip
echo   2. Put the file in THIS folder (do not unzip it)
echo   3. Double-click this bat again
echo.
pause >nul
exit /b 1
