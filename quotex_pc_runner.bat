@echo off
title Quotex signals
cd /d "%~dp0"
set PIP_OPTS=--disable-pip-version-check --timeout 180 --retries 30
set LOCALZIP=

echo ============================================================
echo   Quotex signals for the M15 Sniper page
echo ============================================================
echo.

python --version >nul 2>&1
if errorlevel 1 goto NOPYTHON

python -c "import sys; sys.exit(0 if sys.version_info >= (3, 12) else 1)" >nul 2>&1
if errorlevel 1 goto OLDPYTHON

for %%f in (pyquotex*.zip master.zip) do if exist "%%f" if not defined LOCALZIP set LOCALZIP=%%f

echo [1/4] Installing the helper packages ...
if exist "pc_wheels\*.whl" goto QXOFFLINE
echo       no local wheels found, using the internet ...
python -m pip install --only-binary=:all: requests curl_cffi beautifulsoup4 fake-useragent certifi %PIP_OPTS%
if errorlevel 1 goto DEPSFAIL
goto QXDEPSOK

:QXOFFLINE
echo       installing from the pc_wheels folder (no internet needed) ...
python -m pip install --no-index --find-links=pc_wheels requests curl_cffi beautifulsoup4 fake-useragent certifi %PIP_OPTS%
if errorlevel 1 goto DEPSFAIL

:QXDEPSOK
echo [2/4] Putting the Quotex library in place ...
if exist "pyquotex\__init__.py" goto QXREADY
if exist "pc_lib\pyquotex\__init__.py" goto QXCOPYLOCAL
if not defined LOCALZIP goto QXNET

echo       unpacking %LOCALZIP% ...
powershell -NoProfile -ExecutionPolicy Bypass -Command "Expand-Archive -Force -Path '%LOCALZIP%' -DestinationPath '.'"

:QXCOPY
for /d %%d in (pyquotex-*) do if exist "%%d\pyquotex\__init__.py" if not exist "pyquotex\__init__.py" xcopy /E /I /Y "%%d\pyquotex" "pyquotex" >nul
if not exist "pyquotex\__init__.py" goto QXFAIL
goto QXREADY

:QXCOPYLOCAL
echo       copying the bundled library next to the runner ...
xcopy /E /I /Y "pc_lib\pyquotex" "pyquotex" >nul
if not exist "pyquotex\__init__.py" goto QXFAIL
goto QXREADY

:QXNET
echo       no library in this folder, downloading it ...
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
echo Could not install the helper packages.
echo.
echo If this is a laptop on a weak connection, copy the whole folder again
echo (the pc_wheels folder must sit next to this file) and run it again.
echo.
echo Or run this line yourself in this folder:
echo    python -m pip install --no-index --find-links=pc_wheels requests curl_cffi beautifulsoup4 fake-useragent certifi
echo.
pause >nul
exit /b 1

:QXFAIL
echo.
echo Could not set up the Quotex library.
echo.
echo The folder "pc_lib" must sit next to this file. If it is missing,
echo download the project zip again and unpack it fresh:
echo    https://github.com/aaliinser/m15-sniper-web/archive/refs/heads/main.zip
echo.
pause >nul
exit /b 1
