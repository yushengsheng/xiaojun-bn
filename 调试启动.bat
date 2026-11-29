@echo off
setlocal DisableDelayedExpansion
chcp 65001 >nul
set "PYTHONUTF8=1"
set "PYTHONIOENCODING=utf-8"
cd /d "%~dp0"
set "LAUNCH_RESULT=%TEMP%\xiaojun-python-%RANDOM%-%RANDOM%.tmp"
cscript //nologo "%~dp0launch_hidden.vbs" --resolve "%LAUNCH_RESULT%"
set "LAUNCH_EXIT=%errorlevel%"
set "LAUNCH_PYTHON="
if exist "%LAUNCH_RESULT%" (
    set /p "LAUNCH_PYTHON="<"%LAUNCH_RESULT%"
    del /q "%LAUNCH_RESULT%" >nul 2>nul
)
if not "%LAUNCH_EXIT%"=="0" goto finished
if not defined LAUNCH_PYTHON (
    echo [ERROR] The Python runtime could not be resolved.
    set "LAUNCH_EXIT=1"
    goto finished
)
"%LAUNCH_PYTHON%" -I -S -X utf8 "%~dp0tools\windows_launcher.py" --debug
set "LAUNCH_EXIT=%errorlevel%"

:finished
if not "%LAUNCH_EXIT%"=="0" (
    echo.
    echo [ERROR] Startup failed. See the diagnostics above.
    pause
)
exit /b %LAUNCH_EXIT%
