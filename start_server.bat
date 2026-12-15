@echo off
setlocal EnableExtensions
title MeetNote Server
rem ---------------------------------------------------------------
rem  MeetNote - start server (double-click to run)
rem  First run: creates .venv, installs requirements, makes HTTPS cert
rem  Reinstall packages:  start_server.bat --update
rem ---------------------------------------------------------------

cd /d "%~dp0"
set "PYTHONUTF8=1"
set "PYTHONIOENCODING=utf-8"

rem --- 1) find Python ------------------------------------------------
set "PY="
where py >nul 2>&1 && set "PY=py -3"
if not defined PY (
    where python >nul 2>&1 && set "PY=python"
)

rem --- 2) virtual environment (.venv, or old venv\) -----------------
set "VENV=.venv"
if not exist "%VENV%\Scripts\python.exe" if exist "venv\Scripts\python.exe" set "VENV=venv"

set "NEED_INSTALL=0"
if /i "%~1"=="--update" set "NEED_INSTALL=1"

if not exist "%VENV%\Scripts\python.exe" (
    if not defined PY (
        echo.
        echo  [ERROR] Python not found. Install Python 3.11/3.12 from https://www.python.org/downloads/
        echo          and tick "Add python.exe to PATH", then run this file again.
        echo.
        pause
        exit /b 1
    )
    echo  Creating virtual environment in %VENV% ...
    %PY% -m venv "%VENV%"
    if errorlevel 1 (
        echo  [ERROR] Could not create virtual environment.
        pause
        exit /b 1
    )
    set "NEED_INSTALL=1"
)

set "VPY=%CD%\%VENV%\Scripts\python.exe"

if "%NEED_INSTALL%"=="1" (
    echo  Installing packages from requirements.txt ... this can take a few minutes
    "%VPY%" -m pip install --upgrade pip
    "%VPY%" -m pip install -r requirements.txt
    if errorlevel 1 (
        echo.
        echo  [ERROR] pip install failed - see messages above.
        pause
        exit /b 1
    )
)

rem --- 3) .env -------------------------------------------------------
if not exist ".env" (
    if exist ".env.example" (
        copy /y ".env.example" ".env" >nul
        echo.
        echo  [NOTE] Created .env from .env.example - opening it in Notepad.
        echo         Set LLM_PROVIDER and your API key, save, then close Notepad.
        start /wait notepad ".env"
    ) else (
        echo  [NOTE] No .env file found - running with default settings.
    )
)

rem --- 4) HTTPS certificate (needed for microphone from other PCs) --
if not exist "cert.pem" (
    echo  Creating HTTPS certificate ...
    "%VPY%" main.py --make-cert
) else if not exist "key.pem" (
    echo  Creating HTTPS certificate ...
    "%VPY%" main.py --make-cert
)

rem --- 5) ffmpeg check (warning only) -------------------------------
where ffmpeg >nul 2>&1 || echo  [WARN] ffmpeg not in PATH - install: winget install --id Gyan.FFmpeg -e  ^(or set FFMPEG_PATH in .env^)

rem --- 6) run --------------------------------------------------------
echo.
echo  Starting MeetNote ... (close this window or press Ctrl+C to stop)
"%VPY%" main.py
set "RC=%ERRORLEVEL%"

echo.
echo  Server stopped (exit code %RC%).
pause
exit /b %RC%
