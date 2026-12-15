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
rem Prefer Python 3.12 / 3.11: faster-whisper (onnxruntime) may not support the newest Python yet.
set "PY="
py -3.12 -c "import sys" >nul 2>&1 && set "PY=py -3.12"
if not defined PY py -3.11 -c "import sys" >nul 2>&1 && set "PY=py -3.11"
if not defined PY (
    where py >nul 2>&1 && set "PY=py -3"
)
if not defined PY (
    where python >nul 2>&1 && set "PY=python"
)

rem --- 2) virtual environment (.venv, or old venv\) -----------------
set "VENV=.venv"
if not exist "%VENV%\Scripts\python.exe" if exist "venv\Scripts\python.exe" set "VENV=venv"

set "NEED_INSTALL=0"
if /i "%~1"=="--update" set "NEED_INSTALL=1"

rem A venv copied from another PC points to that PC's Python and cannot run.
rem If it is broken, delete it so a fresh one is created below.
if exist "%VENV%\Scripts\python.exe" (
    "%VENV%\Scripts\python.exe" -c "import sys" >nul 2>&1
    if errorlevel 1 (
        echo  [NOTE] %VENV% was made on another PC and cannot run here - recreating it ...
        rmdir /s /q "%VENV%"
        set "VENV=.venv"
    )
)
if not exist "%VENV%\Scripts\python.exe" if exist ".venv" rmdir /s /q ".venv"

if not exist "%VENV%\Scripts\python.exe" (
    if not defined PY (
        echo.
        echo  [ERROR] Python not found. Install Python 3.11/3.12 from https://www.python.org/downloads/
        echo          and tick "Add python.exe to PATH", then run this file again.
        echo.
        pause
        exit /b 1
    )
    echo  Creating virtual environment in %VENV% with:
    %PY% --version
    %PY% -m venv "%VENV%"
    if errorlevel 1 (
        echo  [ERROR] Could not create virtual environment.
        pause
        exit /b 1
    )
    set "NEED_INSTALL=1"
)

set "VPY=%CD%\%VENV%\Scripts\python.exe"

rem Packages missing (e.g. install was interrupted) -> install them
if "%NEED_INSTALL%"=="0" (
    "%VPY%" -c "import fastapi, uvicorn, dotenv" >nul 2>&1
    if errorlevel 1 set "NEED_INSTALL=1"
)

rem Local Whisper is needed only when .env has no TRANSCRIBE_PROVIDER or sets it to local
set "WANT_WHISPER=1"
if exist ".env" findstr /r /i /c:"^ *TRANSCRIBE_PROVIDER *= *[a-z]" ".env" >nul && (
    findstr /r /i /c:"^ *TRANSCRIBE_PROVIDER *= *local" ".env" >nul || set "WANT_WHISPER=0"
)

if "%NEED_INSTALL%"=="1" (
    echo  Installing packages from requirements.txt ... this can take a few minutes
    "%VPY%" -m pip install --upgrade pip
    findstr /v /i "faster-whisper" requirements.txt > "%TEMP%\meetnote_req.txt"
    "%VPY%" -m pip install -r "%TEMP%\meetnote_req.txt"
    if errorlevel 1 (
        echo.
        echo  [ERROR] pip install failed - see messages above.
        pause
        exit /b 1
    )
    rem faster-whisper is optional: only needed for TRANSCRIBE_PROVIDER=local
    findstr /i "faster-whisper" requirements.txt > "%TEMP%\meetnote_req_fw.txt"
    if "%WANT_WHISPER%"=="0" (
        echo  Skipping faster-whisper: .env uses a cloud TRANSCRIBE_PROVIDER.
    ) else "%VPY%" -m pip install -r "%TEMP%\meetnote_req_fw.txt"
    if errorlevel 1 (
        echo.
        echo  [WARN] Could not install faster-whisper ^(local transcription^) for this Python:
        "%VPY%" --version
        echo         The server still runs. Either set TRANSCRIBE_PROVIDER=gemini in .env,
        echo         or install Python 3.12 64-bit, delete the .venv folder and run this file again.
        echo.
        pause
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

rem --- 4) HTTPS certificate: main.py creates/renews cert.pem + key.pem
rem        automatically when missing or when this PC's IP/name changed.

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
