@echo off
rem Starts Small Float Momentum Indicator & Scanner with live Webull OpenAPI data.
cd /d "%~dp0"
if not exist .venv (
  echo First run: setting up...
  py -3 -m venv .venv || goto :err
)
.venv\Scripts\python -c "import webull.data.data_client" >nul 2>&1 || .venv\Scripts\python -m pip install -q -r requirements.txt || goto :err
if not exist .env if not exist "C:\Claude\webull_test\.env" (
  copy .env.example .env >nul
  echo.
  echo Created .env - open it, add your Webull App Key/Secret and run this again.
  notepad .env
  exit /b
)
netstat -ano | findstr ":8600 " | findstr "LISTENING" >nul 2>&1
if not errorlevel 1 (
  echo.
  echo ERROR: Port 8600 is already in use. Close the previous Small Float Momentum window first.
  pause
  exit /b 1
)
start "" http://127.0.0.1:8600
.venv\Scripts\python -m app.main || goto :err
goto :eof
:err
echo.
echo Startup failed. Check the error above (is Python 3.10+ installed and port 8600 free?).
pause
