@echo off
rem Runs Small Float Momentum Indicator & Scanner on SIMULATED data (no API key needed).
cd /d "%~dp0"
if not exist .venv (
  echo First run: setting up...
  py -3 -m venv .venv || goto :err
  .venv\Scripts\python -m pip install -q -r requirements.txt || goto :err
)
set DATA_PROVIDER=massive
set MASSIVE_API_KEY=demo
set MASSIVE_DELAYED=false
set MASSIVE_REST_URL=http://127.0.0.1:8601
set MASSIVE_WS_URL=ws://127.0.0.1:8601/stocks
set MASSIVE_CLOCK_URL=http://127.0.0.1:8601/demo/clock
set CACHE_DIR=%TEMP%\sfm-scanner-demo-cache
set APP_PASSWORD=
set PORT=8602
start "SFM Demo feed" /min .venv\Scripts\python tools\mock_massive.py
timeout /t 3 >nul
start "" http://127.0.0.1:8602
.venv\Scripts\python -m app.main
goto :eof
:err
echo Setup failed. Is Python 3.10+ installed?
pause
