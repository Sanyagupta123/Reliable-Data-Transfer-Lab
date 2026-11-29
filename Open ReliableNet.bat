@echo off
setlocal
cd /d "%~dp0"
start "ReliableNet server" cmd /k python server.py
timeout /t 2 /nobreak >nul
start "" "http://127.0.0.1:8765"
endlocal
