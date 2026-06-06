@echo off
cd /d "%~dp0"
set QT_QPA_PLATFORM=windows:dpiawareness=0
".venv\Scripts\python.exe" heatmap_binance_realtime.py
