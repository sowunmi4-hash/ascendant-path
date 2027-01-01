@echo off
cd /d "%~dp0"
node -e "require('node:sqlite')" >nul 2>nul
if errorlevel 1 (
  echo This needs Node.js 22.13 or newer. Get it from https://nodejs.org
  pause
  exit /b 1
)
node --disable-warning=ExperimentalWarning server.mjs
pause
