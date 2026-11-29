@echo off
cd /d "%~dp0"
where node >nul 2>nul
if errorlevel 1 (
  echo Node.js is required. Install the current LTS version from https://nodejs.org/ and run this file again.
  pause
  exit /b 1
)
if not exist node_modules\electron\dist\electron.exe (
  echo Installing the desktop app components. Internet is required the first time.
  call npm install
  if errorlevel 1 (
    pause
    exit /b 1
  )
)
call npm start
