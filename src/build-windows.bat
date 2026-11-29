@echo off
cd /d "%~dp0"
if not exist node_modules\electron\dist\electron.exe call npm install
if errorlevel 1 goto :error
call npm run dist:win
if errorlevel 1 goto :error
echo.
echo Windows app created under release-v20\KashOff-POS-win32-x64
pause
exit /b 0
:error
echo App packaging failed.
pause
exit /b 1
