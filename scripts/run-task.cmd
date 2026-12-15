@echo off
rem Run the TEST OF ONE LEARNING TASK (learn branch, Windows cmd):
rem
rem   scripts\run-task.cmd N        (N = task number, 1..38)
rem
rem equivalent to:
rem
rem   mvn test -Dgroups=taskNN -pl tasks
rem
rem Examples:
rem   scripts\run-task.cmd 1   -^> mvn test -Dgroups=task01 -pl tasks
rem   scripts\run-task.cmd 17  -^> mvn test -Dgroups=task17 -pl tasks
setlocal EnableExtensions

if "%~1"=="" (
  echo Usage: scripts\run-task.cmd N, where N = task number 1..38
  exit /b 1
)

set "N=%~1"
echo %N%| findstr /r "^[0-9][0-9]*$" >nul
if errorlevel 1 (
  echo N must be a number 1..38
  exit /b 1
)

if %N% LSS 10 (
  set "TAG=task0%N%"
) else (
  set "TAG=task%N%"
)

cd /d "%~dp0.."
mvn test -Dgroups=%TAG% -pl tasks
endlocal
