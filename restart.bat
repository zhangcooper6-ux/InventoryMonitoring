@echo off
chcp 65001 >nul
title 库存差异监控系统 - 重启服务
echo 正在停止现有服务 (端口 8300 / 8123)...
for /f "tokens=5" %%a in ('netstat -ano ^| findstr :8300 ^| findstr LISTENING') do taskkill /F /PID %%a
for /f "tokens=5" %%a in ('netstat -ano ^| findstr :8123 ^| findstr LISTENING') do taskkill /F /PID %%a
timeout /t 2 /nobreak >nul
cd /d "%~dp0"

if exist "%~dp0venv\Scripts\python.exe" (
    set "PY_BIN=%~dp0venv\Scripts\python.exe"
) else if exist "%~dp0.venv\Scripts\python.exe" (
    set "PY_BIN=%~dp0.venv\Scripts\python.exe"
) else (
    set "PY_BIN=python"
)

echo 正在使用项目环境重新启动: %PY_BIN%
echo 浏览器访问地址: http://localhost:8300
"%PY_BIN%" main.py
pause