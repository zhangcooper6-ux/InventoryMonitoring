@echo off
chcp 65001 >nul
title 库存差异监控系统 - 启动服务
cd /d "%~dp0"

if exist "%~dp0venv\Scripts\python.exe" (
    set "PY_BIN=%~dp0venv\Scripts\python.exe"
) else if exist "%~dp0.venv\Scripts\python.exe" (
    set "PY_BIN=%~dp0.venv\Scripts\python.exe"
) else (
    set "PY_BIN=python"
)

echo 正在使用项目环境启动: %PY_BIN%
echo 浏览器访问地址: http://localhost:8300
"%PY_BIN%" main.py
pause