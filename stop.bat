@echo off
chcp 65001 >nul
title 库存差异监控系统 - 停止服务
echo 正在停止服务 (端口 8300 / 8123)...
for /f "tokens=5" %%a in ('netstat -ano ^| findstr :8300 ^| findstr LISTENING') do taskkill /F /PID %%a
for /f "tokens=5" %%a in ('netstat -ano ^| findstr :8123 ^| findstr LISTENING') do taskkill /F /PID %%a
echo 服务已停止。
timeout /t 2 >nul