#!/usr/bin/env bash
# ==============================================================================
# 库存差异监控系统 - Linux 启动与服务管理脚本
# 支持命令: start (默认) | stop | restart | status | log | run (前台运行)
# ==============================================================================

# 定位脚本所在根目录
APP_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$APP_DIR" || exit 1

APP_NAME="InventoryMonitoring"
PORT=8300
PID_FILE="$APP_DIR/app.pid"
LOG_FILE="$APP_DIR/app.log"

# 寻找可用的 Python 环境 (优先 venv / .venv)
find_python() {
    if [ -x "$APP_DIR/venv/bin/python" ]; then
        echo "$APP_DIR/venv/bin/python"
    elif [ -x "$APP_DIR/.venv/bin/python" ]; then
        echo "$APP_DIR/.venv/bin/python"
    elif [ -n "$VIRTUAL_ENV" ] && [ -x "$VIRTUAL_ENV/bin/python" ]; then
        echo "$VIRTUAL_ENV/bin/python"
    elif command -v python3 >/dev/null 2>&1; then
        command -v python3
    elif command -v python >/dev/null 2>&1; then
        command -v python
    else
        echo ""
    fi
}

PY_BIN="$(find_python)"

# 获取当前运行的 PID
get_pid() {
    if [ -f "$PID_FILE" ]; then
        local pid
        pid=$(cat "$PID_FILE" 2>/dev/null | tr -d '[:space:]')
        if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
            echo "$pid"
            return 0
        fi
    fi

    # 辅助使用 lsof / fuser / ss / netstat / pgrep 进行端口检测
    local port_pid=""
    if command -v lsof >/dev/null 2>&1; then
        port_pid=$(lsof -t -i :"$PORT" -sTCP:LISTEN 2>/dev/null | head -n 1 || true)
    elif command -v fuser >/dev/null 2>&1; then
        port_pid=$(fuser "$PORT"/tcp 2>/dev/null | awk '{print $1}' || true)
    fi

    if [ -n "$port_pid" ]; then
        echo "$port_pid"
        return 0
    fi

    echo ""
}

# 启动服务 (后台 nohup 运行)
start_service() {
    local pid
    pid="$(get_pid)"
    if [ -n "$pid" ]; then
        echo "[!] 服务已在运行中 (PID: $pid, 监听端口: $PORT)"
        echo "如需重启请执行: ./start.sh restart"
        return 0
    fi

    if [ -z "$PY_BIN" ]; then
        echo "[X] 错误: 未检测到 Python 运行环境！"
        echo "请先在项目根目录创建并激活虚拟环境: python3 -m venv venv && source venv/bin/activate"
        exit 1
    fi

    echo "================================================="
    echo " 正在启动 $APP_NAME 服务..."
    echo " 项目目录: $APP_DIR"
    echo " Python解释器: $PY_BIN"
    echo " 监听端口: $PORT"
    echo " 日志输出: $LOG_FILE"
    echo "================================================="

    # 设置默认编码避免中文环境输出异常
    export PYTHONIOENCODING=utf-8
    export LANG=C.UTF-8

    # 后台异步启动并追加日志
    nohup "$PY_BIN" main.py >> "$LOG_FILE" 2>&1 &
    local new_pid=$!
    echo "$new_pid" > "$PID_FILE"

    # 等待 2 秒检查进程存活状态
    sleep 2
    if kill -0 "$new_pid" 2>/dev/null; then
        echo "[OK] 服务启动成功! (PID: $new_pid)"
        echo "访问地址: http://localhost:$PORT"
        echo "查看实时日志: ./start.sh log"
    else
        echo "[X] 服务启动失败，最近 20 行日志如下:"
        if [ -f "$LOG_FILE" ]; then
            tail -n 20 "$LOG_FILE"
        fi
        rm -f "$PID_FILE"
        exit 1
    fi
}

# 前台运行服务 (适合在容器环境或控制台直接排查调试)
run_foreground() {
    if [ -z "$PY_BIN" ]; then
        echo "[X] 错误: 未检测到 Python 运行环境"
        exit 1
    fi
    export PYTHONIOENCODING=utf-8
    export LANG=C.UTF-8
    echo "================================================="
    echo " 正在前台启动 $APP_NAME (按 Ctrl+C 退出)..."
    echo "================================================="
    exec "$PY_BIN" main.py
}

# 停止服务
stop_service() {
    local pid
    pid="$(get_pid)"
    if [ -z "$pid" ]; then
        echo "[-] 服务未在运行"
        rm -f "$PID_FILE"
        return 0
    fi

    echo "正在停止服务 (PID: $pid)..."
    kill "$pid" 2>/dev/null || true

    # 等待进程退出 (最多等 10 秒)
    local count=0
    while kill -0 "$pid" 2>/dev/null; do
        sleep 1
        count=$((count + 1))
        if [ "$count" -ge 10 ]; then
            echo "[!] 进程未响应 SIGTERM，正在强制终止 (kill -9)..."
            kill -9 "$pid" 2>/dev/null || true
            break
        fi
    done

    rm -f "$PID_FILE"
    echo "[OK] 服务已成功停止"
}

# 重启服务
restart_service() {
    echo "正在重启服务..."
    stop_service
    sleep 1
    start_service
}

# 查看服务状态
status_service() {
    local pid
    pid="$(get_pid)"
    if [ -n "$pid" ]; then
        echo "[*] 服务状态: 正在运行"
        echo "    PID: $pid"
        echo "    端口: $PORT"
        if command -v ps >/dev/null 2>&1; then
            ps -p "$pid" -o pid,user,%cpu,%mem,etime,cmd 2>/dev/null || true
        fi
    else
        echo "[-] 服务状态: 未运行"
    fi
}

# 查看最新日志
tail_log() {
    if [ ! -f "$LOG_FILE" ]; then
        echo "[-] 日志文件尚不存在: $LOG_FILE"
        return 0
    fi
    echo "[*] 正在跟踪日志: $LOG_FILE (按 Ctrl+C 退出)..."
    tail -n 50 -f "$LOG_FILE"
}

# 命令路由
ACTION="${1:-start}"
case "$ACTION" in
    start)
        start_service
        ;;
    stop)
        stop_service
        ;;
    restart)
        restart_service
        ;;
    status)
        status_service
        ;;
    log|logs)
        tail_log
        ;;
    run|fg|foreground)
        run_foreground
        ;;
    help|--help|-h)
        echo "用法: $0 [start|stop|restart|status|log|run]"
        echo ""
        echo "可用命令:"
        echo "  ./start.sh          : 后台启动服务 (默认，输出记录到 app.log)"
        echo "  ./start.sh stop     : 优雅停止正在运行的后台服务"
        echo "  ./start.sh restart  : 平滑重启服务"
        echo "  ./start.sh status   : 查询服务运行状态与占用资源"
        echo "  ./start.sh log      : 实时查看并追踪最新日志 (tail -f app.log)"
        echo "  ./start.sh run      : 前台运行模式 (用于本地快速调试或 Docker 容器前台)"
        echo ""
        ;;
    *)
        echo "未知指令: $ACTION"
        echo "用法: $0 [start|stop|restart|status|log|run]"
        exit 1
        ;;
esac
