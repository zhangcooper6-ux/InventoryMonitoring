"""Coordination and diagnostics for the sales-order watermark writer."""
import json
import logging
import math
import os
import socket
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

from sqlalchemy import case, text
from sqlalchemy.dialects.mysql import insert

from config.settings import settings
from models.entities import SystemConfig

logger = logging.getLogger(__name__)
LOCK_NAME = "inventory:mabang_orders:incremental"
PROGRESS_KEY = "mabang_orders_sync_progress"
WATERMARK_KEY = "mabang_orders_sync_watermark"
_lock = threading.Lock()
LOCAL_TZ = timezone(timedelta(hours=8))


def now_local():
    return datetime.now(LOCAL_TZ).replace(tzinfo=None, microsecond=0)


class MabangOrderSyncBusy(RuntimeError):
    pass


@contextmanager
def sales_order_sync_lock(db):
    if not _lock.acquire(blocking=False):
        raise MabangOrderSyncBusy("马帮销售订单增量同步正在执行")
    connection, acquired = None, False
    try:
        if db.get_bind().dialect.name == "mysql":
            connection = db.get_bind().connect()
            acquired = connection.execute(text("SELECT GET_LOCK(:name, 0)"), {"name": LOCK_NAME}).scalar() == 1
            if not acquired:
                raise MabangOrderSyncBusy("其他进程或机器正在同步马帮销售订单")

        def verify():
            if connection is not None and connection.execute(text(
                "SELECT IS_USED_LOCK(:name) = CONNECTION_ID()"), {"name": LOCK_NAME}).scalar() != 1:
                raise RuntimeError("销售订单同步互斥锁已失效，停止当前任务")
        yield verify
    finally:
        try:
            if connection is not None:
                try:
                    if acquired:
                        connection.execute(text("SELECT RELEASE_LOCK(:name)"), {"name": LOCK_NAME})
                except Exception:
                    connection.invalidate()
                    logger.warning("Sales-order sync lock connection lost during release")
                finally:
                    connection.close()
        finally:
            _lock.release()


def advance_watermark(db, value):
    """Atomic monotonic checkpoint; manual reset remains an explicit operation."""
    if db.get_bind().dialect.name == "mysql":
        stmt = insert(SystemConfig).values(config_key=WATERMARK_KEY, config_value=value,
            description="马帮销售订单增量同步当前时间高水位线", updated_at=now_local())
        newer = stmt.inserted.config_value > SystemConfig.config_value
        db.execute(stmt.on_duplicate_key_update([
            ("updated_at", case((newer, stmt.inserted.updated_at), else_=SystemConfig.updated_at)),
            ("config_value", case((newer, stmt.inserted.config_value), else_=SystemConfig.config_value)),
        ]))
    else:
        row = db.query(SystemConfig).filter(SystemConfig.config_key == WATERMARK_KEY).first()
        if row is None:
            db.add(SystemConfig(config_key=WATERMARK_KEY, config_value=value, updated_at=now_local()))
        elif value > row.config_value:
            row.config_value, row.updated_at = value, now_local()
    db.commit()


def order_sync_options(get_value, safety_buffer_seconds=None, max_chunk_hours=None):
    job = settings.scheduler.sync_mabang_orders

    def resolve(explicit, keys, configured, default, cast):
        if explicit is not None:
            return cast(explicit)
        for key in keys:
            value = get_value(key)
            if value is not None and str(value).strip():
                try:
                    return cast(value)
                except (ValueError, TypeError, OverflowError):
                    continue
        return cast(configured if configured is not None else default)

    buffer = resolve(safety_buffer_seconds,
        ("mabang_orders_sync_safety_buffer_seconds", "mabang_orders_safety_buffer_seconds"),
        job.safety_buffer_seconds, 600, lambda value: int(float(value)))
    hours = resolve(max_chunk_hours, ("mabang_orders_sync_chunk_hours",), job.max_chunk_hours, 1.0, float)
    hours = hours if math.isfinite(hours) and hours > 0 else 1.0
    buffer = max(0, min(buffer, 86399))
    return buffer, min(hours, (86400 - buffer) / 3600)


class OrderSyncProgress:
    def __init__(self, db, verify_lock=None):
        self.db = db
        self.verify_lock = verify_lock
        self.state = {"status": "RUNNING", "started_at": str(now_local()),
            "owner": f"{socket.gethostname()}:{os.getpid()}", "phase": "PREPARING"}

    def __call__(self, **values):
        if self.verify_lock:
            self.verify_lock()
        self.state.update(values)
        self.state["heartbeat_at"] = str(now_local())
        if values.get("status") in ("SUCCESS", "FAILED", "PARTIAL"):
            self.state["finished_at"] = str(now_local())
        try:
            row = self.db.query(SystemConfig).filter(SystemConfig.config_key == PROGRESS_KEY).first()
            if row:
                existing = json.loads(row.config_value or "{}")
                if existing.get("started_at", "") > self.state["started_at"]:
                    return
            if row is None:
                row = SystemConfig(config_key=PROGRESS_KEY, config_value="{}", description="马帮销售订单增量同步运行进度")
                self.db.add(row)
            row.config_value = json.dumps(self.state, ensure_ascii=False)
            row.updated_at = now_local()
            self.db.commit()
        except Exception:
            self.db.rollback()
            logger.warning("Could not persist sales-order sync progress", exc_info=True)
