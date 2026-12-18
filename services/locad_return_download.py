"""Durable progress for Locad return downloads executed outside HTTP requests."""
import json
import logging
import re
import threading
import time
from datetime import datetime, timedelta
from uuid import uuid4

from core.database import SessionLocal
from models.entities import LocadReturnDownload
from services.locad_return_service import LocadReturnService, LocadSyncBusy, error_text, now_local, parse_time, LOCAL_TZ

logger = logging.getLogger(__name__)
ACTIVE_STATUSES = ("QUEUED", "RUNNING")


def validate_download(request):
    mode = request["mode"]
    if mode == "orders":
        terms = list(dict.fromkeys(re.split(r"[\s,，;；]+", request.get("orders", "").strip())))
        if not request.get("orders", "").strip() or len(terms) > 50:
            raise ValueError("请输入1至50个Locad ID或退货单号")
        return terms
    if mode == "history":
        start, end = parse_time(request.get("start_time")), parse_time(request.get("end_time"))
        if not start or not end:
            raise ValueError("历史补拉必须指定开始和结束时间")
        if start >= end or end > now_local():
            raise ValueError("同步时间范围无效或结束时间晚于当前时间")
    elif request.get("start_time") or request.get("end_time"):
        raise ValueError("增量同步按水位线执行，无需指定时间")
    return None


def execute_download(service, request):
    terms = validate_download(request)
    if request["mode"] == "orders":
        return service.sync_selected(terms)
    if request["mode"] == "history":
        return service.sync(request["start_time"], request["end_time"], advance=False, max_slices=request["max_slices"])
    return service.sync(max_slices=request["max_slices"])


def download_snapshot(row):
    progress = json.loads(row.progress_data or "{}")
    return {"id": row.id, "status": row.status, "request": json.loads(row.request_data), "progress": progress,
            "result": json.loads(row.result_data) if row.result_data else None,
            "created_at": row.created_at.isoformat() + "+08:00", "updated_at": row.updated_at.isoformat() + "+08:00",
            "finished_at": row.finished_at.isoformat() + "+08:00" if row.finished_at else None,
            "elapsed_seconds": max(0, int(((row.finished_at or now_local()) - row.created_at).total_seconds()))}


def latest_download(service):
    return service.db.query(LocadReturnDownload).filter(*service.scope(LocadReturnDownload)).order_by(LocadReturnDownload.created_at.desc(), LocadReturnDownload.id.desc()).first()


def mark_interrupted(db, row):
    if row and row.status in ACTIVE_STATUSES and row.updated_at < now_local() - timedelta(minutes=3):
        row.status, row.finished_at = "INTERRUPTED", now_local()
        row.result_data = json.dumps({"success": False, "message": "下载任务心跳已中断，请重试；已入库数据会幂等更新"}, ensure_ascii=False)
        db.commit()
    return row


def start_download(service, request):
    validate_download(request)
    with service.sync_lock():
        previous = mark_interrupted(service.db, latest_download(service))
        if previous and previous.status in ACTIVE_STATUSES:
            raise LocadSyncBusy("Locad退货下载正在执行，请查看当前任务进度")
        row = LocadReturnDownload(id=uuid4().hex, supplier_code=service.cfg.supplier_code, brand_id=service.cfg.brand_id,
            status="QUEUED", request_data=json.dumps(request, ensure_ascii=False), progress_data='{"stage":"queued"}',
            created_at=datetime.now(LOCAL_TZ).replace(tzinfo=None), updated_at=now_local())
        service.db.add(row)
        service.db.commit()
        snapshot = download_snapshot(row)
    worker = threading.Thread(target=run_download, args=(row.id,), name=f"LocadReturns-{row.id[:8]}", daemon=True)
    try:
        worker.start()
    except Exception:
        row.status, row.finished_at = "FAILED", now_local()
        row.result_data = json.dumps({"success": False, "message": "下载任务启动失败，请重试"}, ensure_ascii=False)
        service.db.commit()
        raise
    return snapshot


class ProgressWriter:
    def __init__(self, task_id):
        self.task_id, self.latest, self.last_write = task_id, {}, 0
        self.lock = threading.Lock()

    def __call__(self, progress):
        with self.lock:
            stage_changed = progress.get("stage") != self.latest.get("stage")
            self.latest = dict(progress)
            if stage_changed or time.monotonic() - self.last_write >= 1:
                self.flush()

    def flush(self):
        # A separate transaction keeps progress visible without committing a
        # partially downloaded page or changing the incremental watermark.
        try:
            with SessionLocal() as db:
                row = db.get(LocadReturnDownload, self.task_id)
                if row and row.status in ACTIVE_STATUSES:
                    row.status, row.progress_data, row.updated_at = "RUNNING", json.dumps(self.latest, ensure_ascii=False), now_local()
                    db.commit()
            self.last_write = time.monotonic()
        except Exception:
            logger.warning("Locad download progress could not be saved")

    def heartbeat(self, stop):
        while not stop.wait(10):
            with self.lock:
                self.flush()


def run_download(task_id):
    progress = ProgressWriter(task_id)
    stop = threading.Event()
    heartbeat = threading.Thread(target=progress.heartbeat, args=(stop,), name=f"LocadProgress-{task_id[:8]}", daemon=True)
    heartbeat.start()
    try:
        with SessionLocal() as db:
            row = db.get(LocadReturnDownload, task_id)
            service = LocadReturnService(db, progress=progress)
            if (row.supplier_code, row.brand_id) != (service.cfg.supplier_code, service.cfg.brand_id):
                raise ValueError("Locad账户配置已变更，请重新发起下载")
            result = execute_download(service, json.loads(row.request_data))
        status = "PARTIAL" if result.get("has_more") and result["success"] else "SUCCEEDED" if result["success"] else "FAILED"
    except Exception as exc:
        result, status = {"success": False, "message": error_text(exc)}, "FAILED"
    finally:
        stop.set()
        heartbeat.join(timeout=5)
    with progress.lock, SessionLocal() as db:
        row = db.get(LocadReturnDownload, task_id)
        row.status, row.result_data = status, json.dumps(result, ensure_ascii=False)
        row.progress_data = json.dumps(progress.latest, ensure_ascii=False)
        row.updated_at = row.finished_at = now_local()
        db.commit()
