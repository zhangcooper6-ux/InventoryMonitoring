"""Locad return mirrors and creation-time watermark with rotating detail refresh."""
import json
import hashlib
import logging
import threading
import math
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from sqlalchemy import text, or_, func

from adapters.factory import AdapterFactory
from adapters.locad_adapter import LocadAPIError
from config.settings import settings
from models.entities import LocadReturnOrder, LocadReturnOrderItem, SystemConfig

LOCAL_TZ = timezone(timedelta(hours=8))
PREFIX = "locad_return_orders_"
TERMINAL_STATUSES = ("COMPLETED", "CANCELLED", "EXPIRED")
logger = logging.getLogger(__name__)


def error_text(exc):
    if isinstance(exc, (LocadAPIError, ValueError)):
        return str(exc)[:1000]
    return f"Locad 同步处理失败 ({type(exc).__name__})，请检查数据库或数据格式后重试"


def parse_time(value):
    if not value:
        return None
    if isinstance(value, datetime):
        result = value
    else:
        result = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
    if result.tzinfo:
        result = result.astimezone(LOCAL_TZ).replace(tzinfo=None)
    return result


def now_local():
    return datetime.now(LOCAL_TZ).replace(tzinfo=None, microsecond=0)


def time_text(value):
    return value.strftime("%Y-%m-%d %H:%M:%S") if value else ""


class LocadSyncBusy(RuntimeError):
    pass


class LocadReturnService:
    _lock = threading.Lock()

    def __init__(self, db, adapter=None, progress=None):
        self.db = db
        self.cfg = settings.locad
        self.adapter = adapter or AdapterFactory.get_adapter("LOCAD")
        self.progress = progress
        self.progress_state = {}
        self.download_totals = {"fetched": 0, "saved": 0, "skipped": 0}

    def report(self, **values):
        self.progress_state.update(values)
        if self.progress:
            self.progress(dict(self.progress_state))

    def record_downloads(self, counts):
        for key in self.download_totals:
            self.download_totals[key] += counts[key]
        self.report(orders_fetched=self.download_totals["fetched"], orders_saved=self.download_totals["saved"], skipped=self.download_totals["skipped"])

    def scope(self, model):
        return (model.supplier_code == self.cfg.supplier_code, model.brand_id == self.cfg.brand_id)

    def _key(self, name):
        # Scope checkpoints and locking by account; legacy sources use global keys.
        identity = f"{self.cfg.supplier_code}:{self.cfg.brand_id}"
        scope = hashlib.sha256(identity.encode()).hexdigest()[:16]
        return f"{PREFIX}{scope}_{name}"

    def get_config(self, name, default=""):
        row = self.db.query(SystemConfig).filter(SystemConfig.config_key == self._key(name)).first()
        return row.config_value if row and row.config_value is not None else default

    def set_config(self, name, value):
        key = self._key(name)
        row = self.db.query(SystemConfig).filter(SystemConfig.config_key == key).first()
        if row is None:
            row = SystemConfig(config_key=key, config_value=str(value), description="Locad 退货单增量同步配置 (Asia/Shanghai)")
            self.db.add(row)
        else:
            row.config_value = str(value)
        self.db.flush()

    @contextmanager
    def sync_lock(self):
        if not self._lock.acquire(blocking=False):
            raise LocadSyncBusy("Locad 退货同步正在执行，请稍后重试")
        connection, acquired = None, False
        try:
            if self.db.get_bind().dialect.name == "mysql":
                connection = self.db.get_bind().connect()
                lock_name = self._key("lock")
                acquired = connection.execute(text("SELECT GET_LOCK(:name, 0)"), {"name": lock_name}).scalar() == 1
                if not acquired:
                    raise LocadSyncBusy("其他进程正在同步 Locad 退货或修改水位线")
            yield
        finally:
            try:
                if connection is not None:
                    try:
                        if acquired:
                            connection.execute(text("SELECT RELEASE_LOCK(:name)"), {"name": lock_name})
                    except Exception:
                        connection.invalidate()
                        logger.warning("Locad return lock connection lost during release")
                    finally:
                        connection.close()
            finally:
                self._lock.release()

    def watermark(self):
        job = settings.scheduler.sync_locad_return_orders
        watermark = self.get_config("sync_watermark")
        base = self.get_config("initial_base_time")
        return {
            "supplier_code": self.cfg.supplier_code, "system_code": "LOCAD", "brand_id": self.cfg.brand_id,
            "initial_base_time": base, "current_watermark": watermark,
            "effective_start_time": watermark or base or time_text(now_local() - timedelta(days=7)),
            "safety_buffer_seconds": int(self.get_config("safety_buffer_seconds", str(job.safety_buffer_seconds if job.safety_buffer_seconds is not None else 600))),
            "max_chunk_hours": float(self.get_config("max_chunk_hours", str(job.max_chunk_hours or 24))),
            "timezone": "Asia/Shanghai", "time_field": "created_datetime",
            "last_result": self.get_config("last_result"),
        }

    def save_detail(self, raw):
        order_id = int(raw["id"])
        mp = raw.get("marketplace_return_order") or {}
        wh = raw.get("warehouse_return_order") or {}
        warehouse = wh.get("warehouse") or {}
        warehouse_id = str(warehouse.get("id") or "")
        if warehouse_id and warehouse_id not in {str(w) for w in self.cfg.warehouses}:
            # An unassigned return may later be assigned outside this account's
            # configured warehouses; remove only its formerly in-scope mirror.
            self.db.query(LocadReturnOrderItem).filter(*self.scope(LocadReturnOrderItem), LocadReturnOrderItem.locad_id == order_id).delete(synchronize_session=False)
            self.db.query(LocadReturnOrder).filter(*self.scope(LocadReturnOrder), LocadReturnOrder.locad_id == order_id).delete(synchronize_session=False)
            return False
        created = parse_time(raw.get("created_datetime"))
        if not created:
            raise LocadAPIError(f"Locad 退货 {order_id} 缺少创建时间")
        market = mp.get("marketplace") or {}
        if not isinstance(market, dict):
            raise LocadAPIError("Locad 退货 marketplace 格式异常")
        for part in (mp, wh):
            if part and not isinstance(part.get("order_items"), list):
                raise LocadAPIError(f"Locad 退货 {order_id} 缺少完整明细")
        row = self.db.query(LocadReturnOrder).filter(*self.scope(LocadReturnOrder), LocadReturnOrder.locad_id == order_id).first()
        if row is None:
            row = LocadReturnOrder(supplier_code=self.cfg.supplier_code, brand_id=self.cfg.brand_id, locad_id=order_id, system_code="LOCAD")
            self.db.add(row)
        values = {
            "marketplace_return_number": mp.get("marketplace_return_order_number"),
            "wms_order_number": wh.get("wms_order_number"), "wms_order_id": wh.get("wms_order_id"),
            "original_order_number": raw.get("original_order_number") or mp.get("original_order_number") or wh.get("original_order_reference_num"),
            "original_order_id": str(raw["original_order_number_id"]) if raw.get("original_order_number_id") is not None else None,
            "warehouse_id": warehouse_id, "warehouse_name": warehouse.get("name"),
            "marketplace": market.get("connection_name"), "marketplace_type": market.get("marketplace_type"),
            "country": market.get("country_code") or (warehouse.get("address") or {}).get("country"),
            "marketplace_status": mp.get("marketplace_statuses"), "mapped_status": mp.get("mapped_marketplace_statuses"), "warehouse_status": wh.get("status"),
            "tracking_numbers": mp.get("tracking_numbers"),
            "return_reasons": json.dumps(mp.get("return_reason_details"), ensure_ascii=False),
            "status_reason": json.dumps(wh.get("status_reason"), ensure_ascii=False),
            "expected_quantity": wh.get("total_expected_quantity"), "received_quantity": wh.get("total_quantity"),
            "created_datetime": created, "updated_datetime": parse_time(raw.get("updated_datetime")),
            "return_created_on": parse_time(wh.get("return_created_on")), "return_completed_on": parse_time(wh.get("return_completed_on")),
            "raw_data": json.dumps(raw, ensure_ascii=False), "sync_time": now_local(),
            "refresh_attempt_time": now_local(), "refresh_error": None,
        }
        for key, value in values.items():
            setattr(row, key, value)
        self.db.query(LocadReturnOrderItem).filter(*self.scope(LocadReturnOrderItem), LocadReturnOrderItem.locad_id == order_id).delete(synchronize_session=False)
        for kind, part in (("MARKETPLACE", mp), ("WAREHOUSE", wh)):
            seen = set()
            for item in part.get("order_items", []):
                line_id = str(item.get("id") or "")
                if not line_id or line_id in seen:
                    raise LocadAPIError(f"Locad 退货 {order_id} 明细 ID 缺失或重复")
                seen.add(line_id)
                self.db.add(LocadReturnOrderItem(
                    supplier_code=self.cfg.supplier_code, brand_id=self.cfg.brand_id, locad_id=order_id, detail_kind=kind, line_id=line_id,
                    sku=item.get("sku"), sku_type=item.get("type_of_sku"), return_quantity=Decimal(str(item["return_quantity"])) if item.get("return_quantity") is not None else None,
                    purchased_quantity=item.get("purchased_quantity"), received_quantity=item.get("received_quantity"),
                    return_reason=json.dumps({k: v for k, v in item.items() if "reason" in k}, ensure_ascii=False),
                    status=item.get("mapped_marketplace_status"), tracking_status=item.get("tracking_status"),
                    cost_price=Decimal(str(item["cost_price"])) if item.get("cost_price") is not None else None,
                    currency=item.get("cost_price_currency"), raw_data=json.dumps(item, ensure_ascii=False),
                ))
        self.db.flush()
        return True

    def download_window(self, start, end, max_pages=1000, search=None):
        counts = {"fetched": 0, "saved": 0, "skipped": 0}
        start_text = start.strftime("%Y-%m-%d:%H:%M:%S") if start else None
        end_text = end.strftime("%Y-%m-%d:%H:%M:%S") if end else None
        options = {"search": search, "max_pages": max_pages}
        self.report(window_start=time_text(start), window_end=time_text(end), window_processed=0, window_total=None, page_number=0, current_order_id=None)
        if self.progress:
            options["on_page"] = lambda values: self.report(**values)
        for page in self.adapter.iter_return_orders(start_text, end_text, **options):
            page_counts = {"fetched": 0, "saved": 0, "skipped": 0}
            for summary in page:
                created = parse_time(summary.get("created_datetime"))
                if not created or (start and created < start) or (end and created > end):
                    raise LocadAPIError("Locad 返回时间窗口外的退货单，停止推进水位线")
                self.report(current_order_id=summary["id"])
                counts["fetched"] += 1
                page_counts["fetched"] += 1
                if self.save_detail(self.adapter.get_return_order(summary["id"])):
                    counts["saved"] += 1
                    page_counts["saved"] += 1
                else:
                    counts["skipped"] += 1
                    page_counts["skipped"] += 1
                self.report(window_processed=counts["fetched"], orders_fetched=self.download_totals["fetched"] + page_counts["fetched"])
            self.db.commit()
            self.record_downloads(page_counts)
        return counts

    def refresh_existing(self, limit=100):
        refreshed, errors = 0, []
        # Two fair queues: unfinished/unassigned and terminal orders. This also
        # eventually refreshes completed orders that Locad edits much later.
        for terminal, count in ((False, limit), (True, max(1, limit // 2))):
            q = self.db.query(LocadReturnOrder).filter(*self.scope(LocadReturnOrder))
            condition = LocadReturnOrder.warehouse_status.in_(TERMINAL_STATUSES)
            q = q.filter(condition if terminal else or_(~condition, LocadReturnOrder.warehouse_status.is_(None)))
            ids = [r.locad_id for r in q.order_by(func.coalesce(LocadReturnOrder.refresh_attempt_time, LocadReturnOrder.sync_time), LocadReturnOrder.id).limit(count).all()]
            self.report(stage="refresh", refresh_group="terminal" if terminal else "open", refresh_total=len(ids), refresh_processed=0)
            for index, order_id in enumerate(ids):
                self.report(current_order_id=order_id)
                try:
                    if self.save_detail(self.adapter.get_return_order(order_id)):
                        refreshed += 1
                    self.db.commit()
                except Exception as exc:
                    self.db.rollback()
                    row = self.db.query(LocadReturnOrder).filter(*self.scope(LocadReturnOrder), LocadReturnOrder.locad_id == order_id).first()
                    row.refresh_attempt_time, row.refresh_error = now_local(), error_text(exc)
                    self.db.commit()
                    errors.append(order_id)
                self.report(refreshed=refreshed, refresh_failed=len(errors), refresh_processed=index + 1)
        return {"refreshed": refreshed, "refresh_failed_ids": errors}

    def sync(self, start=None, end=None, advance=True, max_slices=20, max_pages=1000):
        with self.sync_lock():
            if advance and (start is not None or end is not None):
                raise ValueError("增量同步使用已保存的水位线；指定时间请使用历史补拉")
            target = parse_time(end) if end else now_local()
            cfg = self.watermark()
            cursor = parse_time(start) if start else parse_time(cfg["effective_start_time"])
            if target > now_local() or cursor > target or (not advance and cursor == target):
                raise ValueError("同步时间范围无效或结束时间晚于当前时间")
            chunk = float(cfg["max_chunk_hours"])
            buffer_seconds = int(cfg["safety_buffer_seconds"])
            if not 0 < chunk <= 168 or not 0 <= buffer_seconds <= 7200:
                raise ValueError("Locad 切片或缓冲配置无效")
            if advance and not cfg["initial_base_time"] and not cfg["current_watermark"]:
                # Pin the initial cursor before I/O so repeated failures cannot
                # move a rolling seven-day default past orders never downloaded.
                self.set_config("initial_base_time", time_text(cursor))
                self.db.commit()
            result = {"success": True, "mode": "incremental" if advance else "history", "started_at": time_text(now_local()),
                      "total_orders_fetched": 0, "total_orders_saved": 0, "skipped": 0, "slices_executed": 0,
                      "watermark_start": cfg["current_watermark"], "watermark_end": cfg["current_watermark"], "target_end": time_text(target)}
            self.report(stage="download", mode=result["mode"], slices_total=math.ceil((target - cursor).total_seconds() / (chunk * 3600)), slices_completed=0,
                        range_start=time_text(cursor), range_end=time_text(target), completed_through=time_text(cursor))
            try:
                while cursor < target and result["slices_executed"] < max_slices:
                    slice_end = min(cursor + timedelta(hours=chunk), target)
                    self.report(slice_number=result["slices_executed"] + 1, window_processed=0, window_total=None)
                    counts = self.download_window(cursor - timedelta(seconds=buffer_seconds), slice_end, max_pages=max_pages)
                    if advance:
                        self.set_config("sync_watermark", time_text(slice_end))
                        self.db.commit()
                        result["watermark_end"] = time_text(slice_end)
                    result["total_orders_fetched"] += counts["fetched"]
                    result["total_orders_saved"] += counts["saved"]
                    result["skipped"] += counts["skipped"]
                    result["slices_executed"] += 1
                    cursor = slice_end
                    self.report(slices_completed=result["slices_executed"], completed_through=time_text(cursor), window_processed=0, window_total=None)
                result["has_more"] = cursor < target
                result["completed_through"] = time_text(cursor)
                if advance:
                    result.update(self.refresh_existing())
                    if result["refresh_failed_ids"]:
                        result["success"] = False
                        result["message"] = "新单窗口已完成，部分旧单刷新失败，下次任务重试"
                result["finished_at"] = time_text(now_local())
                self.set_config("last_result", json.dumps(result, ensure_ascii=False))
                self.db.commit()
                return result
            except Exception as exc:
                self.db.rollback()
                result.update(success=False, message=error_text(exc), has_more=True, completed_through=time_text(cursor), finished_at=time_text(now_local()))
                result.update(total_orders_fetched=self.progress_state.get("orders_fetched", self.download_totals["fetched"]), total_orders_saved=self.download_totals["saved"], skipped=self.download_totals["skipped"])
                self.set_config("last_result", json.dumps(result, ensure_ascii=False))
                self.db.commit()
                return result

    def sync_selected(self, terms):
        with self.sync_lock():
            result = {"success": True, "mode": "orders", "total_orders_fetched": 0, "total_orders_saved": 0, "skipped": 0,
                      "started_at": time_text(now_local())}
            self.report(stage="download", mode="orders", terms_total=len(terms), terms_completed=0)
            try:
                for index, term in enumerate(terms):
                    self.report(term_number=index + 1, current_term=term, current_order_id=term if term.isdigit() else None, page_number=0, window_processed=0, window_total=None)
                    if term.isdigit():
                        try:
                            raw = self.adapter.get_return_order(int(term))
                        except LocadAPIError as exc:
                            if exc.status_code != 404:
                                raise
                            counts = self.download_window(None, None, search=term, max_pages=100)
                        else:
                            saved = self.save_detail(raw)
                            self.db.commit()
                            counts = {"fetched": 1, "saved": int(saved), "skipped": int(not saved)}
                            self.record_downloads(counts)
                    else:
                        counts = self.download_window(None, None, search=term, max_pages=100)
                    for key, source in (("total_orders_fetched", "fetched"), ("total_orders_saved", "saved"), ("skipped", "skipped")):
                        result[key] += counts[source]
                    self.report(terms_completed=index + 1, window_processed=0, window_total=None)
            except Exception as exc:
                self.db.rollback()
                result.update(success=False, message=error_text(exc))
                result.update(total_orders_fetched=self.progress_state.get("orders_fetched", self.download_totals["fetched"]), total_orders_saved=self.download_totals["saved"], skipped=self.download_totals["skipped"])
            result["finished_at"] = time_text(now_local())
            self.set_config("last_result", json.dumps(result, ensure_ascii=False))
            self.db.commit()
            return result
