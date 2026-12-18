"""Locad return mirrors, downloads and account-scoped watermark management."""
import csv
import io
import json
import re
from datetime import datetime
from typing import Literal, Optional

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field
from sqlalchemy import func, or_, and_
from sqlalchemy.orm import Session, defer

from config.settings import settings
from core.database import get_db, SessionLocal
from models.entities import LocadReturnOrder as Order, LocadReturnOrderItem as Item, LocadReturnDownload
from services.locad_return_service import LocadReturnService, LocadSyncBusy, now_local, parse_time, time_text
from services.locad_return_download import execute_download, start_download, download_snapshot, latest_download, mark_interrupted

router = APIRouter(prefix="/api/reconcile/locad/return-orders", tags=["Locad退货订单"])
config_router = APIRouter(prefix="/api/config/locad-return-orders", tags=["Locad退货水位线"])


def json_value(value):
    if not value:
        return None
    try:
        return json.loads(value)
    except (ValueError, TypeError):
        return value


def serialize(row):
    return {col.name: time_text(value) if isinstance(value, datetime) else value
            for col in row.__table__.columns if col.name != "raw_data"
            for value in [getattr(row, col.name)]}


def checked_time(value):
    try:
        return parse_time(value)
    except (ValueError, TypeError):
        raise HTTPException(400, "时间格式无效") from None


def filtered_orders(
    keyword: str = "", sku: str = "", warehouse: str = "", status: str = "", marketplace: str = "",
    time_field: Literal["created_datetime", "updated_datetime", "return_completed_on"] = "created_datetime",
    start_time: str = "", end_time: str = "", db: Session = Depends(get_db),
):
    service = LocadReturnService(db)
    query = db.query(Order).options(defer(Order.raw_data)).filter(*service.scope(Order))
    terms = list(dict.fromkeys(term for term in re.split(r"[\s,，;；]+", keyword.strip()) if term))
    if terms:
        if len(terms) > 200:
            raise HTTPException(400, "每次最多查询200个单号")
        fields = (Order.marketplace_return_number, Order.wms_order_number, Order.wms_order_id,
                  Order.original_order_number, Order.tracking_numbers)
        if len(terms) == 1:
            clauses = [field.contains(terms[0], autoescape=True) for field in fields]
        else:
            clauses = [field.in_(terms) for field in fields]
        ids = [int(term) for term in terms if term.isdecimal() and len(term) <= 19 and int(term) <= 9223372036854775807]
        if ids:
            clauses.append(Order.locad_id.in_(ids))
        query = query.filter(or_(*clauses))
    if sku.strip():
        query = query.filter(db.query(Item.id).filter(
            *service.scope(Item), Item.locad_id == Order.locad_id, Item.sku.contains(sku.strip(), autoescape=True),
        ).exists())
    if warehouse:
        query = query.filter(Order.warehouse_id == ("" if warehouse == "UNASSIGNED" else warehouse))
    if status:
        query = query.filter(Order.warehouse_status == status)
    if marketplace:
        query = query.filter(Order.marketplace.contains(marketplace, autoescape=True))
    start, end = checked_time(start_time), checked_time(end_time)
    if start and end and start > end:
        raise HTTPException(400, "开始时间不能晚于结束时间")
    field = getattr(Order, time_field)
    if start:
        query = query.filter(field >= start)
    if end:
        query = query.filter(field <= end)
    return query


@router.get("")
def list_orders(page: int = Query(1, ge=1), page_size: int = Query(50, ge=1, le=200), query=Depends(filtered_orders)):
    total, expected, received = query.with_entities(func.count(Order.id), func.sum(Order.expected_quantity), func.sum(Order.received_quantity)).one()
    rows = query.order_by(Order.created_datetime.desc(), Order.locad_id.desc()).offset((page - 1) * page_size).limit(page_size).all()
    return {"total": total, "page": page, "page_size": page_size, "items": [serialize(row) for row in rows],
            "expected_quantity": expected or 0, "received_quantity": received or 0,
            "source": {"system_code": "LOCAD", "supplier_code": settings.locad.supplier_code,
                       "supplier_name": settings.locad.supplier_name, "brand_id": settings.locad.brand_id,
                       "warehouses": settings.locad.warehouses, "timezone": "Asia/Shanghai"}}


@router.get("/export")
def export_orders(detail: bool = False, query=Depends(filtered_orders)):
    head_fields = ["locad_id", "supplier_code", "system_code", "brand_id", "marketplace_return_number", "wms_order_number", "original_order_number",
                   "warehouse_id", "warehouse_name", "marketplace", "warehouse_status", "marketplace_status", "mapped_status",
                   "expected_quantity", "received_quantity", "tracking_numbers", "created_datetime", "updated_datetime", "return_completed_on", "sync_time"]
    head_titles = ["Locad ID", "供应商编码", "海外仓系统", "品牌ID", "平台退货单号", "仓库退货单号", "原订单号", "仓库ID", "仓库名称", "店铺",
                   "仓库状态", "平台状态", "平台映射状态", "应收数量", "实收数量", "运单号", "创建时间(北京时间)", "更新时间(北京时间)", "完成时间(北京时间)", "同步时间(北京时间)"]
    item_fields = ["detail_kind", "line_id", "sku", "sku_type", "return_quantity", "purchased_quantity", "received_quantity", "return_reason", "status", "cost_price", "currency"]
    item_titles = ["明细来源", "明细ID", "SKU", "SKU类型", "申请退货数量", "原购数量", "明细实收数量", "退货原因", "明细状态", "成本单价", "币种"]
    if detail:
        query = query.add_entity(Item).options(defer(Item.raw_data)).outerjoin(Item, and_(Item.locad_id == Order.locad_id, Item.supplier_code == Order.supplier_code, Item.brand_id == Order.brand_id))
    query = query.order_by(Order.created_datetime.desc(), Order.locad_id.desc())

    def cell(value):
        if isinstance(value, datetime):
            return time_text(value)
        if isinstance(value, str) and value.startswith(("=", "+", "-", "@", "\t", "\r")):
            return "'" + value
        return value

    def generate():
        output = io.StringIO(newline="")
        writer = csv.writer(output)
        yield "\ufeff"
        writer.writerow(head_titles + (item_titles if detail else []))
        yield output.getvalue()
        output.seek(0)
        output.truncate(0)
        with SessionLocal() as export_db:
            for record in query.with_session(export_db).yield_per(500):
                head, item = record if detail else (record, None)
                values = [cell(getattr(head, f)) for f in head_fields]
                if detail:
                    values += [cell(getattr(item, f)) if item else "" for f in item_fields]
                writer.writerow(values)
                yield output.getvalue()
                output.seek(0)
                output.truncate(0)

    filename = "locad_return_items.csv" if detail else "locad_return_orders.csv"
    return StreamingResponse(generate(), media_type="text/csv; charset=utf-8", headers={"Content-Disposition": f'attachment; filename="{filename}"'})


class SyncRequest(BaseModel):
    mode: Literal["incremental", "history", "orders"] = "incremental"
    start_time: Optional[str] = None
    end_time: Optional[str] = None
    orders: str = Field(default="", max_length=10000)
    max_slices: int = Field(default=20, ge=1, le=100)


@router.post("/sync")
def sync_orders(payload: SyncRequest, db: Session = Depends(get_db)):
    if not settings.locad.enabled:
        raise HTTPException(400, "Locad 对接未启用")
    service = LocadReturnService(db)
    try:
        return execute_download(service, payload.model_dump())
    except LocadSyncBusy as exc:
        raise HTTPException(409, str(exc)) from None
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from None


@router.post("/downloads", status_code=202)
def create_download(payload: SyncRequest, db: Session = Depends(get_db)):
    if not settings.locad.enabled:
        raise HTTPException(400, "Locad 对接未启用")
    try:
        return start_download(LocadReturnService(db), payload.model_dump())
    except LocadSyncBusy as exc:
        raise HTTPException(409, str(exc)) from None
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from None


@router.get("/downloads/latest")
def get_latest_download(db: Session = Depends(get_db)):
    row = mark_interrupted(db, latest_download(LocadReturnService(db)))
    return download_snapshot(row) if row else None


@router.get("/downloads/{task_id}")
def get_download(task_id: str, db: Session = Depends(get_db)):
    service = LocadReturnService(db)
    row = db.query(LocadReturnDownload).filter(*service.scope(LocadReturnDownload), LocadReturnDownload.id == task_id).first()
    if row is None:
        raise HTTPException(404, "未找到当前Locad账户的下载任务")
    return download_snapshot(mark_interrupted(db, row))


@router.get("/{locad_id}/details")
def order_details(locad_id: int, db: Session = Depends(get_db)):
    service = LocadReturnService(db)
    row = db.query(Order).filter(*service.scope(Order), Order.locad_id == locad_id).first()
    if row is None:
        raise HTTPException(404, "未找到当前Locad账户的退货单")
    items = db.query(Item).filter(*service.scope(Item), Item.locad_id == locad_id).order_by(Item.id).all()
    return {"order": serialize(row), "marketplace_items": [serialize(i) for i in items if i.detail_kind == "MARKETPLACE"],
            "warehouse_items": [serialize(i) for i in items if i.detail_kind == "WAREHOUSE"], "raw_data": json_value(row.raw_data)}


@config_router.get("/watermark")
def watermark(db: Session = Depends(get_db)):
    return LocadReturnService(db).watermark()


class WatermarkRequest(BaseModel):
    initial_base_time: Optional[str] = None
    safety_buffer_seconds: int = Field(default=600, ge=0, le=7200)
    max_chunk_hours: float = Field(default=24, gt=0, le=168)


@config_router.post("/watermark")
def save_watermark(payload: WatermarkRequest, db: Session = Depends(get_db)):
    service = LocadReturnService(db)
    base = checked_time(payload.initial_base_time)
    if base and base > now_local():
        raise HTTPException(400, "起始基准不能晚于当前时间")
    try:
        with service.sync_lock():
            service.set_config("initial_base_time", time_text(base))
            service.set_config("safety_buffer_seconds", payload.safety_buffer_seconds)
            service.set_config("max_chunk_hours", payload.max_chunk_hours)
            db.commit()
            return service.watermark()
    except LocadSyncBusy as exc:
        raise HTTPException(409, str(exc)) from None


@config_router.post("/watermark/reset")
def reset_watermark(to_base_time: bool = True, db: Session = Depends(get_db)):
    service = LocadReturnService(db)
    try:
        with service.sync_lock():
            base = service.get_config("initial_base_time") if to_base_time else ""
            service.set_config("sync_watermark", base)
            db.commit()
            return service.watermark()
    except LocadSyncBusy as exc:
        raise HTTPException(409, str(exc)) from None
