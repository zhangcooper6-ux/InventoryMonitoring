"""Read-only virtual SKU mapping list and filtered CSV export."""
import csv
import io
import re
from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field
from sqlalchemy import or_
from sqlalchemy.orm import Session

from core.database import get_db, SessionLocal
from models.entities import MabangSkuMaster as Master, MabangVirtualSku as Alias

router = APIRouter(prefix="/api/reconcile/mabang-virtual-skus", tags=["马帮虚拟SKU"])
MAX_BATCH_SKUS = 500


class VirtualSkuFilters(BaseModel):
    virtual_sku: str = Field(default="", max_length=65000)
    stock_sku: str = Field(default="", max_length=65000)
    name: str = Field(default="", max_length=256)


class VirtualSkuQuery(VirtualSkuFilters):
    page: int = Field(default=1, ge=1)
    page_size: int = Field(default=50, ge=1, le=200)


def parse_sku_filter(value, label):
    # Spaces occur inside real virtual SKUs; only explicit separators split codes.
    codes = list(dict.fromkeys(code.strip() for code in re.split(r"[\r\n\t,，;；]+", value) if code.strip()))
    if len(codes) > MAX_BATCH_SKUS:
        raise HTTPException(400, f"{label}每次最多查询{MAX_BATCH_SKUS}个编码")
    if any(len(code) > 128 for code in codes):
        raise HTTPException(400, f"{label}编码不能超过128个字符")
    return codes


def virtual_sku_query(db, virtual_sku="", stock_sku="", name=""):
    query = db.query(
        Alias.id, Alias.master_id, Alias.virtual_sku, Master.stock_sku,
        Master.name_cn, Master.name_en, Master.sync_time,
    ).join(Master, Master.id == Alias.master_id)
    for value, field, label in ((virtual_sku, Alias.virtual_sku, "虚拟SKU"), (stock_sku, Master.stock_sku, "库存SKU")):
        codes = parse_sku_filter(value, label)
        if len(codes) > 1:
            query = query.filter(field.in_(codes))
        elif codes:
            query = query.filter(field.contains(codes[0], autoescape=True))
    if name.strip():
        query = query.filter(or_(
            Master.name_cn.contains(name.strip(), autoescape=True),
            Master.name_en.contains(name.strip(), autoescape=True),
        ))
    return query


def filtered_virtual_skus(
    virtual_sku: str = Query("", max_length=65000),
    stock_sku: str = Query("", max_length=65000),
    name: str = Query("", max_length=256),
    db: Session = Depends(get_db),
):
    return virtual_sku_query(db, virtual_sku, stock_sku, name)


def ordered_virtual_skus(query):
    return query.order_by(Alias.virtual_sku, Master.stock_sku, Alias.id)


@router.get("")
def list_virtual_skus(
    page: int = Query(1, ge=1), page_size: int = Query(50, ge=1, le=200),
    query=Depends(filtered_virtual_skus),
):
    total = query.count()
    rows = ordered_virtual_skus(query).offset((page - 1) * page_size).limit(page_size).all()
    return {"total": total, "page": page, "page_size": page_size, "items": [dict(row._mapping) for row in rows]}


@router.get("/export")
def export_virtual_skus(query=Depends(filtered_virtual_skus)):
    query = ordered_virtual_skus(query)

    def cell(value):
        if isinstance(value, datetime):
            return value.strftime("%Y-%m-%d %H:%M:%S")
        if isinstance(value, str) and value.lstrip().startswith(("=", "+", "-", "@", "\t", "\r", "\n")):
            return "'" + value
        return value

    def generate():
        output = io.StringIO(newline="")
        writer = csv.writer(output)
        yield "\ufeff"
        writer.writerow(["虚拟SKU", "库存SKU", "商品名称", "英文名称", "主档同步时间"])
        yield output.getvalue()
        output.seek(0)
        output.truncate(0)
        # Own the streaming session so the response does not depend on the
        # request dependency's session remaining open after headers are sent.
        with SessionLocal() as export_db:
            for row in query.with_session(export_db).yield_per(500):
                writer.writerow([cell(row.virtual_sku), cell(row.stock_sku), cell(row.name_cn or row.name_en), cell(row.name_en), cell(row.sync_time)])
                yield output.getvalue()
                output.seek(0)
                output.truncate(0)

    filename = f"mabang_virtual_skus_{datetime.now():%Y%m%d_%H%M%S}.csv"
    return StreamingResponse(generate(), media_type="text/csv; charset=utf-8", headers={
        "Content-Disposition": f'attachment; filename="{filename}"',
    })


@router.post("/query")
def query_virtual_skus(payload: VirtualSkuQuery, db: Session = Depends(get_db)):
    query = virtual_sku_query(db, payload.virtual_sku, payload.stock_sku, payload.name)
    return list_virtual_skus(payload.page, payload.page_size, query)


@router.post("/export")
def export_virtual_sku_batch(payload: VirtualSkuFilters, db: Session = Depends(get_db)):
    return export_virtual_skus(virtual_sku_query(db, **payload.model_dump()))
