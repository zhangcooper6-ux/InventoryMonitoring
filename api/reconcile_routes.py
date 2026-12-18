from fastapi import APIRouter, Depends, Query, BackgroundTasks, Response, HTTPException, UploadFile, File, Form
from fastapi.responses import StreamingResponse
from sqlalchemy.orm import Session
import io
import csv
import json
import re
from typing import Optional, List, Union, Dict, Any
from datetime import datetime, timedelta
import time
from sqlalchemy import text, or_, func, case

from core.database import get_db
from models.entities import (
    MabangInventory, TargetInventory,
    ReconciliationBatch, ReconciliationDetail,
    MabangSkuMaster, MabangVirtualSku, TargetProduct, MabangWarehouseMaster,
    PhysicalWarehouseMapping, MabangInventoryOrder, MabangInventoryOrderItem,
    MabangReturnOrder, MabangReturnOrderItem,
    YuancangReturnOrder, YuancangReturnOrderDetail, YuancangReturnOrderCheckDetail,
    MabangFbaShipment, MabangFbaShipmentItem,
    MabangStorageLog, YuancangStockLog,
    ZtoReturnOrder, ZtoReturnOrderItem, ZtoReturnImportLog,
    MabangFulfilledShipment, SystemConfig
)
from pydantic import BaseModel
from services.sync_service import SyncService
from services.reconcile_service import ReconcileService
from adapters.factory import AdapterFactory
from adapters.locad_adapter import LocadAPIError
from core.warehouse_sources import resolve_target_supplier

router = APIRouter(prefix="/api/reconcile", tags=["库存同步与差异核对"])

@router.post("/trigger-sync")
def trigger_sync(background_tasks: BackgroundTasks, db: Session = Depends(get_db)):
    """触发全量/当前配置库存同步"""
    service = SyncService(db)
    result = service.sync_all_active_warehouses()
    return {"message": "Sync triggered successfully", "result": result}

@router.post("/trigger-reconcile")
def trigger_reconcile(supplier_code: Optional[str] = None, mabang_warehouse_id: Optional[str] = None, db: Session = Depends(get_db)):
    """手动触发差异对账"""
    service = ReconcileService(db)
    batch = service.execute_reconciliation(
        trigger_type="MANUAL",
        supplier_code=supplier_code,
        mabang_warehouse_id=mabang_warehouse_id
    )
    return {
        "message": "Reconciliation completed",
        "batch_no": batch.batch_no,
        "total_sku": batch.total_sku_count,
        "diff_sku": batch.diff_sku_count,
        "match_sku": batch.match_sku_count,
        "status": batch.status
    }

@router.get("/batches")
def list_batches(limit: int = 20, db: Session = Depends(get_db)):
    """查询核对批次历史"""
    return db.query(ReconciliationBatch).order_by(ReconciliationBatch.id.desc()).limit(limit).all()

@router.get("/details")
def list_details(
    batch_no: Optional[str] = None,
    supplier_code: Optional[str] = None,
    target_system: Optional[str] = None,
    target_warehouse_code: Optional[str] = None,
    diff_status: Optional[str] = None,
    is_abnormal: Optional[int] = None,
    sku: Optional[str] = None,
    min_diff_stock: Optional[int] = None,
    max_diff_stock: Optional[int] = None,
    page: int = 1,
    page_size: int = 50,
    db: Session = Depends(get_db)
):
    """查询核对差异明细报表"""
    q = db.query(ReconciliationDetail)
    if batch_no:
        q = q.filter(ReconciliationDetail.batch_no == batch_no)
    if supplier_code:
        q = q.filter(ReconciliationDetail.supplier_code == supplier_code)
    if target_system:
        q = q.filter(ReconciliationDetail.target_system == target_system.strip().upper())
    if target_warehouse_code:
        tw_val = target_warehouse_code.strip()
        if ":" in tw_val:
            sys_part, code_part = tw_val.split(":", 1)
            if sys_part.strip():
                q = q.filter(ReconciliationDetail.target_system == sys_part.strip().upper())
            if code_part.strip():
                q = q.filter(ReconciliationDetail.target_warehouse_code == code_part.strip())
        else:
            q = q.filter(ReconciliationDetail.target_warehouse_code == tw_val)
    if diff_status:
        q = q.filter(ReconciliationDetail.diff_status == diff_status)
    if is_abnormal is not None:
        q = q.filter(ReconciliationDetail.is_abnormal == is_abnormal)
    if sku:
        q = q.filter((ReconciliationDetail.mabang_sku.like(f"%{sku}%")) | (ReconciliationDetail.target_sku.like(f"%{sku}%")))
    if min_diff_stock is not None:
        q = q.filter(ReconciliationDetail.diff_stock_qty >= min_diff_stock)
    if max_diff_stock is not None:
        q = q.filter(ReconciliationDetail.diff_stock_qty <= max_diff_stock)

    total = q.count()
    items = q.order_by(ReconciliationDetail.diff_stock_rate.desc(), ReconciliationDetail.id.desc()).offset((page - 1) * page_size).limit(page_size).all()
    
    return {
        "total": total,
        "page": page,
        "page_size": page_size,
        "items": items
    }

@router.get("/details/export")
def export_reconciliation_details(
    batch_no: Optional[str] = None,
    supplier_code: Optional[str] = None,
    target_system: Optional[str] = None,
    target_warehouse_code: Optional[str] = None,
    diff_status: Optional[str] = None,
    is_abnormal: Optional[int] = None,
    sku: Optional[str] = None,
    min_diff_stock: Optional[int] = None,
    max_diff_stock: Optional[int] = None,
    db: Session = Depends(get_db)
):
    """
    导出差异分析与报表明细为 CSV (UTF-8 with BOM 兼容 Excel 打开无乱码)
    """
    q = db.query(ReconciliationDetail)
    if not batch_no:
        latest_batch = db.query(ReconciliationBatch.batch_no).order_by(ReconciliationBatch.id.desc()).first()
        if latest_batch:
            batch_no = latest_batch[0]
    if batch_no:
        q = q.filter(ReconciliationDetail.batch_no == batch_no)
    if supplier_code:
        q = q.filter(ReconciliationDetail.supplier_code == supplier_code)
    if target_system:
        q = q.filter(ReconciliationDetail.target_system == target_system.strip().upper())
    if target_warehouse_code:
        tw_val = target_warehouse_code.strip()
        if ":" in tw_val:
            sys_part, code_part = tw_val.split(":", 1)
            if sys_part.strip():
                q = q.filter(ReconciliationDetail.target_system == sys_part.strip().upper())
            if code_part.strip():
                q = q.filter(ReconciliationDetail.target_warehouse_code == code_part.strip())
        else:
            q = q.filter(ReconciliationDetail.target_warehouse_code == tw_val)
    if diff_status:
        q = q.filter(ReconciliationDetail.diff_status == diff_status)
    if is_abnormal is not None:
        q = q.filter(ReconciliationDetail.is_abnormal == is_abnormal)
    if sku:
        q = q.filter((ReconciliationDetail.mabang_sku.like(f"%{sku}%")) | (ReconciliationDetail.target_sku.like(f"%{sku}%")))
    if min_diff_stock is not None:
        q = q.filter(ReconciliationDetail.diff_stock_qty >= min_diff_stock)
    if max_diff_stock is not None:
        q = q.filter(ReconciliationDetail.diff_stock_qty <= max_diff_stock)

    items = q.order_by(ReconciliationDetail.diff_stock_rate.desc(), ReconciliationDetail.id.desc()).all()

    STATUS_CN = {
        "DIFF": "存在差异",
        "MATCHED": "完全一致",
        "ONLY_MABANG": "仅马帮有",
        "ONLY_TARGET": "仅海外仓有"
    }

    output = io.StringIO()
    output.write('\ufeff')  # UTF-8 BOM
    writer = csv.writer(output)

    # 写入表头
    writer.writerow([
        "核对批次号", "状态", "供应商编码",
        "马帮仓库ID", "马帮仓库名称", "下游系统", "下游海外仓编码",
        "马帮SKU", "下游海外仓SKU", "商品名称",
        "换算倍数(Ratio)",
        "马帮实际在库数", "马帮可用库存", "马帮待发库存",
        "海外仓原始在库数", "海外仓原始可用数", "海外仓原始占用数",
        "折算后海外仓在库数", "折算后海外仓可用数", "折算后海外仓占用数",
        "在库差异量", "在库差异率",
        "可用差异量", "可用差异率",
        "是否异常", "核对生成时间"
    ])

    for it in items:
        status_text = STATUS_CN.get(it.diff_status, it.diff_status or "")
        stock_rate_str = f"{(float(it.diff_stock_rate or 0) * 100):.2f}%"
        avail_rate_str = f"{(float(it.diff_available_rate or 0) * 100):.2f}%"

        writer.writerow([
            f"\t{it.batch_no or ''}",
            status_text,
            it.supplier_code or "",
            f"\t{it.mabang_warehouse_id or ''}",
            it.mabang_warehouse_name or "",
            it.target_system or "",
            f"\t{it.target_warehouse_code or ''}",
            f"\t{it.mabang_sku or ''}",
            f"\t{it.target_sku or ''}",
            it.sku_name or "",
            float(it.ratio or 1.0),
            it.mabang_stock_qty or 0,
            it.mabang_available_qty or 0,
            it.mabang_waiting_qty or 0,
            it.raw_target_inventory_qty if it.raw_target_inventory_qty is not None else (it.target_inventory_qty or 0),
            it.raw_target_available_qty if it.raw_target_available_qty is not None else (it.target_available_qty or 0),
            it.raw_target_occupy_qty if it.raw_target_occupy_qty is not None else (it.target_occupy_qty or 0),
            it.target_inventory_qty or 0,
            it.target_available_qty or 0,
            it.target_occupy_qty or 0,
            it.diff_stock_qty or 0,
            stock_rate_str,
            it.diff_available_qty or 0,
            avail_rate_str,
            "是" if it.is_abnormal else "否",
            it.created_at.strftime("%Y-%m-%d %H:%M:%S") if it.created_at else ""
        ])

    csv_data = output.getvalue()
    batch_suffix = f"_{batch_no}" if batch_no else ""
    filename = f"reconciliation_diff_report{batch_suffix}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"

    return StreamingResponse(
        io.BytesIO(csv_data.encode('utf-8-sig')),
        media_type="text/csv",
        headers={
            "Content-Disposition": f"attachment; filename={filename}",
            "Access-Control-Expose-Headers": "Content-Disposition"
        }
    )

@router.get("/mabang-inventory/warehouses")
def get_mabang_inventory_warehouses(db: Session = Depends(get_db)):
    """获取马帮源库存中所有不重复的仓库列表（供多选/搜索下拉使用）"""
    records = db.query(MabangInventory.warehouse_id, MabangInventory.warehouse_name).distinct().all()
    res = []
    seen = set()
    for wid, wname in records:
        if wid and wid not in seen:
            seen.add(wid)
            res.append({"warehouse_id": wid, "warehouse_name": wname or wid})
    return res

@router.get("/mabang-inventory")
def list_mabang_inventory(
    supplier_code: Optional[str] = None,
    warehouse_id: Optional[str] = None,
    warehouse_name: Optional[str] = None,
    sku: Optional[str] = None,
    sync_time_start: Optional[str] = None,
    sync_time_end: Optional[str] = None,
    stock_min: Optional[int] = None,
    stock_max: Optional[int] = None,
    available_min: Optional[int] = None,
    available_max: Optional[int] = None,
    transit_min: Optional[int] = None,
    transit_max: Optional[int] = None,
    waiting_min: Optional[int] = None,
    waiting_max: Optional[int] = None,
    page: int = 1,
    page_size: int = 50,
    db: Session = Depends(get_db)
):
    """
    查询马帮源库存镜像数据：
    - 支持仓库多选（逗号或空格分隔ID）、仓库名称模糊搜索
    - 支持SKU/商品名称批量查询（换行、逗号或空格隔开）及模糊匹配
    - 支持同步时间范围筛选 (sync_time_start ~ sync_time_end)
    - 支持在库、可用、在途、待发库存数量区间筛选
    - 支持翻页分页
    """
    q = db.query(MabangInventory).outerjoin(MabangSkuMaster, MabangInventory.sku == MabangSkuMaster.stock_sku)
    if supplier_code:
        q = q.filter(MabangInventory.supplier_code == supplier_code)

    # 仓库条件：支持多选（如 1078401,1086346）与仓库名称模糊搜索
    if warehouse_id:
        wh_ids = [w.strip() for w in warehouse_id.replace("，", ",").split(",") if w.strip()]
        if len(wh_ids) == 1:
            q = q.filter((MabangInventory.warehouse_id == wh_ids[0]) | (MabangInventory.warehouse_name.like(f"%{wh_ids[0]}%")))
        elif len(wh_ids) > 1:
            q = q.filter(MabangInventory.warehouse_id.in_(wh_ids))

    if warehouse_name:
        q = q.filter(MabangInventory.warehouse_name.like(f"%{warehouse_name.strip()}%"))

    # SKU与商品名称：支持批量查询（空格、换行、逗号分割的多个SKU精准匹配或单个模糊匹配）
    raw_tokens = []
    if sku:
        sku_clean = sku.replace("\r\n", "\n").replace("\r", "\n").replace("，", ",")
        # 拆分多个关键词
        for line in sku_clean.split("\n"):
            for seg in line.split(","):
                for token in seg.split():
                    if token.strip():
                        raw_tokens.append(token.strip())

        # 若查询具体 SKU 且本地镜像尚未同步该 SKU（例如长期无出入库变动的静态库存商品），自动按 stockSkus 实时补拉马帮接口入库
        if raw_tokens and page == 1 and len(raw_tokens) <= 100:
            existing_skus = {
                r[0] for r in db.query(MabangInventory.sku).filter(MabangInventory.sku.in_(raw_tokens)).distinct().all() if r[0]
            }
            missing_tokens = [tk for tk in raw_tokens if tk not in existing_skus]
            if missing_tokens:
                try:
                    SyncService(db).sync_mabang_inventory_by_skus(
                        skus=missing_tokens,
                        warehouse_id="",
                        supplier_code=supplier_code or "SUP_MABANG",
                        batch_size=50
                    )
                except Exception:
                    pass

        if len(raw_tokens) > 1:
            # 批量精确或模糊匹配：如果输入多个SKU编号，支持IN匹配，或者名称匹配
            conds = [MabangInventory.sku.in_(raw_tokens)]
            for tk in raw_tokens:
                conds.append(MabangInventory.sku_name.like(f"%{tk}%"))
                conds.append(MabangSkuMaster.name_cn.like(f"%{tk}%"))
            from sqlalchemy import or_
            q = q.filter(or_(*conds))
        elif len(raw_tokens) == 1:
            single = raw_tokens[0]
            from sqlalchemy import or_
            q = q.filter(or_(
                MabangInventory.sku.like(f"%{single}%"),
                MabangInventory.sku_name.like(f"%{single}%"),
                MabangSkuMaster.name_cn.like(f"%{single}%")
            ))

    # 同步时间范围
    if sync_time_start:
        q = q.filter(MabangInventory.sync_time >= sync_time_start.strip())
    if sync_time_end:
        # 如果只输入了日期 如 2026-09-11，则匹配到当天结束 23:59:59
        end_val = sync_time_end.strip()
        if len(end_val) == 10:
            end_val += " 23:59:59"
        q = q.filter(MabangInventory.sync_time <= end_val)

    # 数量区间查询条件
    if stock_min is not None:
        q = q.filter(MabangInventory.stock_quantity >= stock_min)
    if stock_max is not None:
        q = q.filter(MabangInventory.stock_quantity <= stock_max)
    
    if available_min is not None:
        q = q.filter(MabangInventory.available_quantity >= available_min)
    if available_max is not None:
        q = q.filter(MabangInventory.available_quantity <= available_max)
        
    if transit_min is not None:
        q = q.filter(MabangInventory.transit_quantity >= transit_min)
    if transit_max is not None:
        q = q.filter(MabangInventory.transit_quantity <= transit_max)
        
    if waiting_min is not None:
        q = q.filter(MabangInventory.waiting_quantity >= waiting_min)
    if waiting_max is not None:
        q = q.filter(MabangInventory.waiting_quantity <= waiting_max)
    
    # 与 SKU 主档关联获取权威品名
    from sqlalchemy import func
    resolved_name_expr = func.coalesce(MabangSkuMaster.name_cn, MabangInventory.sku_name)

    total = q.count()
    rows = q.add_columns(resolved_name_expr.label("resolved_sku_name"))\
            .order_by(MabangInventory.id.desc())\
            .offset((page - 1) * page_size)\
            .limit(page_size)\
            .all()

    items = []
    for inv, resolved_name in rows:
        item_dict = {
            "id": inv.id,
            "supplier_code": inv.supplier_code,
            "warehouse_id": inv.warehouse_id,
            "warehouse_name": inv.warehouse_name,
            "sku": inv.sku,
            "sku_name": resolved_name or inv.sku or "-",
            "stock_quantity": inv.stock_quantity,
            "waiting_quantity": inv.waiting_quantity,
            "available_quantity": inv.available_quantity,
            "transit_quantity": inv.transit_quantity,
            "sync_time": inv.sync_time.isoformat() if inv.sync_time else None,
            "raw_data": inv.raw_data
        }
        items.append(item_dict)

    return {"total": total, "page": page, "page_size": page_size, "items": items}

@router.get("/target-inventory/warehouses")
def get_target_inventory_warehouses(
    system_code: Optional[str] = None,
    supplier_code: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """获取海外仓源库存中所有不重复的仓库列表（供前端下拉筛选，支持按系统/供应商过滤）"""
    q = db.query(
        TargetInventory.warehouse_code,
        TargetInventory.warehouse_name,
        TargetInventory.country,
        TargetInventory.system_code,
        TargetInventory.supplier_code,
    )
    if system_code:
        q = q.filter(TargetInventory.system_code == system_code.strip().upper())
    if supplier_code:
        q = q.filter(TargetInventory.supplier_code == supplier_code.strip())
    records = q.distinct().all()
    res = []
    seen = set()
    for wcode, wname, country, scode, sup_code in records:
        key = (sup_code or "", scode or "", wcode or "")
        if wcode and key not in seen:
            seen.add(key)
            default_prefix = {"ZTO_AP": "ZTO", "YUANCANG": "YC", "LOCAD": "LOCAD"}.get(scode, scode)
            res.append({
                "warehouse_code": wcode,
                "warehouse_name": wname or f"{default_prefix}-{wcode}",
                "country": country or "",
                "system_code": scode,
                "supplier_code": sup_code,
            })
    return res

@router.get("/target-inventory")
def list_target_inventory(
    supplier_code: Optional[str] = None,
    warehouse_code: Optional[str] = None,
    warehouse_name: Optional[str] = None,
    country: Optional[str] = None,
    system_code: Optional[str] = None,
    sku: Optional[str] = None,
    page: int = 1,
    page_size: int = 50,
    db: Session = Depends(get_db)
):
    """查询下游海外仓源库存镜像数据（支持仓库编码、仓库名称、国家过滤、SKU/品名模糊与批量搜索、分页）"""
    q = db.query(TargetInventory)
    if supplier_code:
        q = q.filter(TargetInventory.supplier_code == supplier_code)
    if warehouse_code:
        q = q.filter(TargetInventory.warehouse_code == warehouse_code)
    if warehouse_name:
        q = q.filter(TargetInventory.warehouse_name.like(f"%{warehouse_name.strip()}%"))
    if country:
        q = q.filter(TargetInventory.country == country.upper())
    if system_code:
        q = q.filter(TargetInventory.system_code == system_code)
    if sku:
        raw_tokens = [t.strip() for t in sku.replace(",", " ").split() if t.strip()]
        if len(raw_tokens) > 1:
            from sqlalchemy import or_
            conds = []
            for t in raw_tokens:
                conds.append(TargetInventory.target_sku.like(f"%{t}%"))
                conds.append(TargetInventory.sku_name.like(f"%{t}%"))
            q = q.filter(or_(*conds))
        elif len(raw_tokens) == 1:
            single = raw_tokens[0]
            q = q.filter((TargetInventory.target_sku.like(f"%{single}%")) | (TargetInventory.sku_name.like(f"%{single}%")))
    
    total = q.count()
    items = q.order_by(TargetInventory.id.desc()).offset((page - 1) * page_size).limit(page_size).all()
    return {"total": total, "page": page, "page_size": page_size, "items": items}

@router.get("/mabang-skus")
def list_mabang_skus(
    sales_sku: Optional[str] = None,
    stock_sku: Optional[str] = None,
    sku_keyword: Optional[str] = None,
    keyword: Optional[str] = None,
    name: Optional[str] = None,
    status: Optional[int] = None,
    has_battery: Optional[int] = None,
    page: int = 1,
    page_size: int = 50,
    virtual_sku: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """查询主档及虚拟SKU；虚拟编码支持精准反查或综合搜索。"""
    q = db.query(MabangSkuMaster)
    
    if sales_sku:
        raw_tokens = [t.strip() for t in sales_sku.replace(",", " ").split() if t.strip()]
        if len(raw_tokens) > 1:
            from sqlalchemy import or_
            q = q.filter(or_(*[MabangSkuMaster.sales_sku.like(f"%{t}%") for t in raw_tokens]))
        elif len(raw_tokens) == 1:
            q = q.filter(MabangSkuMaster.sales_sku.like(f"%{raw_tokens[0]}%"))

    if stock_sku:
        raw_tokens = [t.strip() for t in stock_sku.replace(",", " ").split() if t.strip()]
        if len(raw_tokens) > 1:
            from sqlalchemy import or_
            q = q.filter(or_(*[MabangSkuMaster.stock_sku.like(f"%{t}%") for t in raw_tokens]))
        elif len(raw_tokens) == 1:
            q = q.filter(MabangSkuMaster.stock_sku.like(f"%{raw_tokens[0]}%"))

    if virtual_sku:
        q = q.filter(db.query(MabangVirtualSku.id).filter(
            MabangVirtualSku.master_id == MabangSkuMaster.id,
            MabangVirtualSku.virtual_sku == virtual_sku.strip(),
        ).exists())

    search_kw = (sku_keyword or keyword or "").strip()
    if search_kw:
        raw_tokens = [t.strip() for t in search_kw.replace(",", " ").split() if t.strip()]
        if len(raw_tokens) > 1:
            from sqlalchemy import or_
            conds = []
            for t in raw_tokens:
                conds.append(MabangSkuMaster.sales_sku.like(f"%{t}%"))
                conds.append(MabangSkuMaster.stock_sku.like(f"%{t}%"))
                conds.append(MabangSkuMaster.original_sku.like(f"%{t}%"))
                conds.append(MabangSkuMaster.name_cn.like(f"%{t}%"))
                conds.append(db.query(MabangVirtualSku.id).filter(
                    MabangVirtualSku.master_id == MabangSkuMaster.id,
                    MabangVirtualSku.virtual_sku.contains(t, autoescape=True),
                ).exists())
            q = q.filter(or_(*conds))
        elif len(raw_tokens) == 1:
            single = raw_tokens[0]
            from sqlalchemy import or_
            q = q.filter(or_(
                MabangSkuMaster.sales_sku.like(f"%{single}%"),
                MabangSkuMaster.stock_sku.like(f"%{single}%"),
                MabangSkuMaster.original_sku.like(f"%{single}%"),
                MabangSkuMaster.name_cn.like(f"%{single}%"),
                MabangSkuMaster.name_en.like(f"%{single}%"),
                db.query(MabangVirtualSku.id).filter(
                    MabangVirtualSku.master_id == MabangSkuMaster.id,
                    MabangVirtualSku.virtual_sku.contains(single, autoescape=True),
                ).exists(),
            ))

    if name:
        q = q.filter((MabangSkuMaster.name_cn.like(f"%{name}%")) | (MabangSkuMaster.name_en.like(f"%{name}%")))

    if status is not None:
        q = q.filter(MabangSkuMaster.status == status)

    if has_battery is not None:
        q = q.filter(MabangSkuMaster.has_battery == has_battery)

    total = q.count()
    items = q.order_by(MabangSkuMaster.id.desc()).offset((page - 1) * page_size).limit(page_size).all()
    virtual_codes = {item.id: [] for item in items}
    if virtual_codes:
        rows = db.query(MabangVirtualSku.master_id, MabangVirtualSku.virtual_sku).filter(
            MabangVirtualSku.master_id.in_(virtual_codes),
        ).order_by(MabangVirtualSku.virtual_sku).all()
        for master_id, code in rows:
            virtual_codes[master_id].append(code)
    return {"total": total, "page": page, "page_size": page_size, "items": [
        {**{col.name: getattr(item, col.name) for col in MabangSkuMaster.__table__.columns},
         "virtual_skus": virtual_codes[item.id]} for item in items
    ]}

@router.post("/trigger-sync-sku-master")
def trigger_sync_sku_master(
    sales_sku: Optional[str] = None,
    stock_sku: Optional[str] = None,
    stock_sku_list: Optional[str] = None,
    days_back: int = 30,
    start_time: Optional[str] = None,
    end_time: Optional[str] = None,
    time_field: str = "updateTime",
    api_type: str = "stock-do-search-sku-list-new",
    db: Session = Depends(get_db)
):
    """手动触发拉取马帮 SKU 主档数据 (支持单个/批量SKU，或自定义时间段历史全量同步)"""
    service = SyncService(db)
    result = service.sync_mabang_sku_master(
        sales_sku=sales_sku,
        stock_sku=stock_sku,
        stock_sku_list=stock_sku_list,
        days_back=days_back,
        start_time=start_time,
        end_time=end_time,
        time_field=time_field,
        api_type=api_type
    )
    return {"message": "SKU主档同步处理完成", "result": result}

@router.post("/trigger-sync-target-inventory")
def trigger_sync_target_inventory(
    system_code: str = "YUANCANG",
    warehouse_code: Optional[str] = None,
    supplier_code: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """手动触发同步海外仓源库存 (支持 YUANCANG 元仓 / ZTO_AP 中通亚太，严格隔离供应商)"""
    sys_upper = (system_code or "YUANCANG").strip().upper()
    try:
        resolved_supplier = resolve_target_supplier(sys_upper, supplier_code)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    service = SyncService(db)
    if warehouse_code and warehouse_code.strip():
        wh_clean = warehouse_code.strip()
        try:
            count = service.sync_target_inventory(sys_upper, wh_clean, resolved_supplier)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc))
        except LocadAPIError as exc:
            raise HTTPException(status_code=502, detail=str(exc))
        return {
            "message": f"同步海外仓 [{sys_upper}] {wh_clean} 完成",
            "system_code": sys_upper,
            "supplier_code": resolved_supplier,
            "warehouse_code": wh_clean,
            "synced_count": count,
            "total_synced": count,
        }
    else:
        res = service.sync_target_system_all_warehouses(sys_upper, resolved_supplier)
        return {
            "message": f"全量同步 {sys_upper} 完成",
            **res,
        }

@router.get("/target-products")
def list_target_products(
    supplier_code: Optional[str] = None,
    system_code: Optional[str] = None,
    customer_sku: Optional[str] = None,
    product_sku: Optional[str] = None,
    keyword: Optional[str] = None,
    status: Optional[int] = None,
    main_warehouse_code: Optional[str] = None,
    page: int = 1,
    page_size: int = 50,
    db: Session = Depends(get_db)
):
    """查询下游海外仓通用商品主档列表 (支持多供应商、多海外仓、SKU/品名模糊检索与批量搜索)"""
    from sqlalchemy import or_
    q = db.query(TargetProduct)

    if supplier_code:
        q = q.filter(TargetProduct.supplier_code == supplier_code)
    if system_code:
        q = q.filter(TargetProduct.system_code == system_code)
    if status is not None:
        q = q.filter(TargetProduct.status == status)
    if main_warehouse_code:
        q = q.filter(TargetProduct.main_warehouse_code == main_warehouse_code)

    if customer_sku:
        raw_tokens = [t.strip() for t in customer_sku.replace(",", " ").split() if t.strip()]
        if len(raw_tokens) > 1:
            q = q.filter(or_(*[TargetProduct.customer_sku.like(f"%{t}%") for t in raw_tokens]))
        elif len(raw_tokens) == 1:
            q = q.filter(TargetProduct.customer_sku.like(f"%{raw_tokens[0]}%"))

    if product_sku:
        raw_tokens = [t.strip() for t in product_sku.replace(",", " ").split() if t.strip()]
        if len(raw_tokens) > 1:
            q = q.filter(or_(*[TargetProduct.product_sku.like(f"%{t}%") for t in raw_tokens]))
        elif len(raw_tokens) == 1:
            q = q.filter(TargetProduct.product_sku.like(f"%{raw_tokens[0]}%"))

    search_kw = (keyword or "").strip()
    if search_kw:
        raw_tokens = [t.strip() for t in search_kw.replace(",", " ").split() if t.strip()]
        if len(raw_tokens) > 1:
            conds = []
            for t in raw_tokens:
                conds.append(TargetProduct.customer_sku.like(f"%{t}%"))
                conds.append(TargetProduct.product_sku.like(f"%{t}%"))
                conds.append(TargetProduct.product_cn_name.like(f"%{t}%"))
                conds.append(TargetProduct.product_name.like(f"%{t}%"))
            q = q.filter(or_(*conds))
        elif len(raw_tokens) == 1:
            single = raw_tokens[0]
            q = q.filter(or_(
                TargetProduct.customer_sku.like(f"%{single}%"),
                TargetProduct.product_sku.like(f"%{single}%"),
                TargetProduct.product_cn_name.like(f"%{single}%"),
                TargetProduct.product_name.like(f"%{single}%")
            ))

    total = q.count()
    items = q.order_by(TargetProduct.id.desc()).offset((page - 1) * page_size).limit(page_size).all()
    return {"total": total, "page": page, "page_size": page_size, "items": items}

@router.post("/trigger-sync-target-products")
def trigger_sync_target_products(
    system_code: str = "YUANCANG",
    supplier_code: Optional[str] = None,
    customer_sku: Optional[str] = None,
    warehouse_code: Optional[str] = None,
    update_time_from: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """手动触发同步下游海外仓商品主档 (支持 YUANCANG 元仓 / ZTO_AP 中通亚太)"""
    sys_upper = (system_code or "YUANCANG").strip().upper()
    try:
        supplier_code = resolve_target_supplier(sys_upper, supplier_code)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    service = SyncService(db)
    try:
        res = service.sync_target_products(
            target_system=sys_upper,
            supplier_code=supplier_code,
            customer_sku=customer_sku,
            warehouse_code=warehouse_code,
            update_time_from=update_time_from
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except LocadAPIError as exc:
        raise HTTPException(status_code=502, detail=str(exc))
    return {**res, "message": "海外仓商品主档同步处理完成", "result": res}


@router.get("/mabang-warehouses")
def list_mabang_warehouses(
    warehouse_id: Optional[str] = None,
    name: Optional[str] = None,
    code: Optional[str] = None,
    status: Optional[int] = None,
    type: Optional[int] = None,
    is_default: Optional[int] = None,
    keyword: Optional[str] = None,
    physical_warehouse_code: Optional[str] = None,
    page: int = 1,
    page_size: int = 50,
    db: Session = Depends(get_db)
):
    """查询马帮仓库主档列表 (支持ID、编码、名称、状态、类型、物理仓筛选及分页，关联返回物理仓信息)"""
    from sqlalchemy import or_
    q = db.query(MabangWarehouseMaster)

    if warehouse_id:
        q = q.filter(MabangWarehouseMaster.warehouse_id == warehouse_id.strip())
    if code:
        q = q.filter(MabangWarehouseMaster.code.like(f"%{code.strip()}%"))
    if name:
        q = q.filter(MabangWarehouseMaster.name.like(f"%{name.strip()}%"))
    if status is not None:
        q = q.filter(MabangWarehouseMaster.status == status)
    if type is not None:
        q = q.filter(MabangWarehouseMaster.type == type)
    if is_default is not None:
        q = q.filter(MabangWarehouseMaster.is_default == is_default)

    if keyword:
        kw = keyword.strip()
        q = q.filter(or_(
            MabangWarehouseMaster.warehouse_id.like(f"%{kw}%"),
            MabangWarehouseMaster.name.like(f"%{kw}%"),
            MabangWarehouseMaster.code.like(f"%{kw}%"),
            MabangWarehouseMaster.country_code.like(f"%{kw}%"),
            MabangWarehouseMaster.province.like(f"%{kw}%"),
            MabangWarehouseMaster.city.like(f"%{kw}%"),
            MabangWarehouseMaster.area.like(f"%{kw}%"),
            MabangWarehouseMaster.address.like(f"%{kw}%"),
            MabangWarehouseMaster.contact.like(f"%{kw}%"),
            MabangWarehouseMaster.phone.like(f"%{kw}%"),
            MabangWarehouseMaster.telephone.like(f"%{kw}%"),
            MabangWarehouseMaster.finance_code.like(f"%{kw}%"),
            MabangWarehouseMaster.rejects_warehouse_id.like(f"%{kw}%"),
            MabangWarehouseMaster.remark.like(f"%{kw}%")
        ))

    if physical_warehouse_code:
        # 过滤指定物理仓挂载的马帮仓库
        sub_wh_ids = db.query(PhysicalWarehouseMapping.mabang_warehouse_id).filter(
            PhysicalWarehouseMapping.physical_warehouse_code == physical_warehouse_code.strip()
        ).all()
        wh_ids = [w[0] for w in sub_wh_ids]
        q = q.filter(MabangWarehouseMaster.warehouse_id.in_(wh_ids))

    total = q.count()
    items = q.order_by(MabangWarehouseMaster.id.asc()).offset((page - 1) * page_size).limit(page_size).all()
    
    # 批量获取当前页马帮仓库对应的物理仓映射关系
    current_wh_ids = [item.warehouse_id for item in items]
    mapping_dict = {}
    if current_wh_ids:
        mappings = db.query(PhysicalWarehouseMapping).filter(
            PhysicalWarehouseMapping.mabang_warehouse_id.in_(current_wh_ids)
        ).all()
        for m in mappings:
            mapping_dict[m.mabang_warehouse_id] = {
                "id": m.id,
                "physical_warehouse_code": m.physical_warehouse_code,
                "physical_warehouse_name": m.physical_warehouse_name,
                "virtual_type": m.virtual_type,
                "is_active": m.is_active
            }

    result_items = []
    for it in items:
        it_dict = {c.name: getattr(it, c.name) for c in it.__table__.columns}
        if it.warehouse_id in mapping_dict:
            it_dict["physical_warehouse"] = mapping_dict[it.warehouse_id]
        else:
            it_dict["physical_warehouse"] = None
        result_items.append(it_dict)

    return {"total": total, "page": page, "page_size": page_size, "items": result_items}


@router.post("/trigger-sync-mabang-warehouses")
def trigger_sync_mabang_warehouses(db: Session = Depends(get_db)):
    """手动触发从马帮接口同步全量仓库主档"""
    service = SyncService(db)
    res = service.sync_mabang_warehouses()
    return {"message": "马帮仓库主档同步完成", "result": res}


@router.get("/mabang/inventory-orders")
def get_mabang_inventory_orders(
    inventory_no: Optional[str] = None,
    warehouse_code: Optional[str] = None,
    check_status: Optional[str] = None,
    start_time: Optional[str] = None,
    end_time: Optional[str] = None,
    keyword: Optional[str] = None,
    page: int = 1,
    page_size: int = 50,
    db: Session = Depends(get_db)
):
    """分页多条件查询马帮库存盘点单列表 (get-inventory-list-v2)"""
    from sqlalchemy import or_
    q = db.query(MabangInventoryOrder)

    if inventory_no:
        q = q.filter(MabangInventoryOrder.inventory_no.like(f"%{inventory_no.strip()}%"))
    if warehouse_code:
        q = q.filter(or_(
            MabangInventoryOrder.warehouse_code == warehouse_code.strip(),
            MabangInventoryOrder.warehouse_name.like(f"%{warehouse_code.strip()}%")
        ))
    if check_status:
        q = q.filter(MabangInventoryOrder.check_status == check_status.strip())
    if start_time:
        q = q.filter(MabangInventoryOrder.time_created >= f"{start_time} 00:00:00")
    if end_time:
        q = q.filter(MabangInventoryOrder.time_created <= f"{end_time} 23:59:59")
    if keyword:
        kw = keyword.strip()
        q = q.filter(or_(
            MabangInventoryOrder.inventory_no.like(f"%{kw}%"),
            MabangInventoryOrder.warehouse_code.like(f"%{kw}%"),
            MabangInventoryOrder.warehouse_name.like(f"%{kw}%"),
            MabangInventoryOrder.check_oper.like(f"%{kw}%"),
            MabangInventoryOrder.operator_id.like(f"%{kw}%"),
            MabangInventoryOrder.remark.like(f"%{kw}%")
        ))

    total = q.count()
    items = q.order_by(MabangInventoryOrder.time_created.desc(), MabangInventoryOrder.id.desc()).offset((page - 1) * page_size).limit(page_size).all()

    result_items = []
    for it in items:
        it_dict = {c.name: getattr(it, c.name) for c in it.__table__.columns}
        if it_dict.get("time_created"):
            it_dict["time_created"] = str(it_dict["time_created"])
        if it_dict.get("sync_time"):
            it_dict["sync_time"] = str(it_dict["sync_time"])
        result_items.append(it_dict)

    return {"total": total, "page": page, "page_size": page_size, "items": result_items}


@router.get("/mabang/inventory-orders/{inventory_no}/items")
def get_mabang_inventory_order_items(
    inventory_no: str,
    stock_sku: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """查询指定盘点单的SKU差异明细列表"""
    q = db.query(MabangInventoryOrderItem).filter(MabangInventoryOrderItem.inventory_no == inventory_no.strip())
    if stock_sku:
        q = q.filter(MabangInventoryOrderItem.stock_sku.like(f"%{stock_sku.strip()}%"))

    items = q.order_by(MabangInventoryOrderItem.id.asc()).all()
    result_items = []
    for it in items:
        it_dict = {c.name: getattr(it, c.name) for c in it.__table__.columns}
        if it_dict.get("sync_time"):
            it_dict["sync_time"] = str(it_dict["sync_time"])
        result_items.append(it_dict)

    return {"inventory_no": inventory_no, "total": len(result_items), "items": result_items}


@router.get("/mabang/inventory-orders/export")
def export_mabang_inventory_orders(
    inventory_no: Optional[str] = None,
    warehouse_code: Optional[str] = None,
    check_status: Optional[str] = None,
    start_time: Optional[str] = None,
    end_time: Optional[str] = None,
    keyword: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """
    导出马帮库存盘点单列表为 CSV (UTF-8 with BOM 完美支持 Excel 打开防乱码)
    """
    from sqlalchemy import or_
    q = db.query(MabangInventoryOrder)

    if inventory_no:
        q = q.filter(MabangInventoryOrder.inventory_no.like(f"%{inventory_no.strip()}%"))
    if warehouse_code:
        q = q.filter(or_(
            MabangInventoryOrder.warehouse_code == warehouse_code.strip(),
            MabangInventoryOrder.warehouse_name.like(f"%{warehouse_code.strip()}%")
        ))
    if check_status:
        q = q.filter(MabangInventoryOrder.check_status == check_status.strip())
    if start_time:
        q = q.filter(MabangInventoryOrder.time_created >= f"{start_time} 00:00:00")
    if end_time:
        q = q.filter(MabangInventoryOrder.time_created <= f"{end_time} 23:59:59")
    if keyword:
        kw = keyword.strip()
        q = q.filter(or_(
            MabangInventoryOrder.inventory_no.like(f"%{kw}%"),
            MabangInventoryOrder.warehouse_code.like(f"%{kw}%"),
            MabangInventoryOrder.warehouse_name.like(f"%{kw}%"),
            MabangInventoryOrder.check_oper.like(f"%{kw}%"),
            MabangInventoryOrder.operator_id.like(f"%{kw}%"),
            MabangInventoryOrder.remark.like(f"%{kw}%")
        ))

    orders = q.order_by(MabangInventoryOrder.time_created.desc(), MabangInventoryOrder.id.desc()).all()

    output = io.StringIO()
    output.write('\ufeff')
    writer = csv.writer(output)

    # 表头
    writer.writerow([
        "盘点单号", "仓库编码", "仓库名称", "审核状态", "SKU款数",
        "总差异数量", "审核人", "操作人", "备注", "马帮创建时间", "本地同步时间"
    ])

    for o in orders:
        writer.writerow([
            f"\t{o.inventory_no or ''}",
            f"\t{o.warehouse_code or ''}",
            o.warehouse_name or "",
            o.check_status or "",
            o.total_sku_count or 0,
            o.total_diff_quantity or 0,
            o.check_oper or "",
            o.operator_id or "",
            (o.remark or "").replace("\n", " "),
            o.time_created.strftime("%Y-%m-%d %H:%M:%S") if o.time_created else "",
            o.sync_time.strftime("%Y-%m-%d %H:%M:%S") if o.sync_time else ""
        ])

    csv_data = output.getvalue()
    filename = f"mabang_inventory_orders_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"

    return StreamingResponse(
        io.BytesIO(csv_data.encode('utf-8-sig')),
        media_type="text/csv",
        headers={
            "Content-Disposition": f"attachment; filename={filename}",
            "Access-Control-Expose-Headers": "Content-Disposition"
        }
    )


@router.get("/mabang/inventory-orders/export-items")
def export_mabang_inventory_order_items(
    inventory_no: Optional[str] = None,
    warehouse_code: Optional[str] = None,
    check_status: Optional[str] = None,
    start_time: Optional[str] = None,
    end_time: Optional[str] = None,
    keyword: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """
    导出马帮库存盘点单及关联的各商品SKU差异明细为 CSV (UTF-8 with BOM 完美支持 Excel 打开防乱码)
    """
    from sqlalchemy import or_
    q = db.query(MabangInventoryOrder, MabangInventoryOrderItem).outerjoin(
        MabangInventoryOrderItem,
        MabangInventoryOrder.inventory_no == MabangInventoryOrderItem.inventory_no
    )

    if inventory_no:
        q = q.filter(MabangInventoryOrder.inventory_no.like(f"%{inventory_no.strip()}%"))
    if warehouse_code:
        q = q.filter(or_(
            MabangInventoryOrder.warehouse_code == warehouse_code.strip(),
            MabangInventoryOrder.warehouse_name.like(f"%{warehouse_code.strip()}%")
        ))
    if check_status:
        q = q.filter(MabangInventoryOrder.check_status == check_status.strip())
    if start_time:
        q = q.filter(MabangInventoryOrder.time_created >= f"{start_time} 00:00:00")
    if end_time:
        q = q.filter(MabangInventoryOrder.time_created <= f"{end_time} 23:59:59")
    if keyword:
        kw = keyword.strip()
        q = q.filter(or_(
            MabangInventoryOrder.inventory_no.like(f"%{kw}%"),
            MabangInventoryOrder.warehouse_code.like(f"%{kw}%"),
            MabangInventoryOrder.warehouse_name.like(f"%{kw}%"),
            MabangInventoryOrder.check_oper.like(f"%{kw}%"),
            MabangInventoryOrder.operator_id.like(f"%{kw}%"),
            MabangInventoryOrder.remark.like(f"%{kw}%"),
            MabangInventoryOrderItem.stock_sku.like(f"%{kw}%"),
            MabangInventoryOrderItem.stock_name.like(f"%{kw}%")
        ))

    results = q.order_by(
        MabangInventoryOrder.time_created.desc(),
        MabangInventoryOrder.id.desc(),
        MabangInventoryOrderItem.id.asc()
    ).all()

    output = io.StringIO()
    output.write('\ufeff')
    writer = csv.writer(output)

    # 表头
    writer.writerow([
        "盘点单号", "仓库编码", "仓库名称", "审核状态", "商品库存SKU", "商品名称",
        "仓位/库位", "盘点前数量(history)", "盘点实际数量(quantity)", "差异数量(difference)",
        "审核人", "操作人", "盘点单创建时间", "明细同步时间"
    ])

    for o, item in results:
        writer.writerow([
            f"\t{o.inventory_no or ''}",
            f"\t{o.warehouse_code or ''}",
            o.warehouse_name or "",
            o.check_status or "",
            f"\t{item.stock_sku or ''}" if item else "",
            item.stock_name or "" if item else "",
            item.grid_code or "" if item else "",
            item.history_quantity if item else 0,
            item.quantity if item else 0,
            item.difference if item else 0,
            o.check_oper or "",
            o.operator_id or "",
            o.time_created.strftime("%Y-%m-%d %H:%M:%S") if o.time_created else "",
            item.sync_time.strftime("%Y-%m-%d %H:%M:%S") if (item and item.sync_time) else ""
        ])

    csv_data = output.getvalue()
    filename = f"mabang_inventory_order_items_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"

    return StreamingResponse(
        io.BytesIO(csv_data.encode('utf-8-sig')),
        media_type="text/csv",
        headers={
            "Content-Disposition": f"attachment; filename={filename}",
            "Access-Control-Expose-Headers": "Content-Disposition"
        }
    )


class InventoryOrderSyncRequest(BaseModel):
    start_time: Optional[str] = None
    end_time: Optional[str] = None
    inventory_no_list: Optional[List[str]] = None
    time_type: str = "now"


@router.post("/mabang/inventory-orders/sync")
def trigger_sync_mabang_inventory_orders(
    req: Optional[InventoryOrderSyncRequest] = None,
    db: Session = Depends(get_db)
):
    """手动触发从马帮拉取并同步盘点单"""
    service = SyncService(db)
    s_time = req.start_time if req else None
    e_time = req.end_time if req else None
    no_list = req.inventory_no_list if req else None
    t_type = req.time_type if req else "now"

    res = service.sync_mabang_inventory_orders(
        start_time=s_time,
        end_time=e_time,
        inventory_no_list=no_list,
        time_type=t_type
    )
    return {"message": "盘点单同步任务执行完成", "result": res}


class ReturnOrderSyncRequest(BaseModel):
    mode: Optional[str] = "incremental"  # incremental / history
    sync_mode: Optional[str] = None       # 兼容前端传递的 sync_mode
    start_date: Optional[str] = None
    end_date: Optional[str] = None
    update_date_start: Optional[str] = None
    update_date_end: Optional[str] = None
    return_order_ids: Optional[List[str]] = None
    platform_order_ids: Optional[List[str]] = None


@router.get("/mabang/return-orders")
def get_mabang_return_orders(
    page: int = 1,
    page_size: int = 20,
    search: Optional[str] = None,
    keyword: Optional[str] = None,
    return_order_id: Optional[str] = None,
    platform_order_id: Optional[str] = None,
    sales_record_number: Optional[str] = None,
    status: Optional[str] = None,
    receipt_status: Optional[str] = None,
    return_status: Optional[str] = None,
    fba_flag: Optional[str] = None,
    push_result: Optional[str] = None,
    create_date_start: Optional[str] = None,
    create_date_end: Optional[str] = None,
    update_date_start: Optional[str] = None,
    update_date_end: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """
    分页多维检索马帮退货单列表
    """
    from sqlalchemy import or_
    q = db.query(MabangReturnOrder)

    search_kw = (keyword or search or "").strip()
    if search_kw:
        s = f"%{search_kw}%"
        q = q.filter(
            or_(
                MabangReturnOrder.return_order_id.like(s),
                MabangReturnOrder.platform_order_id.like(s),
                MabangReturnOrder.sales_record_number.like(s),
                MabangReturnOrder.shop_name.like(s),
                MabangReturnOrder.buyer_name.like(s),
                MabangReturnOrder.return_tracknumber.like(s),
                MabangReturnOrder.push_result.like(s),
                MabangReturnOrder.employee_name.like(s),
                MabangReturnOrder.cancel_employee_name.like(s)
            )
        )
    if return_order_id:
        q = q.filter(MabangReturnOrder.return_order_id.like(f"%{return_order_id.strip()}%"))
    if platform_order_id:
        q = q.filter(MabangReturnOrder.platform_order_id.like(f"%{platform_order_id.strip()}%"))
    if sales_record_number:
        q = q.filter(MabangReturnOrder.sales_record_number.like(f"%{sales_record_number.strip()}%"))
    if status:
        q = q.filter(MabangReturnOrder.status == status)
    if receipt_status:
        q = q.filter(MabangReturnOrder.receipt_status == receipt_status)
    if return_status is not None and str(return_status).strip() != "":
        q = q.filter(MabangReturnOrder.return_status == str(return_status).strip())
    if fba_flag is not None and str(fba_flag).strip() != "":
        q = q.filter(MabangReturnOrder.fba_flag == str(fba_flag).strip())
    if push_result:
        pr = push_result.strip()
        if pr == "下推成功":
            q = q.filter(MabangReturnOrder.push_result == "下推成功")
        elif pr == "下推失败":
            q = q.filter(MabangReturnOrder.push_result.like("下推失败%"))
        else:
            q = q.filter(MabangReturnOrder.push_result.like(f"%{pr}%"))
    if create_date_start:
        q = q.filter(MabangReturnOrder.create_date >= create_date_start)
    if create_date_end:
        q = q.filter(MabangReturnOrder.create_date <= f"{create_date_end} 23:59:59")
    if update_date_start:
        q = q.filter(MabangReturnOrder.update_time >= update_date_start)
    if update_date_end:
        q = q.filter(MabangReturnOrder.update_time <= f"{update_date_end} 23:59:59")

    total = q.count()
    items = q.order_by(MabangReturnOrder.create_date.desc(), MabangReturnOrder.id.desc()).offset((page - 1) * page_size).limit(page_size).all()

    return {
        "total": total,
        "page": page,
        "page_size": page_size,
        "items": [
            {
                "refunds_order_id": it.refunds_order_id,
                "return_order_id": it.return_order_id or "-",
                "platform_order_id": it.platform_order_id or "-",
                "sales_record_number": it.sales_record_number or "-",
                "shop_name": it.shop_name or "-",
                "status": it.status or "-",
                "receipt_status": it.receipt_status or "-",
                "return_status": it.return_status if it.return_status is not None else "-",
                "fba_flag": it.fba_flag if it.fba_flag is not None else "-",
                "approval_status": it.approval_status or "-",
                "order_fee": it.order_fee or "0",
                "currency_id": it.currency_id or "-",
                "country_cn": it.country_cn or it.country_code or "-",
                "buyer_name": it.buyer_name or "-",
                "buyer_user_id": it.buyer_user_id or "-",
                "return_tracknumber": it.return_tracknumber or "-",
                "return_type": it.return_type or "-",
                "push_result": it.push_result or "-",
                "employee_name": it.employee_name or "-",
                "cancel_employee_name": it.cancel_employee_name or "-",
                "total_sku_count": it.total_sku_count or 0,
                "total_return_quantity": it.total_return_quantity or 0,
                "total_received_quantity": it.total_received_quantity or 0,
                "create_date": it.create_date.strftime("%Y-%m-%d %H:%M:%S") if it.create_date else "-",
                "refund_time": it.refund_time.strftime("%Y-%m-%d %H:%M:%S") if it.refund_time else "-",
                "in_time": it.in_time.strftime("%Y-%m-%d %H:%M:%S") if it.in_time else "-",
                "update_time": it.update_time.strftime("%Y-%m-%d %H:%M:%S") if it.update_time else "-",
                "sync_time": it.sync_time.strftime("%Y-%m-%d %H:%M:%S") if it.sync_time else "-",
                "remark": it.remark or "",
                "raw_data": it.raw_data or ""
            }
            for it in items
        ]
    }


@router.get("/mabang/return-orders/{refunds_order_id}/items")
def get_mabang_return_order_items(refunds_order_id: str, db: Session = Depends(get_db)):
    """
    查询指定退货单关联的商品明细列表
    """
    items = db.query(MabangReturnOrderItem).filter(MabangReturnOrderItem.refunds_order_id == refunds_order_id).all()
    return {
        "refunds_order_id": refunds_order_id,
        "items": [
            {
                "id": it.id,
                "detail_id": it.detail_id or "-",
                "stock_sku": it.stock_sku,
                "stock_name": it.stock_name or "-",
                "warehouse_code": it.warehouse_code or "-",
                "warehouse_name": it.warehouse_name or "-",
                "grid_code": it.grid_code or "-",
                "quantity": it.quantity,
                "quantity1": it.quantity1,
                "quantity2": it.quantity2,
                "sell_price": it.sell_price or "-",
                "cost_price": it.cost_price or "-",
                "status": it.status or "-",
                "stock_type": it.stock_type or "-",
                "raw_data": it.raw_data or ""
            }
            for it in items
        ]
    }


@router.get("/mabang/return-orders/export")
def export_mabang_return_orders(
    keyword: Optional[str] = None,
    return_order_id: Optional[str] = None,
    status: Optional[str] = None,
    receipt_status: Optional[str] = None,
    return_status: Optional[str] = None,
    fba_flag: Optional[str] = None,
    push_result: Optional[str] = None,
    create_date_start: Optional[str] = None,
    create_date_end: Optional[str] = None,
    update_date_start: Optional[str] = None,
    update_date_end: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """
    导出退货单列表为 CSV (UTF-8 with BOM 完美支持 Excel 打开防乱码)
    """
    q = db.query(MabangReturnOrder)
    if keyword:
        kw = f"%{keyword}%"
        q = q.filter(
            (MabangReturnOrder.return_order_id.like(kw)) |
            (MabangReturnOrder.refunds_order_id.like(kw)) |
            (MabangReturnOrder.platform_order_id.like(kw)) |
            (MabangReturnOrder.sales_record_number.like(kw)) |
            (MabangReturnOrder.buyer_name.like(kw)) |
            (MabangReturnOrder.shop_name.like(kw)) |
            (MabangReturnOrder.remark.like(kw))
        )
    if return_order_id:
        q = q.filter(
            (MabangReturnOrder.return_order_id == return_order_id) |
            (MabangReturnOrder.refunds_order_id == return_order_id) |
            (MabangReturnOrder.platform_order_id == return_order_id)
        )
    if status:
        q = q.filter(MabangReturnOrder.status == status)
    if receipt_status:
        q = q.filter(MabangReturnOrder.receipt_status == receipt_status)
    if return_status is not None and str(return_status).strip() != "":
        q = q.filter(MabangReturnOrder.return_status == str(return_status).strip())
    if fba_flag is not None and str(fba_flag).strip() != "":
        q = q.filter(MabangReturnOrder.fba_flag == str(fba_flag).strip())
    if push_result:
        pr = push_result.strip()
        if pr == "下推成功":
            q = q.filter(MabangReturnOrder.push_result == "下推成功")
        elif pr == "下推失败":
            q = q.filter(MabangReturnOrder.push_result.like("下推失败%"))
        else:
            q = q.filter(MabangReturnOrder.push_result.like(f"%{pr}%"))
    if create_date_start:
        q = q.filter(MabangReturnOrder.create_date >= create_date_start)
    if create_date_end:
        q = q.filter(MabangReturnOrder.create_date <= f"{create_date_end} 23:59:59")
    if update_date_start:
        q = q.filter(MabangReturnOrder.update_time >= update_date_start)
    if update_date_end:
        q = q.filter(MabangReturnOrder.update_time <= f"{update_date_end} 23:59:59")

    orders = q.order_by(MabangReturnOrder.create_date.desc(), MabangReturnOrder.id.desc()).all()

    STATUS_CN = {
        "1": "待处理", "2": "已退款", "3": "已重发", "4": "已完成", "5": "已作废"
    }
    RECEIPT_STATUS_CN = {
        "1": "待收货", "2": "部分收货", "3": "收货完成"
    }
    RETURN_STATUS_CN = {
        "0": "待退回", "1": "退回中", "2": "已退回", "3": "包裹丢失"
    }
    FBA_FLAG_CN = {
        "1": "非FBA", "2": "FBA"
    }

    output = io.StringIO()
    # 写入 UTF-8 BOM 确保 Excel 打开中文不乱码
    output.write('\ufeff')
    writer = csv.writer(output)

    # 表头
    writer.writerow([
        "退货订单号", "退货唯一ID", "马帮订单编号", "平台交易号", "所属店铺",
        "退货状态", "收货入库状态", "退回状态", "FBA标识", "下推海外仓结果", "买家姓名", "国家", "订单总额",
        "SKU款数", "退货总数量", "实际入库数量", "退货方式", "运单号",
        "退款时间", "最近入库时间", "创建时间", "更新时间", "备注"
    ])

    for o in orders:
        writer.writerow([
            f"\t{o.return_order_id or ''}",
            f"\t{o.refunds_order_id or ''}",
            f"\t{o.platform_order_id or ''}",
            f"\t{o.sales_record_number or ''}",
            o.shop_name or "",
            STATUS_CN.get(str(o.status), str(o.status or "")),
            RECEIPT_STATUS_CN.get(str(o.receipt_status), str(o.receipt_status or "")),
            RETURN_STATUS_CN.get(str(o.return_status), str(o.return_status or "")),
            FBA_FLAG_CN.get(str(o.fba_flag), str(o.fba_flag or "")),
            o.push_result or "",
            o.buyer_name or "",
            o.country_cn or o.country_code or "",
            f"{o.order_fee or 0} {o.currency_id or ''}".strip(),
            o.total_sku_count or 0,
            o.total_return_quantity or 0,
            o.total_received_quantity or 0,
            o.return_type or "",
            f"\t{o.return_tracknumber or ''}",
            o.refund_time.strftime("%Y-%m-%d %H:%M:%S") if o.refund_time else "",
            o.in_time.strftime("%Y-%m-%d %H:%M:%S") if o.in_time else "",
            o.create_date.strftime("%Y-%m-%d %H:%M:%S") if o.create_date else "",
            o.update_time.strftime("%Y-%m-%d %H:%M:%S") if o.update_time else "",
            (o.remark or "").replace("\n", " ")
        ])

    csv_data = output.getvalue()
    filename = f"mabang_return_orders_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"

    return StreamingResponse(
        io.BytesIO(csv_data.encode('utf-8-sig')),
        media_type="text/csv",
        headers={
            "Content-Disposition": f"attachment; filename={filename}",
            "Access-Control-Expose-Headers": "Content-Disposition"
        }
    )


@router.get("/mabang/return-orders/export-items")
def export_mabang_return_order_items(
    keyword: Optional[str] = None,
    return_order_id: Optional[str] = None,
    status: Optional[str] = None,
    receipt_status: Optional[str] = None,
    create_date_start: Optional[str] = None,
    create_date_end: Optional[str] = None,
    update_date_start: Optional[str] = None,
    update_date_end: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """
    导出退货单及其每一单的商品SKU明细为 CSV (UTF-8 with BOM 完美支持 Excel 打开防乱码)
    """
    q = db.query(MabangReturnOrder, MabangReturnOrderItem).outerjoin(
        MabangReturnOrderItem,
        MabangReturnOrder.refunds_order_id == MabangReturnOrderItem.refunds_order_id
    )

    if keyword:
        kw = f"%{keyword}%"
        q = q.filter(
            (MabangReturnOrder.return_order_id.like(kw)) |
            (MabangReturnOrder.refunds_order_id.like(kw)) |
            (MabangReturnOrder.platform_order_id.like(kw)) |
            (MabangReturnOrder.sales_record_number.like(kw)) |
            (MabangReturnOrder.buyer_name.like(kw)) |
            (MabangReturnOrder.shop_name.like(kw)) |
            (MabangReturnOrder.remark.like(kw)) |
            (MabangReturnOrderItem.stock_sku.like(kw)) |
            (MabangReturnOrderItem.stock_name.like(kw))
        )
    if return_order_id:
        q = q.filter(
            (MabangReturnOrder.return_order_id == return_order_id) |
            (MabangReturnOrder.refunds_order_id == return_order_id) |
            (MabangReturnOrder.platform_order_id == return_order_id)
        )
    if status:
        q = q.filter(MabangReturnOrder.status == status)
    if receipt_status:
        q = q.filter(MabangReturnOrder.receipt_status == receipt_status)
    if create_date_start:
        q = q.filter(MabangReturnOrder.create_date >= create_date_start)
    if create_date_end:
        q = q.filter(MabangReturnOrder.create_date <= f"{create_date_end} 23:59:59")
    if update_date_start:
        q = q.filter(MabangReturnOrder.update_time >= update_date_start)
    if update_date_end:
        q = q.filter(MabangReturnOrder.update_time <= f"{update_date_end} 23:59:59")

    results = q.order_by(
        MabangReturnOrder.create_date.desc(),
        MabangReturnOrder.id.desc(),
        MabangReturnOrderItem.id.asc()
    ).all()

    STATUS_CN = {
        "1": "待处理", "2": "已退款", "3": "已重发", "4": "已完成", "5": "已作废"
    }
    RECEIPT_STATUS_CN = {
        "1": "待收货", "2": "部分收货", "3": "收货完成"
    }
    ITEM_STATUS_CN = {
        "8": "待处理", "4": "已删除"
    }
    STOCK_TYPE_CN = {
        "1": "实物单品", "2": "虚拟组合"
    }

    output = io.StringIO()
    # 写入 UTF-8 BOM 确保 Excel 打开中文不乱码
    output.write('\ufeff')
    writer = csv.writer(output)

    # 明细表头
    writer.writerow([
        "退货订单号", "退货唯一ID", "马帮订单编号", "平台交易号", "所属店铺",
        "退货状态", "收货入库状态", "买家姓名", "买家账号", "国家",
        "退货快递方式", "退货运单号",
        "明细ID", "商品库存SKU", "商品名称/标题", "仓库编码", "仓库名称", "储位/仓位",
        "退货申请数量", "实际入库数量", "可退数量", "单品售价", "成本单价",
        "明细状态", "商品形态", "订单总额",
        "退款时间", "最近入库时间", "创建时间", "更新时间", "备注"
    ])

    for o, it in results:
        sku = it.stock_sku if it else ""
        sku_name = it.stock_name if it else ""
        wh_code = it.warehouse_code if it else ""
        wh_name = it.warehouse_name if it else ""
        grid = it.grid_code if it else ""
        qty = it.quantity if it else 0
        qty1 = it.quantity1 if it else 0
        qty2 = it.quantity2 if it else 0
        detail_id = it.detail_id if it else ""
        sell_price = it.sell_price if it else ""
        cost_price = it.cost_price if it else ""
        it_status = ITEM_STATUS_CN.get(str(it.status), str(it.status or "")) if it else ""
        it_type = STOCK_TYPE_CN.get(str(it.stock_type), str(it.stock_type or "")) if it else ""

        writer.writerow([
            f"\t{o.return_order_id or ''}",
            f"\t{o.refunds_order_id or ''}",
            f"\t{o.platform_order_id or ''}",
            f"\t{o.sales_record_number or ''}",
            o.shop_name or "",
            STATUS_CN.get(str(o.status), str(o.status or "")),
            RECEIPT_STATUS_CN.get(str(o.receipt_status), str(o.receipt_status or "")),
            o.buyer_name or "",
            o.buyer_user_id or "",
            o.country_cn or o.country_code or "",
            o.return_type or "",
            f"\t{o.return_tracknumber or ''}",
            f"\t{detail_id}",
            f"\t{sku}",
            sku_name,
            f"\t{wh_code}",
            wh_name,
            f"\t{grid}",
            qty,
            qty1,
            qty2,
            sell_price,
            cost_price,
            it_status,
            it_type,
            f"{o.order_fee or 0} {o.currency_id or ''}".strip(),
            o.refund_time.strftime("%Y-%m-%d %H:%M:%S") if o.refund_time else "",
            o.in_time.strftime("%Y-%m-%d %H:%M:%S") if o.in_time else "",
            o.create_date.strftime("%Y-%m-%d %H:%M:%S") if o.create_date else "",
            o.update_time.strftime("%Y-%m-%d %H:%M:%S") if o.update_time else "",
            (o.remark or "").replace("\n", " ")
        ])

    csv_data = output.getvalue()
    filename = f"mabang_return_order_details_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"

    return StreamingResponse(
        io.BytesIO(csv_data.encode('utf-8-sig')),
        media_type="text/csv",
        headers={
            "Content-Disposition": f"attachment; filename={filename}",
            "Access-Control-Expose-Headers": "Content-Disposition"
        }
    )


@router.post("/mabang/return-orders/sync")
def trigger_sync_mabang_return_orders(
    req: Optional[ReturnOrderSyncRequest] = None,
    db: Session = Depends(get_db)
):
    """
    触发退货单同步：支持常规增量同步与历史全量按月切片初始化下载
    """
    from fastapi import HTTPException
    service = SyncService(db)

    mode = (req.sync_mode or req.mode or "incremental") if req else "incremental"
    if mode in ("history", "history_init", "full"):
        if not req or not req.start_date or not req.end_date:
            raise HTTPException(status_code=400, detail="历史全量初始化必须传入起始与截止日期 (YYYY-MM-DD)")
        res = service.initialize_history_return_orders(req.start_date, req.end_date)
        return {"message": "历史退货数据全量初始化任务完成", "result": res}
    else:
        # 常规同步或按单号列表同步
        s_time = f"{req.start_date} 00:00:00" if req and req.start_date else None
        e_time = f"{req.end_date} 23:59:59" if req and req.end_date else None
        upd_start = req.update_date_start if req else None
        upd_end = req.update_date_end if req else None
        ret_ids = req.return_order_ids if req else None
        plat_ids = req.platform_order_ids if req else None

        # 马帮接口严格要求：订单编号，交易号，创建时间，更新时间，退货单编号，收货时间必须6选1必传
        # 若未指定单号，也未输入创建/更新时间，则自动兜底拉取最近3天至今的变动单据
        if not ret_ids and not plat_ids and not s_time and not upd_start:
            from datetime import datetime, timedelta
            now = datetime.now()
            upd_start = (now - timedelta(days=3)).strftime("%Y-%m-%d 00:00:00")
            upd_end = now.strftime("%Y-%m-%d %H:%M:%S")

        res = service.sync_mabang_return_orders(
            create_date_start=s_time,
            create_date_end=e_time,
            update_date_start=upd_start,
            update_date_end=upd_end,
            return_order_ids=ret_ids,
            platform_order_ids=plat_ids
        )
        return {"message": "马帮退货单同步执行完成", "result": res}


# ==============================================================================
# 元仓海外仓退货单查询与同步接口
# ==============================================================================

class YuancangReturnOrderSyncRequest(BaseModel):
    sync_mode: Optional[str] = "incremental"  # incremental / history
    start_date: Optional[str] = None
    end_date: Optional[str] = None
    update_time_from: Optional[str] = None
    update_time_to: Optional[str] = None
    return_order_sn: Optional[str] = None
    customer_return_order_sn: Optional[str] = None
    customer_order_sn: Optional[str] = None
    order_sns: Optional[List[str]] = None
    tracking_number: Optional[str] = None
    receive_warehouse_code: Optional[str] = None
    return_status: Optional[int] = None
    max_pages: Optional[int] = 1000


@router.get("/yuancang/return-orders")
def get_yuancang_return_orders(
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=200),
    keyword: Optional[str] = None,
    return_order_sn: Optional[str] = None,
    customer_return_order_sn: Optional[str] = None,
    customer_order_sn: Optional[str] = None,
    platform_order_id: Optional[str] = None,
    tracking_number: Optional[str] = None,
    receive_warehouse_code: Optional[str] = None,
    platform_code: Optional[str] = None,
    shop_name: Optional[str] = None,
    site_code: Optional[str] = None,
    order_enrich_status: Optional[int] = None,
    compensate_mabang_status: Optional[int] = None,
    return_status: Optional[str] = None,
    return_type: Optional[int] = None,
    delivery_type: Optional[int] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    update_start_date: Optional[str] = None,
    update_end_date: Optional[str] = None,
    unqualified_qty_min: Optional[int] = None,
    unqualified_qty_max: Optional[int] = None,
    db: Session = Depends(get_db)
):
    """
    元仓退货订单列表查询：支持多维度检索与分页
    """
    import re
    from sqlalchemy import or_
    q = db.query(YuancangReturnOrder)

    if keyword:
        kw = f"%{keyword.strip()}%"
        q = q.filter(
            (YuancangReturnOrder.return_order_sn.like(kw)) |
            (YuancangReturnOrder.customer_return_order_sn.like(kw)) |
            (YuancangReturnOrder.customer_order_sn.like(kw)) |
            (YuancangReturnOrder.platform_order_id.like(kw)) |
            (YuancangReturnOrder.tracking_number.like(kw)) |
            (YuancangReturnOrder.receive_warehouse_code.like(kw)) |
            (YuancangReturnOrder.receive_warehouse_name.like(kw))
        )

    # 支持单号批量查询（支持空格、换行、逗号、分号分隔的多个单号）
    # 当输入多个单号时，精确使用 IN 检索以命中索引（避免生成大量模糊 LIKE 导致全表扫描卡顿）；单个单号输入时同时支持精确与右模糊检索
    if return_order_sn:
        raw_sn_str = return_order_sn.strip()
        sn_list = [s.strip() for s in re.split(r'[\s,，;；\n\r]+', raw_sn_str) if s.strip()]
        if len(sn_list) > 1:
            q = q.filter(
                or_(
                    YuancangReturnOrder.return_order_sn.in_(sn_list),
                    YuancangReturnOrder.customer_return_order_sn.in_(sn_list),
                    YuancangReturnOrder.customer_order_sn.in_(sn_list),
                    YuancangReturnOrder.platform_order_id.in_(sn_list),
                    YuancangReturnOrder.tracking_number.in_(sn_list)
                )
            )
        elif len(sn_list) == 1:
            single_sn = sn_list[0]
            like_s = f"%{single_sn}%"
            q = q.filter(
                or_(
                    YuancangReturnOrder.return_order_sn == single_sn,
                    YuancangReturnOrder.customer_return_order_sn == single_sn,
                    YuancangReturnOrder.customer_order_sn == single_sn,
                    YuancangReturnOrder.platform_order_id == single_sn,
                    YuancangReturnOrder.tracking_number == single_sn,
                    YuancangReturnOrder.return_order_sn.like(like_s),
                    YuancangReturnOrder.customer_return_order_sn.like(like_s),
                    YuancangReturnOrder.customer_order_sn.like(like_s),
                    YuancangReturnOrder.platform_order_id.like(like_s),
                    YuancangReturnOrder.tracking_number.like(like_s)
                )
            )

    if customer_return_order_sn:
        raw_sn_str = customer_return_order_sn.strip()
        sn_list = [s.strip() for s in re.split(r'[\s,，;；\n\r]+', raw_sn_str) if s.strip()]
        if len(sn_list) > 1:
            q = q.filter(YuancangReturnOrder.customer_return_order_sn.in_(sn_list))
        elif len(sn_list) == 1:
            single_sn = sn_list[0]
            q = q.filter(
                or_(
                    YuancangReturnOrder.customer_return_order_sn == single_sn,
                    YuancangReturnOrder.customer_return_order_sn.like(f"%{single_sn}%")
                )
            )

    if customer_order_sn:
        raw_sn_str = customer_order_sn.strip()
        sn_list = [s.strip() for s in re.split(r'[\s,，;；\n\r]+', raw_sn_str) if s.strip()]
        if len(sn_list) > 1:
            q = q.filter(YuancangReturnOrder.customer_order_sn.in_(sn_list))
        elif len(sn_list) == 1:
            single_sn = sn_list[0]
            q = q.filter(
                or_(
                    YuancangReturnOrder.customer_order_sn == single_sn,
                    YuancangReturnOrder.customer_order_sn.like(f"%{single_sn}%")
                )
            )

    if platform_order_id:
        raw_sn_str = platform_order_id.strip()
        sn_list = [s.strip() for s in re.split(r'[\s,，;；\n\r]+', raw_sn_str) if s.strip()]
        if len(sn_list) > 1:
            q = q.filter(YuancangReturnOrder.platform_order_id.in_(sn_list))
        elif len(sn_list) == 1:
            single_sn = sn_list[0]
            q = q.filter(
                or_(
                    YuancangReturnOrder.platform_order_id == single_sn,
                    YuancangReturnOrder.platform_order_id.like(f"%{single_sn}%")
                )
            )

    if tracking_number:
        raw_sn_str = tracking_number.strip()
        sn_list = [s.strip() for s in re.split(r'[\s,，;；\n\r]+', raw_sn_str) if s.strip()]
        if len(sn_list) > 1:
            q = q.filter(YuancangReturnOrder.tracking_number.in_(sn_list))
        elif len(sn_list) == 1:
            single_sn = sn_list[0]
            q = q.filter(
                or_(
                    YuancangReturnOrder.tracking_number == single_sn,
                    YuancangReturnOrder.tracking_number.like(f"%{single_sn}%")
                )
            )
    if receive_warehouse_code:
        q = q.filter(YuancangReturnOrder.receive_warehouse_code == receive_warehouse_code)
    if platform_code:
        q = q.filter(YuancangReturnOrder.platform_code.like(f"%{platform_code.strip()}%"))
    if shop_name:
        q = q.filter(YuancangReturnOrder.shop_name.like(f"%{shop_name.strip()}%"))
    if site_code:
        q = q.filter(YuancangReturnOrder.site_code.like(f"%{site_code.strip()}%"))
    if order_enrich_status is not None:
        q = q.filter(YuancangReturnOrder.order_enrich_status == order_enrich_status)
    if compensate_mabang_status is not None:
        q = q.filter(YuancangReturnOrder.compensate_mabang_status == compensate_mabang_status)
    if return_status is not None and str(return_status).strip() != "":
        val = str(return_status).strip()
        try:
            status_int = int(val)
            q = q.filter((YuancangReturnOrder.return_status == status_int) | (YuancangReturnOrder.return_status_desc == val))
        except ValueError:
            q = q.filter(YuancangReturnOrder.return_status_desc == val)
    if return_type is not None:
        q = q.filter(YuancangReturnOrder.return_type == return_type)
    if delivery_type is not None:
        q = q.filter(YuancangReturnOrder.delivery_type == delivery_type)

    if start_date:
        q = q.filter(YuancangReturnOrder.created_at >= f"{start_date.strip()} 00:00:00")
    if end_date:
        q = q.filter(YuancangReturnOrder.created_at <= f"{end_date.strip()} 23:59:59")
    if update_start_date:
        q = q.filter(YuancangReturnOrder.updated_at >= f"{update_start_date.strip()} 00:00:00")
    if update_end_date:
        q = q.filter(YuancangReturnOrder.updated_at <= f"{update_end_date.strip()} 23:59:59")
    if unqualified_qty_min is not None:
        q = q.filter(YuancangReturnOrder.total_unqualified_quantity >= unqualified_qty_min)
    if unqualified_qty_max is not None:
        q = q.filter(YuancangReturnOrder.total_unqualified_quantity <= unqualified_qty_max)

    total = q.count()
    items = q.order_by(YuancangReturnOrder.created_at.desc(), YuancangReturnOrder.id.desc()).offset((page - 1) * page_size).limit(page_size).all()

    return {
        "code": 200,
        "data": {
            "total": total,
            "page": page,
            "page_size": page_size,
            "items": [
                {
                    "return_order_sn": item.return_order_sn,
                    "customer_return_order_sn": item.customer_return_order_sn,
                    "customer_order_sn": item.customer_order_sn,
                    "platform_code": item.platform_code or "-",
                    "shop_name": item.shop_name or "-",
                    "site_code": item.site_code or "-",
                    "order_enrich_status": item.order_enrich_status,
                    "compensate_mabang_status": item.compensate_mabang_status,
                    "compensate_mabang_msg": item.compensate_mabang_msg,
                    "platform_order_id": item.platform_order_id,
                    "tracking_number": item.tracking_number,
                    "receive_warehouse_code": item.receive_warehouse_code,
                    "receive_warehouse_name": item.receive_warehouse_name,
                    "owner_code": item.owner_code,
                    "owner_name": item.owner_name,
                    "delivery_type": item.delivery_type,
                    "delivery_type_desc": item.delivery_type_desc,
                    "return_type": item.return_type,
                    "return_type_desc": item.return_type_desc,
                    "return_status": item.return_status,
                    "return_status_desc": item.return_status_desc,
                    "return_reason": item.return_reason,
                    "check_remark": item.check_remark,
                    "total_sku_count": item.total_sku_count or 0,
                    "total_apply_quantity": item.total_apply_quantity or 0,
                    "total_check_quantity": item.total_check_quantity or 0,
                    "total_good_shelve_quantity": item.total_good_shelve_quantity or 0,
                    "total_unqualified_quantity": item.total_unqualified_quantity or 0,
                    "total_destruction_quantity": item.total_destruction_quantity or 0,
                    "total_send_back_quantity": item.total_send_back_quantity or 0,
                    "sign_time": item.sign_time.strftime("%Y-%m-%d %H:%M:%S") if item.sign_time else "",
                    "check_time": item.check_time.strftime("%Y-%m-%d %H:%M:%S") if item.check_time else "",
                    "policy_time": item.policy_time.strftime("%Y-%m-%d %H:%M:%S") if item.policy_time else "",
                    "finish_time": item.finish_time.strftime("%Y-%m-%d %H:%M:%S") if item.finish_time else "",
                    "created_at": item.created_at.strftime("%Y-%m-%d %H:%M:%S") if item.created_at else "",
                    "updated_at": item.updated_at.strftime("%Y-%m-%d %H:%M:%S") if item.updated_at else "",
                    "sync_time": item.sync_time.strftime("%Y-%m-%d %H:%M:%S") if item.sync_time else ""
                }
                for item in items
            ]
        }
    }


@router.get("/yuancang/return-orders/export")
def export_yuancang_return_orders(
    keyword: Optional[str] = None,
    return_order_sn: Optional[str] = None,
    customer_return_order_sn: Optional[str] = None,
    customer_order_sn: Optional[str] = None,
    platform_order_id: Optional[str] = None,
    tracking_number: Optional[str] = None,
    receive_warehouse_code: Optional[str] = None,
    platform_code: Optional[str] = None,
    shop_name: Optional[str] = None,
    site_code: Optional[str] = None,
    order_enrich_status: Optional[int] = None,
    compensate_mabang_status: Optional[int] = None,
    return_status: Optional[Union[int, str]] = None,
    return_type: Optional[int] = None,
    delivery_type: Optional[int] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    update_start_date: Optional[str] = None,
    update_end_date: Optional[str] = None,
    unqualified_qty_min: Optional[int] = None,
    unqualified_qty_max: Optional[int] = None,
    db: Session = Depends(get_db)
):
    """
    导出元仓海外仓退货单列表为 CSV (UTF-8 with BOM 完美支持 Excel 打开防乱码)
    """
    import re
    from sqlalchemy import or_
    q = db.query(YuancangReturnOrder)

    if keyword:
        kw = f"%{keyword.strip()}%"
        q = q.filter(
            (YuancangReturnOrder.return_order_sn.like(kw)) |
            (YuancangReturnOrder.customer_return_order_sn.like(kw)) |
            (YuancangReturnOrder.customer_order_sn.like(kw)) |
            (YuancangReturnOrder.platform_order_id.like(kw)) |
            (YuancangReturnOrder.tracking_number.like(kw)) |
            (YuancangReturnOrder.receive_warehouse_code.like(kw)) |
            (YuancangReturnOrder.receive_warehouse_name.like(kw))
        )

    if return_order_sn:
        raw_sn_str = return_order_sn.strip()
        sn_list = [s.strip() for s in re.split(r'[\s,，;；\n\r]+', raw_sn_str) if s.strip()]
        if len(sn_list) > 1:
            q = q.filter(
                or_(
                    YuancangReturnOrder.return_order_sn.in_(sn_list),
                    YuancangReturnOrder.customer_return_order_sn.in_(sn_list),
                    YuancangReturnOrder.customer_order_sn.in_(sn_list),
                    YuancangReturnOrder.platform_order_id.in_(sn_list),
                    YuancangReturnOrder.tracking_number.in_(sn_list)
                )
            )
        elif len(sn_list) == 1:
            single_sn = sn_list[0]
            like_s = f"%{single_sn}%"
            q = q.filter(
                or_(
                    YuancangReturnOrder.return_order_sn == single_sn,
                    YuancangReturnOrder.customer_return_order_sn == single_sn,
                    YuancangReturnOrder.customer_order_sn == single_sn,
                    YuancangReturnOrder.platform_order_id == single_sn,
                    YuancangReturnOrder.tracking_number == single_sn,
                    YuancangReturnOrder.return_order_sn.like(like_s),
                    YuancangReturnOrder.customer_return_order_sn.like(like_s),
                    YuancangReturnOrder.customer_order_sn.like(like_s),
                    YuancangReturnOrder.platform_order_id.like(like_s),
                    YuancangReturnOrder.tracking_number.like(like_s)
                )
            )

    if customer_return_order_sn:
        raw_sn_str = customer_return_order_sn.strip()
        sn_list = [s.strip() for s in re.split(r'[\s,，;；\n\r]+', raw_sn_str) if s.strip()]
        if len(sn_list) > 1:
            q = q.filter(YuancangReturnOrder.customer_return_order_sn.in_(sn_list))
        elif len(sn_list) == 1:
            single_sn = sn_list[0]
            q = q.filter(
                or_(
                    YuancangReturnOrder.customer_return_order_sn == single_sn,
                    YuancangReturnOrder.customer_return_order_sn.like(f"%{single_sn}%")
                )
            )

    if customer_order_sn:
        raw_sn_str = customer_order_sn.strip()
        sn_list = [s.strip() for s in re.split(r'[\s,，;；\n\r]+', raw_sn_str) if s.strip()]
        if len(sn_list) > 1:
            q = q.filter(YuancangReturnOrder.customer_order_sn.in_(sn_list))
        elif len(sn_list) == 1:
            single_sn = sn_list[0]
            q = q.filter(
                or_(
                    YuancangReturnOrder.customer_order_sn == single_sn,
                    YuancangReturnOrder.customer_order_sn.like(f"%{single_sn}%")
                )
            )

    if platform_order_id:
        raw_sn_str = platform_order_id.strip()
        sn_list = [s.strip() for s in re.split(r'[\s,，;；\n\r]+', raw_sn_str) if s.strip()]
        if len(sn_list) > 1:
            q = q.filter(YuancangReturnOrder.platform_order_id.in_(sn_list))
        elif len(sn_list) == 1:
            single_sn = sn_list[0]
            q = q.filter(
                or_(
                    YuancangReturnOrder.platform_order_id == single_sn,
                    YuancangReturnOrder.platform_order_id.like(f"%{single_sn}%")
                )
            )

    if tracking_number:
        raw_sn_str = tracking_number.strip()
        sn_list = [s.strip() for s in re.split(r'[\s,，;；\n\r]+', raw_sn_str) if s.strip()]
        if len(sn_list) > 1:
            q = q.filter(YuancangReturnOrder.tracking_number.in_(sn_list))
        elif len(sn_list) == 1:
            single_sn = sn_list[0]
            q = q.filter(
                or_(
                    YuancangReturnOrder.tracking_number == single_sn,
                    YuancangReturnOrder.tracking_number.like(f"%{single_sn}%")
                )
            )
    if receive_warehouse_code:
        q = q.filter(YuancangReturnOrder.receive_warehouse_code == receive_warehouse_code)
    if platform_code:
        q = q.filter(YuancangReturnOrder.platform_code.like(f"%{platform_code.strip()}%"))
    if shop_name:
        q = q.filter(YuancangReturnOrder.shop_name.like(f"%{shop_name.strip()}%"))
    if site_code:
        q = q.filter(YuancangReturnOrder.site_code.like(f"%{site_code.strip()}%"))
    if order_enrich_status is not None:
        q = q.filter(YuancangReturnOrder.order_enrich_status == order_enrich_status)
    if compensate_mabang_status is not None:
        q = q.filter(YuancangReturnOrder.compensate_mabang_status == compensate_mabang_status)
    if return_status is not None and str(return_status).strip() != "":
        val = str(return_status).strip()
        try:
            status_int = int(val)
            q = q.filter((YuancangReturnOrder.return_status == status_int) | (YuancangReturnOrder.return_status_desc == val))
        except ValueError:
            q = q.filter(YuancangReturnOrder.return_status_desc == val)
    if return_type is not None:
        q = q.filter(YuancangReturnOrder.return_type == return_type)
    if delivery_type is not None:
        q = q.filter(YuancangReturnOrder.delivery_type == delivery_type)

    if start_date:
        q = q.filter(YuancangReturnOrder.created_at >= f"{start_date.strip()} 00:00:00")
    if end_date:
        q = q.filter(YuancangReturnOrder.created_at <= f"{end_date.strip()} 23:59:59")
    if update_start_date:
        q = q.filter(YuancangReturnOrder.updated_at >= f"{update_start_date.strip()} 00:00:00")
    if update_end_date:
        q = q.filter(YuancangReturnOrder.updated_at <= f"{update_end_date.strip()} 23:59:59")
    if unqualified_qty_min is not None:
        q = q.filter(YuancangReturnOrder.total_unqualified_quantity >= unqualified_qty_min)
    if unqualified_qty_max is not None:
        q = q.filter(YuancangReturnOrder.total_unqualified_quantity <= unqualified_qty_max)

    orders = q.order_by(YuancangReturnOrder.created_at.desc(), YuancangReturnOrder.id.desc()).all()

    output = io.StringIO()
    # 写入 UTF-8 BOM 确保 Excel 打开中文不乱码
    output.write('\ufeff')
    writer = csv.writer(output)

    # 导出表头
    writer.writerow([
        "元仓退货单号", "客户退货单号", "客户订单号", "平台订单号", "销售平台",
        "店铺名称", "站点", "物流跟踪单号", "收货仓库编码", "收货仓库名称",
        "退货状态", "派送方式", "退件类型", "退货原因", "验货备注",
        "SKU款数", "申请总件数", "验货总数", "良品上架数量", "不良品上架数量",
        "销毁数量", "退回数量", "签收时间", "验货时间", "完成时间",
        "创建时间", "更新时间"
    ])

    for o in orders:
        writer.writerow([
            f"\t{o.return_order_sn or ''}",
            f"\t{o.customer_return_order_sn or ''}",
            f"\t{o.customer_order_sn or ''}",
            f"\t{o.platform_order_id or ''}",
            o.platform_code or "",
            o.shop_name or "",
            o.site_code or "",
            f"\t{o.tracking_number or ''}",
            f"\t{o.receive_warehouse_code or ''}",
            o.receive_warehouse_name or "",
            o.return_status_desc or str(o.return_status or ""),
            o.delivery_type_desc or str(o.delivery_type or ""),
            o.return_type_desc or str(o.return_type or ""),
            o.return_reason or "",
            o.check_remark or "",
            o.total_sku_count or 0,
            o.total_apply_quantity or 0,
            o.total_check_quantity or 0,
            o.total_good_shelve_quantity or 0,
            o.total_unqualified_quantity or 0,
            o.total_destruction_quantity or 0,
            o.total_send_back_quantity or 0,
            o.sign_time.strftime("%Y-%m-%d %H:%M:%S") if o.sign_time else "",
            o.check_time.strftime("%Y-%m-%d %H:%M:%S") if o.check_time else "",
            o.finish_time.strftime("%Y-%m-%d %H:%M:%S") if o.finish_time else "",
            o.created_at.strftime("%Y-%m-%d %H:%M:%S") if o.created_at else "",
            o.updated_at.strftime("%Y-%m-%d %H:%M:%S") if o.updated_at else ""
        ])

    output.seek(0)
    filename = f"yuancang_return_orders_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    return StreamingResponse(
        io.BytesIO(output.getvalue().encode('utf-8-sig')),
        media_type="text/csv",
        headers={
            "Content-Disposition": f"attachment; filename={filename}",
            "Content-Type": "text/csv; charset=utf-8-sig"
        }
    )


@router.get("/yuancang/return-orders/export-items")
def export_yuancang_return_order_items(
    keyword: Optional[str] = None,
    return_order_sn: Optional[str] = None,
    customer_order_sn: Optional[str] = None,
    tracking_number: Optional[str] = None,
    receive_warehouse_code: Optional[str] = None,
    platform_code: Optional[str] = None,
    shop_name: Optional[str] = None,
    site_code: Optional[str] = None,
    order_enrich_status: Optional[int] = None,
    compensate_mabang_status: Optional[int] = None,
    return_status: Optional[str] = None,
    return_type: Optional[int] = None,
    delivery_type: Optional[int] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    update_start_date: Optional[str] = None,
    update_end_date: Optional[str] = None,
    unqualified_qty_min: Optional[int] = None,
    unqualified_qty_max: Optional[int] = None,
    db: Session = Depends(get_db)
):
    """
    按筛选条件导出元仓海外仓退货单 SKU 级明细 CSV (含申请明细、验货入库总量、良品上架、不良品上架、退回、销毁、转移等)
    """
    import csv
    import io
    import re
    from fastapi.responses import StreamingResponse

    q = db.query(YuancangReturnOrder)

    if keyword:
        kw = f"%{keyword.strip()}%"
        q = q.filter(
            or_(
                YuancangReturnOrder.return_order_sn.like(kw),
                YuancangReturnOrder.customer_return_order_sn.like(kw),
                YuancangReturnOrder.customer_order_sn.like(kw),
                YuancangReturnOrder.platform_order_id.like(kw),
                YuancangReturnOrder.tracking_number.like(kw),
                YuancangReturnOrder.shop_name.like(kw),
                YuancangReturnOrder.receive_warehouse_name.like(kw)
            )
        )

    if return_order_sn:
        raw_sn_str = return_order_sn.strip()
        sn_list = [s.strip() for s in re.split(r'[\s,，;；\n\r]+', raw_sn_str) if s.strip()]
        if len(sn_list) > 1:
            q = q.filter(
                or_(
                    YuancangReturnOrder.return_order_sn.in_(sn_list),
                    YuancangReturnOrder.customer_return_order_sn.in_(sn_list),
                    YuancangReturnOrder.customer_order_sn.in_(sn_list),
                    YuancangReturnOrder.platform_order_id.in_(sn_list)
                )
            )
        elif len(sn_list) == 1:
            single_sn = sn_list[0]
            q = q.filter(
                or_(
                    YuancangReturnOrder.return_order_sn == single_sn,
                    YuancangReturnOrder.customer_return_order_sn == single_sn,
                    YuancangReturnOrder.customer_order_sn == single_sn,
                    YuancangReturnOrder.platform_order_id == single_sn,
                    YuancangReturnOrder.return_order_sn.like(f"%{single_sn}%"),
                    YuancangReturnOrder.customer_return_order_sn.like(f"%{single_sn}%"),
                    YuancangReturnOrder.customer_order_sn.like(f"%{single_sn}%"),
                    YuancangReturnOrder.platform_order_id.like(f"%{single_sn}%")
                )
            )

    if tracking_number:
        raw_sn_str = tracking_number.strip()
        sn_list = [s.strip() for s in re.split(r'[\s,，;；\n\r]+', raw_sn_str) if s.strip()]
        if len(sn_list) > 1:
            q = q.filter(YuancangReturnOrder.tracking_number.in_(sn_list))
        elif len(sn_list) == 1:
            single_sn = sn_list[0]
            q = q.filter(
                or_(
                    YuancangReturnOrder.tracking_number == single_sn,
                    YuancangReturnOrder.tracking_number.like(f"%{single_sn}%")
                )
            )
    if receive_warehouse_code:
        q = q.filter(YuancangReturnOrder.receive_warehouse_code == receive_warehouse_code)
    if platform_code:
        q = q.filter(YuancangReturnOrder.platform_code.like(f"%{platform_code.strip()}%"))
    if shop_name:
        q = q.filter(YuancangReturnOrder.shop_name.like(f"%{shop_name.strip()}%"))
    if site_code:
        q = q.filter(YuancangReturnOrder.site_code.like(f"%{site_code.strip()}%"))
    if order_enrich_status is not None:
        q = q.filter(YuancangReturnOrder.order_enrich_status == order_enrich_status)
    if compensate_mabang_status is not None:
        q = q.filter(YuancangReturnOrder.compensate_mabang_status == compensate_mabang_status)
    if return_status is not None and str(return_status).strip() != "":
        val = str(return_status).strip()
        try:
            status_int = int(val)
            q = q.filter((YuancangReturnOrder.return_status == status_int) | (YuancangReturnOrder.return_status_desc == val))
        except ValueError:
            q = q.filter(YuancangReturnOrder.return_status_desc == val)
    if return_type is not None:
        q = q.filter(YuancangReturnOrder.return_type == return_type)
    if delivery_type is not None:
        q = q.filter(YuancangReturnOrder.delivery_type == delivery_type)

    if start_date:
        q = q.filter(YuancangReturnOrder.created_at >= f"{start_date.strip()} 00:00:00")
    if end_date:
        q = q.filter(YuancangReturnOrder.created_at <= f"{end_date.strip()} 23:59:59")
    if update_start_date:
        q = q.filter(YuancangReturnOrder.updated_at >= f"{update_start_date.strip()} 00:00:00")
    if update_end_date:
        q = q.filter(YuancangReturnOrder.updated_at <= f"{update_end_date.strip()} 23:59:59")
    if unqualified_qty_min is not None:
        q = q.filter(YuancangReturnOrder.total_unqualified_quantity >= unqualified_qty_min)
    if unqualified_qty_max is not None:
        q = q.filter(YuancangReturnOrder.total_unqualified_quantity <= unqualified_qty_max)

    orders = q.order_by(YuancangReturnOrder.created_at.desc(), YuancangReturnOrder.id.desc()).all()
    order_sns = [o.return_order_sn for o in orders if o.return_order_sn]

    # 批量拉取申请明细与验货明细
    apply_map = {}
    check_map = {}
    if order_sns:
        apply_rows = db.query(YuancangReturnOrderDetail).filter(
            YuancangReturnOrderDetail.return_order_sn.in_(order_sns)
        ).all()
        for ar in apply_rows:
            apply_map.setdefault(ar.return_order_sn, []).append(ar)

        check_rows = db.query(YuancangReturnOrderCheckDetail).filter(
            YuancangReturnOrderCheckDetail.return_order_sn.in_(order_sns)
        ).all()
        for cr in check_rows:
            check_map.setdefault(cr.return_order_sn, []).append(cr)

    output = io.StringIO()
    output.write('\ufeff')
    writer = csv.writer(output)

    # 导出表头（SKU明细维度）
    writer.writerow([
        "元仓退货单号", "客户退货单号", "客户订单号", "平台订单号", "销售平台",
        "店铺名称", "站点", "收货仓库编码", "收货仓库名称", "物流跟踪单号",
        "退货状态", "派送方式", "退件类型",
        "客户商品SKU", "商品名称", "申请退货数量",
        "验货入库总数", "良品上架数量", "不良品上架数量", "异常件数",
        "销毁数量", "退回数量", "转移数量",
        "签收时间", "验货时间", "完成时间", "退货单创建时间"
    ])

    for o in orders:
        sn = o.return_order_sn or ""
        o_applies = apply_map.get(sn, [])
        o_checks = check_map.get(sn, [])

        # 汇总此单下所有的 SKU 项（以验货明细与申请明细的并集进行输出）
        sku_set = []
        seen = set()
        for cd in o_checks:
            sku = cd.customer_sku or ""
            if sku and sku not in seen:
                seen.add(sku)
                sku_set.append(sku)
        for ad in o_applies:
            sku = ad.customer_sku or ""
            if sku and sku not in seen:
                seen.add(sku)
                sku_set.append(sku)

        # 构造按 SKU 索引的字典
        c_by_sku = {cd.customer_sku: cd for cd in o_checks}
        a_by_sku = {ad.customer_sku: ad for ad in o_applies}

        if not sku_set:
            # 如果没有 SKU 明细，至少输出一行单据汇总
            writer.writerow([
                f"\t{sn}",
                f"\t{o.customer_return_order_sn or ''}",
                f"\t{o.customer_order_sn or ''}",
                f"\t{o.platform_order_id or ''}",
                o.platform_code or "",
                o.shop_name or "",
                o.site_code or "",
                f"\t{o.receive_warehouse_code or ''}",
                o.receive_warehouse_name or "",
                f"\t{o.tracking_number or ''}",
                o.return_status_desc or str(o.return_status or ""),
                o.delivery_type_desc or str(o.delivery_type or ""),
                o.return_type_desc or str(o.return_type or ""),
                "", "", o.total_apply_quantity or 0,
                o.total_check_quantity or 0,
                o.total_good_shelve_quantity or 0,
                o.total_unqualified_quantity or 0,
                0,
                o.total_destruction_quantity or 0,
                o.total_send_back_quantity or 0,
                0,
                o.sign_time.strftime("%Y-%m-%d %H:%M:%S") if o.sign_time else "",
                o.check_time.strftime("%Y-%m-%d %H:%M:%S") if o.check_time else "",
                o.finish_time.strftime("%Y-%m-%d %H:%M:%S") if o.finish_time else "",
                o.created_at.strftime("%Y-%m-%d %H:%M:%S") if o.created_at else ""
            ])
        else:
            for sku in sku_set:
                cd = c_by_sku.get(sku)
                ad = a_by_sku.get(sku)

                prod_name = (cd and cd.product_name) or (ad and ad.product_name) or ""
                apply_qty = (ad and ad.quantity) or 0
                check_qty = (cd and cd.quantity) or 0
                good_qty = (cd and cd.good_shelve_quantity) or 0
                unq_qty = (cd and cd.unqualified_shelve_quantity) or 0
                abnormal_qty = (cd and cd.abnormal_quantity) or 0
                destruct_qty = (cd and cd.destruction_quantity) or 0
                send_back_qty = (cd and cd.send_back_quantity) or 0
                shift_qty = (cd and cd.shift_num) or 0

                writer.writerow([
                    f"\t{sn}",
                    f"\t{o.customer_return_order_sn or ''}",
                    f"\t{o.customer_order_sn or ''}",
                    f"\t{o.platform_order_id or ''}",
                    o.platform_code or "",
                    o.shop_name or "",
                    o.site_code or "",
                    f"\t{o.receive_warehouse_code or ''}",
                    o.receive_warehouse_name or "",
                    f"\t{o.tracking_number or ''}",
                    o.return_status_desc or str(o.return_status or ""),
                    o.delivery_type_desc or str(o.delivery_type or ""),
                    o.return_type_desc or str(o.return_type or ""),
                    f"\t{sku}",
                    prod_name,
                    apply_qty,
                    check_qty,
                    good_qty,
                    unq_qty,
                    abnormal_qty,
                    destruct_qty,
                    send_back_qty,
                    shift_qty,
                    o.sign_time.strftime("%Y-%m-%d %H:%M:%S") if o.sign_time else "",
                    o.check_time.strftime("%Y-%m-%d %H:%M:%S") if o.check_time else "",
                    o.finish_time.strftime("%Y-%m-%d %H:%M:%S") if o.finish_time else "",
                    o.created_at.strftime("%Y-%m-%d %H:%M:%S") if o.created_at else ""
                ])

    output.seek(0)
    filename = f"yuancang_return_order_items_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    return StreamingResponse(
        io.BytesIO(output.getvalue().encode('utf-8-sig')),
        media_type="text/csv",
        headers={
            "Content-Disposition": f"attachment; filename={filename}",
            "Content-Type": "text/csv; charset=utf-8-sig"
        }
    )


@router.get("/yuancang/return-orders/{return_order_sn}/details")
def get_yuancang_return_order_details(return_order_sn: str, db: Session = Depends(get_db)):
    """
    双击行详情查询：返回退货单头信息、returnDetails申请明细、returnCheckDetails验货明细以及原始报文JSON
    """
    from fastapi import HTTPException
    order = db.query(YuancangReturnOrder).filter(YuancangReturnOrder.return_order_sn == return_order_sn).first()
    if not order:
        raise HTTPException(status_code=404, detail="元仓退货单未找到")

    apply_details = db.query(YuancangReturnOrderDetail).filter(
        YuancangReturnOrderDetail.return_order_sn == return_order_sn
    ).order_by(YuancangReturnOrderDetail.id.asc()).all()

    check_details = db.query(YuancangReturnOrderCheckDetail).filter(
        YuancangReturnOrderCheckDetail.return_order_sn == return_order_sn
    ).order_by(YuancangReturnOrderCheckDetail.id.asc()).all()

    raw_json = None
    if order.raw_data:
        try:
            raw_json = json.loads(order.raw_data)
            # 如果存储了双重序列化字符串，再解析一次
            if isinstance(raw_json, str):
                try:
                    raw_json = json.loads(raw_json)
                except Exception:
                    pass
        except Exception:
            raw_json = order.raw_data

    return {
        "code": 200,
        "data": {
            "order": {
                "return_order_sn": order.return_order_sn,
                "customer_return_order_sn": order.customer_return_order_sn,
                "customer_order_sn": order.customer_order_sn,
                "platform_code": order.platform_code,
                "shop_name": order.shop_name,
                "site_code": order.site_code,
                "order_enrich_status": order.order_enrich_status,
                "compensate_mabang_status": order.compensate_mabang_status,
                "compensate_mabang_msg": order.compensate_mabang_msg,
                "platform_order_id": order.platform_order_id,
                "tracking_number": order.tracking_number,
                "receive_warehouse_code": order.receive_warehouse_code,
                "receive_warehouse_name": order.receive_warehouse_name,
                "owner_code": order.owner_code,
                "owner_name": order.owner_name,
                "delivery_type": order.delivery_type,
                "delivery_type_desc": order.delivery_type_desc,
                "return_type": order.return_type,
                "return_type_desc": order.return_type_desc,
                "return_status": order.return_status,
                "return_status_desc": order.return_status_desc,
                "return_reason": order.return_reason,
                "check_remark": order.check_remark,
                "total_sku_count": order.total_sku_count or 0,
                "total_apply_quantity": order.total_apply_quantity or 0,
                "total_check_quantity": order.total_check_quantity or 0,
                "total_good_shelve_quantity": order.total_good_shelve_quantity or 0,
                "total_unqualified_quantity": order.total_unqualified_quantity or 0,
                "total_destruction_quantity": order.total_destruction_quantity or 0,
                "total_send_back_quantity": order.total_send_back_quantity or 0,
                "sign_time": order.sign_time.strftime("%Y-%m-%d %H:%M:%S") if order.sign_time else "",
                "check_time": order.check_time.strftime("%Y-%m-%d %H:%M:%S") if order.check_time else "",
                "policy_time": order.policy_time.strftime("%Y-%m-%d %H:%M:%S") if order.policy_time else "",
                "finish_time": order.finish_time.strftime("%Y-%m-%d %H:%M:%S") if order.finish_time else "",
                "created_at": order.created_at.strftime("%Y-%m-%d %H:%M:%S") if order.created_at else "",
                "updated_at": order.updated_at.strftime("%Y-%m-%d %H:%M:%S") if order.updated_at else "",
                "sync_time": order.sync_time.strftime("%Y-%m-%d %H:%M:%S") if order.sync_time else ""
            },
            "return_details": [
                {
                    "customer_sku": d.customer_sku,
                    "product_name": d.product_name,
                    "quantity": d.quantity or 0,
                    "raw_data": d.raw_data
                }
                for d in apply_details
            ],
            "check_details": [
                {
                    "customer_sku": cd.customer_sku,
                    "product_name": cd.product_name,
                    "quantity": cd.quantity or 0,
                    "abnormal_quantity": cd.abnormal_quantity or 0,
                    "good_shelve_quantity": cd.good_shelve_quantity or 0,
                    "unqualified_shelve_quantity": cd.unqualified_shelve_quantity or 0,
                    "send_back_quantity": cd.send_back_quantity or 0,
                    "destruction_quantity": cd.destruction_quantity or 0,
                    "shift_num": cd.shift_num or 0,
                    "raw_data": cd.raw_data
                }
                for cd in check_details
            ],
            "raw_data": raw_json
        }
    }


@router.post("/yuancang/return-orders/sync")
def trigger_sync_yuancang_return_orders(
    req: Optional[YuancangReturnOrderSyncRequest] = None,
    db: Session = Depends(get_db)
):
    """
    触发元仓退货单同步：支持增量与历史全量按月切片滚动初始化
    """
    from fastapi import HTTPException
    service = SyncService(db)

    mode = (req.sync_mode if req and req.sync_mode else "incremental").lower()
    if mode in ("history", "history_init", "full"):
        if not req or not req.start_date or not req.end_date:
            raise HTTPException(status_code=400, detail="历史全量初始化必须传入起始日期与截止日期 (YYYY-MM-DD)")
        res = service.initialize_history_yuancang_return_orders(req.start_date, req.end_date)
        return {"message": "元仓历史退货数据全量滚动初始化完成", "result": res}
    else:
        # 增量拉取
        c_start = f"{req.start_date} 00:00:00" if req and req.start_date else None
        c_end = f"{req.end_date} 23:59:59" if req and req.end_date else None
        res = service.sync_yuancang_return_orders(
            create_time_from=c_start,
            create_time_to=c_end,
            update_time_from=req.update_time_from if req else None,
            update_time_to=req.update_time_to if req else None,
            return_order_sn=req.return_order_sn if req else None,
            customer_return_order_sn=req.customer_return_order_sn if req else None,
            customer_order_sn=req.customer_order_sn if req else None,
            order_sns=req.order_sns if req else None,
            tracking_number=req.tracking_number if req else None,
            receive_warehouse_code=req.receive_warehouse_code if req else None,
            return_status=req.return_status if req else None,
            max_pages=req.max_pages if req and req.max_pages else 1000
        )
        return {"message": "元仓退货单同步执行完成", "result": res}


@router.post("/yuancang/return-orders/enrich-details")
def trigger_enrich_yuancang_return_orders(
    limit: int = Query(200, ge=1, le=1000),
    db: Session = Depends(get_db)
):
    """
    手动/按需触发批量补齐元仓退货单的销售平台、店铺、站点信息
    """
    service = SyncService(db)
    res = service.enrich_yuancang_return_orders_batch(limit=limit)
    return {"message": "批量补全平台与店铺信息完成", "result": res}


class CompensateMabangReturnOrderRequest(BaseModel):
    return_order_sn: Optional[str] = None
    return_order_sns: Optional[List[str]] = None
    limit: Optional[int] = 50
    force_retry_failed: Optional[bool] = False
    shop_keyword: Optional[str] = "推广赠品"
    return_status: Optional[Union[int, str, List[Union[int, str]]]] = None
    create_time_from: Optional[str] = None
    create_time_to: Optional[str] = None
    finish_time_from: Optional[str] = None
    finish_time_to: Optional[str] = None
    receive_warehouse_code: Optional[str] = None
    register_type: Optional[int] = 1
    return_type_category: Optional[int] = 2
    business_type: Optional[int] = 1
    is_sku_storage: Optional[int] = 1
    is_clear_zero: Optional[int] = 1
    source: Optional[str] = None
    custom_remark: Optional[str] = None


@router.post("/yuancang/return-orders/compensate-mabang")
def trigger_compensate_mabang_return_order(
    req: CompensateMabangReturnOrderRequest,
    db: Session = Depends(get_db)
):
    """
    触发元仓推广赠品退货单向马帮ERP补偿创建退货单 (order-do-return-order)
    支持单单补偿或按多维过滤规则批量补偿，支持自定义 isSkuStorage 等入参
    """
    service = SyncService(db)
    if req.return_order_sn:
        # 单单补偿
        res = service.compensate_single_yuancang_return_order_to_mabang(
            return_order_sn=req.return_order_sn.strip(),
            register_type=req.register_type if req.register_type is not None else 1,
            return_type_category=req.return_type_category if req.return_type_category is not None else 2,
            business_type=req.business_type if req.business_type is not None else 1,
            is_sku_storage=req.is_sku_storage if req.is_sku_storage is not None else 1,
            is_clear_zero=req.is_clear_zero if req.is_clear_zero is not None else 1,
            source=req.source,
            custom_remark=req.custom_remark
        )
        return {"message": "单单补偿处理完成", "result": res}
    else:
        # 批量补偿
        res = service.compensate_promo_return_orders_batch(
            limit=req.limit or 50,
            return_order_sns=req.return_order_sns,
            force_retry_failed=req.force_retry_failed or False,
            shop_keyword=req.shop_keyword,
            return_status=req.return_status,
            create_time_from=req.create_time_from,
            create_time_to=req.create_time_to,
            finish_time_from=req.finish_time_from,
            finish_time_to=req.finish_time_to,
            receive_warehouse_code=req.receive_warehouse_code,
            register_type=req.register_type if req.register_type is not None else 1,
            return_type_category=req.return_type_category if req.return_type_category is not None else 2,
            business_type=req.business_type if req.business_type is not None else 1,
            is_sku_storage=req.is_sku_storage if req.is_sku_storage is not None else 1,
            is_clear_zero=req.is_clear_zero if req.is_clear_zero is not None else 1,
            source=req.source,
            custom_remark=req.custom_remark
        )
        return {"message": "批量补偿处理完成", "result": res}


# ==========================================
# 马帮销售订单接口 (Mabang Sales Orders)
# ==========================================

class MabangOrderSyncRequest(BaseModel):
    mode: str = "window"  # window / historical / watermark / incremental
    # window 模式传参 (<=24小时)
    update_time_start: Optional[str] = None
    update_time_end: Optional[str] = None
    create_date_start: Optional[str] = None
    create_date_end: Optional[str] = None
    paid_time_start: Optional[str] = None
    paid_time_end: Optional[str] = None
    express_time_start: Optional[str] = None
    express_time_end: Optional[str] = None
    platform_order_id: Optional[str] = None
    status: Optional[str] = None
    can_send: Optional[str] = "3"
    max_pages: int = 100
    # historical 模式传参
    start_date: Optional[str] = None
    end_date: Optional[str] = None
    time_field: str = "createDate"
    # watermark / incremental 增量高水位线切片模式参数
    max_chunk_hours: Optional[float] = None
    safety_buffer_seconds: Optional[int] = None
    force_start_time: Optional[str] = None
    max_slices: Optional[int] = None


@router.get("/mabang/orders")
def get_mabang_orders(
    keyword: Optional[str] = None,
    platform_order_id: Optional[str] = None,
    erp_order_id: Optional[str] = None,
    shop_name: Optional[str] = None,
    platform_id: Optional[str] = None,
    shipping_warehouse: Optional[str] = None,
    order_status: Optional[str] = None,
    is_new_order: Optional[str] = None,
    can_send: Optional[str] = None,
    platform_order_status: Optional[List[str]] = Query(None),
    is_returned: Optional[str] = None,
    is_refund: Optional[str] = None,
    is_track_online: Optional[str] = None,
    before_status: Optional[str] = None,
    is_sync_logistics: Optional[str] = None,
    is_sync_platform: Optional[str] = None,
    is_preorder: Optional[str] = None,
    is_resend: Optional[str] = None,
    cancel_hwc_order: Optional[str] = None,
    cancel_logistics_order: Optional[str] = None,
    is_forecast: Optional[str] = None,
    country_code: Optional[str] = None,
    create_date_start: Optional[str] = None,
    create_date_end: Optional[str] = None,
    create_date_from: Optional[str] = None,
    create_date_to: Optional[str] = None,
    update_time_start: Optional[str] = None,
    update_time_end: Optional[str] = None,
    track_number: Optional[str] = None,
    my_logistics_channel_name: Optional[str] = None,
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=200),
    db: Session = Depends(get_db)
):
    """
    分页查询马帮销售订单列表
    """
    from models.entities import MabangOrder, MabangOrderItem
    q = db.query(MabangOrder)

    if keyword and keyword.strip():
        kw = f"%{keyword.strip()}%"
        q = q.filter(
            (MabangOrder.platform_order_id.like(kw)) |
            (MabangOrder.erp_order_id.like(kw)) |
            (MabangOrder.sales_record_number.like(kw)) |
            (MabangOrder.buyer_name.like(kw)) |
            (MabangOrder.track_number.like(kw)) |
            (MabangOrder.track_number2.like(kw)) |
            (MabangOrder.shop_name.like(kw)) |
            (MabangOrder.my_logistics_channel_name.like(kw))
        )
    if my_logistics_channel_name and my_logistics_channel_name.strip():
        q = q.filter(MabangOrder.my_logistics_channel_name.like(f"%{my_logistics_channel_name.strip()}%"))
    if platform_order_id and platform_order_id.strip():
        raw_porder = platform_order_id.strip()
        porder_list = [s.strip() for s in re.split(r'[\s,，;；\n\r]+', raw_porder) if s.strip()]
        if len(porder_list) > 1:
            q = q.filter(MabangOrder.platform_order_id.in_(porder_list))
        elif len(porder_list) == 1:
            q = q.filter(MabangOrder.platform_order_id == porder_list[0])
    if erp_order_id and erp_order_id.strip():
        q = q.filter(MabangOrder.erp_order_id == erp_order_id.strip())
    if shop_name and shop_name.strip():
        q = q.filter(MabangOrder.shop_name.like(f"%{shop_name.strip()}%"))
    if platform_id and platform_id.strip():
        q = q.filter(MabangOrder.platform_id == platform_id.strip())
    if shipping_warehouse and shipping_warehouse.strip():
        q = q.filter(MabangOrder.shipping_warehouse.like(f"%{shipping_warehouse.strip()}%"))
    if track_number and track_number.strip():
        tn = f"%{track_number.strip()}%"
        q = q.filter((MabangOrder.track_number.like(tn)) | (MabangOrder.track_number2.like(tn)))
    if order_status and order_status.strip():
        q = q.filter(MabangOrder.order_status == order_status.strip())
    if is_new_order and is_new_order.strip():
        q = q.filter(MabangOrder.is_new_order == is_new_order.strip())
    if can_send and can_send.strip():
        q = q.filter(MabangOrder.can_send == can_send.strip())
    if platform_order_status and not isinstance(platform_order_status, (type(Query(None)), type(Ellipsis))):
        try:
            # 支持多选传参，可能为 list 或逗号拼接字符串
            plat_status_list = []
            iterable_status = [platform_order_status] if isinstance(platform_order_status, str) else platform_order_status
            for s in iterable_status:
                if not s or not isinstance(s, str):
                    continue
                for part in s.split(","):
                    part_str = part.strip()
                    if part_str and part_str not in plat_status_list:
                        plat_status_list.append(part_str)
            if plat_status_list:
                q = q.filter(MabangOrder.platform_order_status.in_(plat_status_list))
        except Exception:
            pass
    if is_returned and is_returned.strip():
        q = q.filter(MabangOrder.is_returned == is_returned.strip())
    if is_refund and is_refund.strip():
        q = q.filter(MabangOrder.is_refund == is_refund.strip())
    if is_track_online and is_track_online.strip():
        q = q.filter(MabangOrder.is_track_online == is_track_online.strip())
    if before_status and before_status.strip():
        q = q.filter(MabangOrder.before_status == before_status.strip())
    if is_sync_logistics and is_sync_logistics.strip():
        q = q.filter(MabangOrder.is_sync_logistics == is_sync_logistics.strip())
    if is_sync_platform and is_sync_platform.strip():
        q = q.filter(MabangOrder.is_sync_platform == is_sync_platform.strip())
    if is_preorder and is_preorder.strip():
        q = q.filter(MabangOrder.is_preorder == is_preorder.strip())
    if is_resend and is_resend.strip():
        q = q.filter(MabangOrder.is_resend == is_resend.strip())
    if cancel_hwc_order and cancel_hwc_order.strip():
        q = q.filter(MabangOrder.cancel_hwc_order == cancel_hwc_order.strip())
    if cancel_logistics_order and cancel_logistics_order.strip():
        q = q.filter(MabangOrder.cancel_logistics_order == cancel_logistics_order.strip())
    if is_forecast and is_forecast.strip():
        q = q.filter(MabangOrder.is_forecast == is_forecast.strip())
    if country_code and country_code.strip():
        q = q.filter(MabangOrder.country_code == country_code.strip().upper())
    # 兼容 create_date_start / create_date_from
    actual_c_start = create_date_start or create_date_from
    if actual_c_start and actual_c_start.strip():
        c_from = actual_c_start.strip()
        if len(c_from) == 10:
            c_from += " 00:00:00"
        q = q.filter(MabangOrder.create_date >= c_from)
    actual_c_end = create_date_end or create_date_to
    if actual_c_end and actual_c_end.strip():
        c_to = actual_c_end.strip()
        if len(c_to) == 10:
            c_to += " 23:59:59"
        q = q.filter(MabangOrder.create_date <= c_to)
    if update_time_start and update_time_start.strip():
        u_from = update_time_start.strip()
        if len(u_from) == 10:
            u_from += " 00:00:00"
        q = q.filter(MabangOrder.update_time >= u_from)
    if update_time_end and update_time_end.strip():
        u_to = update_time_end.strip()
        if len(u_to) == 10:
            u_to += " 23:59:59"
        q = q.filter(MabangOrder.update_time <= u_to)

    from sqlalchemy.orm import defer

    # 是否存在任何过滤条件
    has_filters = any([
        keyword and keyword.strip(),
        platform_order_id and platform_order_id.strip(),
        erp_order_id and erp_order_id.strip(),
        shop_name and shop_name.strip(),
        platform_id and platform_id.strip(),
        shipping_warehouse and shipping_warehouse.strip(),
        order_status and order_status.strip(),
        is_new_order and is_new_order.strip(),
        can_send and can_send.strip(),
        platform_order_status and not isinstance(platform_order_status, (type(Query(None)), type(Ellipsis))),
        is_returned and is_returned.strip(),
        is_refund and is_refund.strip(),
        is_track_online and is_track_online.strip(),
        before_status and before_status.strip(),
        is_sync_logistics and is_sync_logistics.strip(),
        is_sync_platform and is_sync_platform.strip(),
        is_preorder and is_preorder.strip(),
        is_resend and is_resend.strip(),
        cancel_hwc_order and cancel_hwc_order.strip(),
        cancel_logistics_order and cancel_logistics_order.strip(),
        is_forecast and is_forecast.strip(),
        country_code and country_code.strip(),
        actual_c_start and actual_c_start.strip(),
        actual_c_end and actual_c_end.strip(),
        update_time_start and update_time_start.strip(),
        update_time_end and update_time_end.strip(),
        track_number and track_number.strip()
    ])

    if not has_filters:
        # 无筛选条件时，使用极速估算计数，避免 130万+ 大表执行慢 count 导致卡顿 10+ 秒
        try:
            total = db.execute(text("SELECT TABLE_ROWS FROM information_schema.tables WHERE table_name = 'mabang_orders' AND table_schema = DATABASE()")).scalar()
            total = int(total or 0)
        except Exception:
            total = 1000000
    else:
        # 有筛选条件时，为避免深层复杂条件慢全表扫描，限制 count 上限或优化统计
        try:
            total = q.with_entities(MabangOrder.id).count()
        except Exception:
            total = q.count()

    # 查询当前分页数据：直接利用覆盖索引 (create_date DESC, id DESC) 快速查询，不需要多层慢子查询
    if not has_filters and page == 1:
        orders = db.query(MabangOrder).options(defer(MabangOrder.raw_data)).order_by(MabangOrder.create_date.desc(), MabangOrder.id.desc()).limit(page_size).all()
    else:
        subq = q.with_entities(MabangOrder.id).order_by(MabangOrder.create_date.desc(), MabangOrder.id.desc()).offset((page - 1) * page_size).limit(page_size).subquery()
        orders = db.query(MabangOrder).options(defer(MabangOrder.raw_data)).join(subq, MabangOrder.id == subq.c.id).order_by(MabangOrder.create_date.desc(), MabangOrder.id.desc()).all()

    # 预加载本页订单对应的明细 (以 platform_order_id 批量检索)
    plat_ids = [o.platform_order_id for o in orders if o.platform_order_id]
    items_map = {}
    if plat_ids:
        all_items = db.query(MabangOrderItem).filter(MabangOrderItem.platform_order_id.in_(plat_ids)).all()
        for itm in all_items:
            items_map.setdefault(itm.platform_order_id, []).append(itm)

    STATUS_DESC = {
        "1": "1: 待处理",
        "2": "2: 配货中",
        "3": "3: 已发货",
        "4": "4: 已完成",
        "5": "5: 已作废"
    }

    result = []
    for o in orders:
        its = items_map.get(o.platform_order_id, [])
        item_previews = []
        for it in its[:3]:
            item_previews.append(f"{it.stock_sku or it.platform_sku}*{it.quantity}")
        if len(its) > 3:
            item_previews.append(f"...共{len(its)}项")

        result.append({
            "id": o.id,
            "platformOrderId": o.platform_order_id,
            "erpOrderId": o.erp_order_id,
            "salesRecordNumber": o.sales_record_number,
            "platformId": o.platform_id,
            "platformCode": o.platform_code,
            "shopId": o.shop_id,
            "shopName": o.shop_name,
            "orderStatus": o.order_status,
            "orderStatusDesc": STATUS_DESC.get(str(o.order_status), str(o.order_status) if o.order_status else "-"),
            "isNewOrder": o.is_new_order,
            "isNewOrderDesc": "待处理" if str(o.is_new_order) == "1" else ("配货中" if str(o.is_new_order) == "2" else (str(o.is_new_order) if o.is_new_order else "-")),
            "platformOrderStatus": o.platform_order_status,
            "orderTypeDescr": o.order_type_descr,
            "canSend": o.can_send,
            "isReturned": o.is_returned,
            "isRefund": o.is_refund,
            "isTrackOnline": o.is_track_online,
            "beforeStatus": o.before_status,
            "isSyncLogistics": o.is_sync_logistics,
            "isSyncPlatform": o.is_sync_platform,
            "is_preorder": o.is_preorder,
            "isPreorder": o.is_preorder,
            "isResend": o.is_resend,
            "cancelHwcOrder": o.cancel_hwc_order,
            "cancelLogisticsOrder": o.cancel_logistics_order,
            "isForecast": o.is_forecast,
            "shippingWarehouse": o.shipping_warehouse,
            "shippingWarehouseId": o.shipping_warehouse_id,
            "myLogisticsName": o.my_logistics_name,
            "myLogisticsChannelName": o.my_logistics_channel_name,
            "trackNumber": o.track_number,
            "trackNumber2": o.track_number2,
            "countryCode": o.country_code,
            "countryNameCN": o.country_name_cn,
            "buyerUserId": o.buyer_user_id,
            "buyerName": o.buyer_name,
            "currencyId": o.currency_id,
            "orderFee": o.order_fee,
            "itemTotal": o.item_total,
            "shippingFee": o.shipping_fee,
            "orderCost": o.order_cost,
            "totalItemCount": o.total_item_count or len(its),
            "totalQuantity": o.total_quantity,
            "itemPreview": " | ".join(item_previews) if item_previews else "-",
            "createDate": o.create_date.strftime("%Y-%m-%d %H:%M:%S") if o.create_date else "-",
            "paidTime": o.paid_time.strftime("%Y-%m-%d %H:%M:%S") if o.paid_time else "-",
            "expressTime": o.express_time.strftime("%Y-%m-%d %H:%M:%S") if o.express_time else "-",
            "updateTime": o.update_time.strftime("%Y-%m-%d %H:%M:%S") if o.update_time else "-",
            "syncTime": o.sync_time.strftime("%Y-%m-%d %H:%M:%S") if o.sync_time else "-"
        })

    return {
        "items": result,
        "total": total,
        "page": page,
        "page_size": page_size,
        "total_pages": (total + page_size - 1) // page_size if total > 0 else 0
    }


# 平台原始状态静态/内存缓存（避免每次全表扫描耗时30+秒）
_PLATFORM_STATUS_CACHE = {
    "data": [
        'AWAITING_COLLECTION', 'AWAITING_SHIPMENT', 'CANCELLED', 'CANCELED', 'COMPLETED',
        'DELIVERED', 'FINISH', 'IN_TRANSIT', 'PAID', 'PARTIALLY_REFUNDED', 'PROCESSED',
        'PROCESSING', 'READY_TO_SHIP', 'REFUNDED', 'RETURNED', 'SHIPPED', 'UNPAID'
    ],
    "last_updated": 0
}

@router.get("/mabang/orders/platform-statuses")
def get_mabang_order_platform_statuses(db: Session = Depends(get_db)):
    """
    获取当前系统中已存在的平台原始状态去重列表（带内存缓存与快速索引优化）
    """
    now = time.time()
    # 缓存 10 分钟
    if _PLATFORM_STATUS_CACHE["data"] and (now - _PLATFORM_STATUS_CACHE["last_updated"] < 600):
        return {"statuses": _PLATFORM_STATUS_CACHE["data"]}

    try:
        from models.entities import MabangOrder
        # 查询前 10000 条样本去重即可，避免 130万+ 数据的全表扫描
        rows = db.execute(text("SELECT DISTINCT platform_order_status FROM (SELECT platform_order_status FROM mabang_orders WHERE platform_order_status IS NOT NULL LIMIT 50000) t")).fetchall()
        statuses = sorted(list({r[0].strip() for r in rows if r[0] and r[0].strip()}))
        if not statuses:
            statuses = _PLATFORM_STATUS_CACHE["data"]
        else:
            # 补齐标准常用状态
            for def_st in ['CANCELLED', 'READY_TO_SHIP', 'AWAITING_SHIPMENT', 'AWAITING_COLLECTION', 'PROCESSED', 'COMPLETED', 'SHIPPED', 'PAID']:
                if def_st not in statuses:
                    statuses.append(def_st)
            statuses.sort()
        _PLATFORM_STATUS_CACHE["data"] = statuses
        _PLATFORM_STATUS_CACHE["last_updated"] = now
        return {"statuses": statuses}
    except Exception:
        return {"statuses": _PLATFORM_STATUS_CACHE["data"]}


@router.get("/mabang/orders/export")
def export_mabang_orders(
    keyword: Optional[str] = None,
    platform_order_id: Optional[str] = None,
    erp_order_id: Optional[str] = None,
    shop_name: Optional[str] = None,
    platform_id: Optional[str] = None,
    shipping_warehouse: Optional[str] = None,
    order_status: Optional[str] = None,
    is_new_order: Optional[str] = None,
    can_send: Optional[str] = None,
    platform_order_status: Optional[List[str]] = Query(None),
    is_returned: Optional[str] = None,
    is_refund: Optional[str] = None,
    is_track_online: Optional[str] = None,
    before_status: Optional[str] = None,
    is_sync_logistics: Optional[str] = None,
    is_sync_platform: Optional[str] = None,
    is_preorder: Optional[str] = None,
    is_resend: Optional[str] = None,
    cancel_hwc_order: Optional[str] = None,
    cancel_logistics_order: Optional[str] = None,
    is_forecast: Optional[str] = None,
    country_code: Optional[str] = None,
    create_date_start: Optional[str] = None,
    create_date_end: Optional[str] = None,
    create_date_from: Optional[str] = None,
    create_date_to: Optional[str] = None,
    update_time_start: Optional[str] = None,
    update_time_end: Optional[str] = None,
    track_number: Optional[str] = None,
    my_logistics_channel_name: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """
    按当前过滤条件导出马帮销售订单列表为 CSV (UTF-8 with BOM 完美支持 Excel 打开防乱码)
    """
    from models.entities import MabangOrder
    q = db.query(MabangOrder)

    if keyword and keyword.strip():
        kw = f"%{keyword.strip()}%"
        q = q.filter(
            (MabangOrder.platform_order_id.like(kw)) |
            (MabangOrder.erp_order_id.like(kw)) |
            (MabangOrder.sales_record_number.like(kw)) |
            (MabangOrder.buyer_name.like(kw)) |
            (MabangOrder.track_number.like(kw)) |
            (MabangOrder.track_number2.like(kw)) |
            (MabangOrder.shop_name.like(kw)) |
            (MabangOrder.my_logistics_channel_name.like(kw))
        )
    if my_logistics_channel_name and my_logistics_channel_name.strip():
        q = q.filter(MabangOrder.my_logistics_channel_name.like(f"%{my_logistics_channel_name.strip()}%"))
    if platform_order_id and platform_order_id.strip():
        raw_porder = platform_order_id.strip()
        porder_list = [s.strip() for s in re.split(r'[\s,，;；\n\r]+', raw_porder) if s.strip()]
        if len(porder_list) > 1:
            q = q.filter(MabangOrder.platform_order_id.in_(porder_list))
        elif len(porder_list) == 1:
            q = q.filter(MabangOrder.platform_order_id == porder_list[0])
    if erp_order_id and erp_order_id.strip():
        q = q.filter(MabangOrder.erp_order_id == erp_order_id.strip())
    if shop_name and shop_name.strip():
        q = q.filter(MabangOrder.shop_name.like(f"%{shop_name.strip()}%"))
    if platform_id and platform_id.strip():
        q = q.filter(MabangOrder.platform_id == platform_id.strip())
    if shipping_warehouse and shipping_warehouse.strip():
        q = q.filter(MabangOrder.shipping_warehouse.like(f"%{shipping_warehouse.strip()}%"))
    if track_number and track_number.strip():
        tn = f"%{track_number.strip()}%"
        q = q.filter((MabangOrder.track_number.like(tn)) | (MabangOrder.track_number2.like(tn)))
    if order_status and order_status.strip():
        q = q.filter(MabangOrder.order_status == order_status.strip())
    if is_new_order and is_new_order.strip():
        q = q.filter(MabangOrder.is_new_order == is_new_order.strip())
    if can_send and can_send.strip():
        q = q.filter(MabangOrder.can_send == can_send.strip())
    if platform_order_status and not isinstance(platform_order_status, (type(Query(None)), type(Ellipsis))):
        try:
            plat_status_list = []
            iterable_status = [platform_order_status] if isinstance(platform_order_status, str) else platform_order_status
            for s in iterable_status:
                if not s or not isinstance(s, str):
                    continue
                for part in s.split(","):
                    part_str = part.strip()
                    if part_str and part_str not in plat_status_list:
                        plat_status_list.append(part_str)
            if plat_status_list:
                q = q.filter(MabangOrder.platform_order_status.in_(plat_status_list))
        except Exception:
            pass
    if is_returned and is_returned.strip():
        q = q.filter(MabangOrder.is_returned == is_returned.strip())
    if is_refund and is_refund.strip():
        q = q.filter(MabangOrder.is_refund == is_refund.strip())
    if is_track_online and is_track_online.strip():
        q = q.filter(MabangOrder.is_track_online == is_track_online.strip())
    if before_status and before_status.strip():
        q = q.filter(MabangOrder.before_status == before_status.strip())
    if is_sync_logistics and is_sync_logistics.strip():
        q = q.filter(MabangOrder.is_sync_logistics == is_sync_logistics.strip())
    if is_sync_platform and is_sync_platform.strip():
        q = q.filter(MabangOrder.is_sync_platform == is_sync_platform.strip())
    if is_preorder and is_preorder.strip():
        q = q.filter(MabangOrder.is_preorder == is_preorder.strip())
    if is_resend and is_resend.strip():
        q = q.filter(MabangOrder.is_resend == is_resend.strip())
    if cancel_hwc_order and cancel_hwc_order.strip():
        q = q.filter(MabangOrder.cancel_hwc_order == cancel_hwc_order.strip())
    if cancel_logistics_order and cancel_logistics_order.strip():
        q = q.filter(MabangOrder.cancel_logistics_order == cancel_logistics_order.strip())
    if is_forecast and is_forecast.strip():
        q = q.filter(MabangOrder.is_forecast == is_forecast.strip())
    if country_code and country_code.strip():
        q = q.filter(MabangOrder.country_code == country_code.strip().upper())

    actual_c_start = create_date_start or create_date_from
    if actual_c_start and actual_c_start.strip():
        c_from = actual_c_start.strip()
        if len(c_from) == 10:
            c_from += " 00:00:00"
        q = q.filter(MabangOrder.create_date >= c_from)
    actual_c_end = create_date_end or create_date_to
    if actual_c_end and actual_c_end.strip():
        c_to = actual_c_end.strip()
        if len(c_to) == 10:
            c_to += " 23:59:59"
        q = q.filter(MabangOrder.create_date <= c_to)
    if update_time_start and update_time_start.strip():
        u_from = update_time_start.strip()
        if len(u_from) == 10:
            u_from += " 00:00:00"
        q = q.filter(MabangOrder.update_time >= u_from)
    if update_time_end and update_time_end.strip():
        u_to = update_time_end.strip()
        if len(u_to) == 10:
            u_to += " 23:59:59"
        q = q.filter(MabangOrder.update_time <= u_to)

    orders = q.order_by(MabangOrder.create_date.desc(), MabangOrder.id.desc()).all()

    STATUS_DESC = {
        "1": "1: 待处理",
        "2": "2: 配货中",
        "3": "3: 已发货",
        "4": "4: 已完成",
        "5": "5: 已作废"
    }
    RETURNED_MAP = {"1": "退货", "2": "非退货", "3": "退货完成"}
    REFUND_MAP = {"1": "已退款", "2": "未退款"}
    TRACK_ONLINE_MAP = {"0": "未上网", "1": "已上网", "2": "上网逾期", "3": "上网异常"}
    SYNC_LOGISTICS_MAP = {"0": "未交运", "1": "交运中", "2": "交运成功", "3": "交运失败"}
    SYNC_PLATFORM_MAP = {"1": "未同步", "2": "无需同步", "3": "等待同步", "7": "同步失败", "9": "同步成功"}
    PREORDER_MAP = {"1": "是", "2": "否"}

    output = io.StringIO()
    output.write('\ufeff')
    writer = csv.writer(output)

    writer.writerow([
        "平台订单号", "马帮内部单号", "平台交易号", "销售平台", "店铺名称",
        "订单状态", "待处理/配货(isNewOrder)", "平台原始状态", "订单类型描述", "可否发货",
        "退货状态", "退款状态", "上网状态", "作废前状态", "交运状态", "同步平台状态",
        "预售标识", "是否重发", "海外仓拦截", "物流拦截", "预报标识",
        "发货仓库", "商品款数", "商品总件数", "币种", "订单金额", "商品总额", "运费", "预估成本",
        "买家姓名", "国家代码", "国家名称",
        "物流公司", "物流渠道", "运单号", "追踪单号2",
        "付款时间", "发货时间", "创建时间", "更新时间", "买家留言", "卖家备注", "订单备注"
    ])

    for o in orders:
        st_code = str(o.order_status) if o.order_status is not None else ""
        st_desc = STATUS_DESC.get(st_code, st_code)
        is_new_desc = "待处理" if str(o.is_new_order) == "1" else ("配货中" if str(o.is_new_order) == "2" else (str(o.is_new_order) if o.is_new_order else ""))

        ret_val = str(o.is_returned) if o.is_returned is not None else ""
        ref_val = str(o.is_refund) if o.is_refund is not None else ""
        trk_online_val = str(o.is_track_online) if o.is_track_online is not None else ""
        sync_log_val = str(o.is_sync_logistics) if o.is_sync_logistics is not None else ""
        sync_plat_val = str(o.is_sync_platform) if o.is_sync_platform is not None else ""
        preorder_val = str(o.is_preorder) if o.is_preorder is not None else ""
        resend_val = str(o.is_resend) if o.is_resend is not None else ""
        resend_text = "是重发" if resend_val == "1" else ("非重发" if resend_val == "2" else resend_val)

        can_send_text = "可发货" if str(o.can_send) == "1" else ("不可发货" if str(o.can_send) == "2" else (str(o.can_send) if o.can_send else ""))
        forecast_text = "已预报" if str(o.is_forecast) == "1" else ("预报失败" if str(o.is_forecast) == "2" else (str(o.is_forecast) if o.is_forecast else ""))

        writer.writerow([
            f"\t{o.platform_order_id or ''}",
            f"\t{o.erp_order_id or ''}",
            f"\t{o.sales_record_number or ''}",
            o.platform_id or o.platform_code or "",
            o.shop_name or "",
            st_desc,
            is_new_desc,
            o.platform_order_status or "",
            o.order_type_descr or "",
            can_send_text,
            RETURNED_MAP.get(ret_val, ret_val),
            REFUND_MAP.get(ref_val, ref_val),
            TRACK_ONLINE_MAP.get(trk_online_val, trk_online_val),
            o.before_status or "",
            SYNC_LOGISTICS_MAP.get(sync_log_val, sync_log_val),
            SYNC_PLATFORM_MAP.get(sync_plat_val, sync_plat_val),
            PREORDER_MAP.get(preorder_val, preorder_val),
            resend_text,
            o.cancel_hwc_order or "",
            o.cancel_logistics_order or "",
            forecast_text,
            o.shipping_warehouse or "",
            o.total_item_count or 0,
            o.total_quantity or 0,
            o.currency_id or "",
            o.order_fee or 0,
            o.item_total or 0,
            o.shipping_fee or 0,
            o.order_cost or 0,
            o.buyer_name or "",
            o.country_code or "",
            o.country_name_cn or o.country_name_en or "",
            o.my_logistics_name or "",
            o.my_logistics_channel_name or "",
            f"\t{o.track_number or ''}",
            f"\t{o.track_number2 or ''}",
            o.paid_time.strftime("%Y-%m-%d %H:%M:%S") if o.paid_time else "",
            o.express_time.strftime("%Y-%m-%d %H:%M:%S") if o.express_time else "",
            o.create_date.strftime("%Y-%m-%d %H:%M:%S") if o.create_date else "",
            o.update_time.strftime("%Y-%m-%d %H:%M:%S") if o.update_time else "",
            (o.buyer_message or "").replace("\r", " ").replace("\n", " "),
            (o.seller_message or "").replace("\r", " ").replace("\n", " "),
            (o.remark or "").replace("\r", " ").replace("\n", " ")
        ])

    csv_data = output.getvalue()
    filename = f"mabang_sales_orders_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"

    return StreamingResponse(
        io.BytesIO(csv_data.encode('utf-8-sig')),
        media_type="text/csv",
        headers={
            "Content-Disposition": f"attachment; filename={filename}",
            "Access-Control-Expose-Headers": "Content-Disposition"
        }
    )


@router.get("/mabang/orders/export-items")
def export_mabang_order_items(
    keyword: Optional[str] = None,
    platform_order_id: Optional[str] = None,
    erp_order_id: Optional[str] = None,
    shop_name: Optional[str] = None,
    platform_id: Optional[str] = None,
    shipping_warehouse: Optional[str] = None,
    order_status: Optional[str] = None,
    is_new_order: Optional[str] = None,
    can_send: Optional[str] = None,
    platform_order_status: Optional[List[str]] = Query(None),
    is_returned: Optional[str] = None,
    is_refund: Optional[str] = None,
    is_track_online: Optional[str] = None,
    before_status: Optional[str] = None,
    is_sync_logistics: Optional[str] = None,
    is_sync_platform: Optional[str] = None,
    is_preorder: Optional[str] = None,
    is_resend: Optional[str] = None,
    cancel_hwc_order: Optional[str] = None,
    cancel_logistics_order: Optional[str] = None,
    is_forecast: Optional[str] = None,
    country_code: Optional[str] = None,
    create_date_start: Optional[str] = None,
    create_date_end: Optional[str] = None,
    create_date_from: Optional[str] = None,
    create_date_to: Optional[str] = None,
    update_time_start: Optional[str] = None,
    update_time_end: Optional[str] = None,
    track_number: Optional[str] = None,
    my_logistics_channel_name: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """
    按当前过滤条件导出马帮销售订单【明细级】CSV (订单头 + 关联商品SKU明细)
    """
    from models.entities import MabangOrder, MabangOrderItem
    q = db.query(MabangOrder, MabangOrderItem).outerjoin(
        MabangOrderItem,
        MabangOrder.platform_order_id == MabangOrderItem.platform_order_id
    )

    if keyword and keyword.strip():
        kw = f"%{keyword.strip()}%"
        q = q.filter(
            (MabangOrder.platform_order_id.like(kw)) |
            (MabangOrder.erp_order_id.like(kw)) |
            (MabangOrder.sales_record_number.like(kw)) |
            (MabangOrder.buyer_name.like(kw)) |
            (MabangOrder.track_number.like(kw)) |
            (MabangOrder.track_number2.like(kw)) |
            (MabangOrder.shop_name.like(kw)) |
            (MabangOrder.my_logistics_channel_name.like(kw)) |
            (MabangOrderItem.stock_sku.like(kw)) |
            (MabangOrderItem.platform_sku.like(kw)) |
            (MabangOrderItem.storage_sku.like(kw)) |
            (MabangOrderItem.title.like(kw))
        )
    if my_logistics_channel_name and my_logistics_channel_name.strip():
        q = q.filter(MabangOrder.my_logistics_channel_name.like(f"%{my_logistics_channel_name.strip()}%"))
    if platform_order_id and platform_order_id.strip():
        raw_porder = platform_order_id.strip()
        porder_list = [s.strip() for s in re.split(r'[\s,，;；\n\r]+', raw_porder) if s.strip()]
        if len(porder_list) > 1:
            q = q.filter(MabangOrder.platform_order_id.in_(porder_list))
        elif len(porder_list) == 1:
            q = q.filter(MabangOrder.platform_order_id == porder_list[0])
    if erp_order_id and erp_order_id.strip():
        q = q.filter(MabangOrder.erp_order_id == erp_order_id.strip())
    if shop_name and shop_name.strip():
        q = q.filter(MabangOrder.shop_name.like(f"%{shop_name.strip()}%"))
    if platform_id and platform_id.strip():
        q = q.filter(MabangOrder.platform_id == platform_id.strip())
    if shipping_warehouse and shipping_warehouse.strip():
        q = q.filter(MabangOrder.shipping_warehouse.like(f"%{shipping_warehouse.strip()}%"))
    if track_number and track_number.strip():
        tn = f"%{track_number.strip()}%"
        q = q.filter((MabangOrder.track_number.like(tn)) | (MabangOrder.track_number2.like(tn)))
    if order_status and order_status.strip():
        q = q.filter(MabangOrder.order_status == order_status.strip())
    if is_new_order and is_new_order.strip():
        q = q.filter(MabangOrder.is_new_order == is_new_order.strip())
    if can_send and can_send.strip():
        q = q.filter(MabangOrder.can_send == can_send.strip())
    if platform_order_status and not isinstance(platform_order_status, (type(Query(None)), type(Ellipsis))):
        try:
            plat_status_list = []
            iterable_status = [platform_order_status] if isinstance(platform_order_status, str) else platform_order_status
            for s in iterable_status:
                if not s or not isinstance(s, str):
                    continue
                for part in s.split(","):
                    part_str = part.strip()
                    if part_str and part_str not in plat_status_list:
                        plat_status_list.append(part_str)
            if plat_status_list:
                q = q.filter(MabangOrder.platform_order_status.in_(plat_status_list))
        except Exception:
            pass
    if is_returned and is_returned.strip():
        q = q.filter(MabangOrder.is_returned == is_returned.strip())
    if is_refund and is_refund.strip():
        q = q.filter(MabangOrder.is_refund == is_refund.strip())
    if is_track_online and is_track_online.strip():
        q = q.filter(MabangOrder.is_track_online == is_track_online.strip())
    if before_status and before_status.strip():
        q = q.filter(MabangOrder.before_status == before_status.strip())
    if is_sync_logistics and is_sync_logistics.strip():
        q = q.filter(MabangOrder.is_sync_logistics == is_sync_logistics.strip())
    if is_sync_platform and is_sync_platform.strip():
        q = q.filter(MabangOrder.is_sync_platform == is_sync_platform.strip())
    if is_preorder and is_preorder.strip():
        q = q.filter(MabangOrder.is_preorder == is_preorder.strip())
    if is_resend and is_resend.strip():
        q = q.filter(MabangOrder.is_resend == is_resend.strip())
    if cancel_hwc_order and cancel_hwc_order.strip():
        q = q.filter(MabangOrder.cancel_hwc_order == cancel_hwc_order.strip())
    if cancel_logistics_order and cancel_logistics_order.strip():
        q = q.filter(MabangOrder.cancel_logistics_order == cancel_logistics_order.strip())
    if is_forecast and is_forecast.strip():
        q = q.filter(MabangOrder.is_forecast == is_forecast.strip())
    if country_code and country_code.strip():
        q = q.filter(MabangOrder.country_code == country_code.strip().upper())

    actual_c_start = create_date_start or create_date_from
    if actual_c_start and actual_c_start.strip():
        c_from = actual_c_start.strip()
        if len(c_from) == 10:
            c_from += " 00:00:00"
        q = q.filter(MabangOrder.create_date >= c_from)
    actual_c_end = create_date_end or create_date_to
    if actual_c_end and actual_c_end.strip():
        c_to = actual_c_end.strip()
        if len(c_to) == 10:
            c_to += " 23:59:59"
        q = q.filter(MabangOrder.create_date <= c_to)
    if update_time_start and update_time_start.strip():
        u_from = update_time_start.strip()
        if len(u_from) == 10:
            u_from += " 00:00:00"
        q = q.filter(MabangOrder.update_time >= u_from)
    if update_time_end and update_time_end.strip():
        u_to = update_time_end.strip()
        if len(u_to) == 10:
            u_to += " 23:59:59"
        q = q.filter(MabangOrder.update_time <= u_to)

    results = q.order_by(
        MabangOrder.create_date.desc(),
        MabangOrder.id.desc(),
        MabangOrderItem.id.asc()
    ).all()

    STATUS_DESC = {
        "1": "1: 待处理",
        "2": "2: 配货中",
        "3": "3: 已发货",
        "4": "4: 已完成",
        "5": "5: 已作废"
    }
    RETURNED_MAP = {"1": "退货", "2": "非退货", "3": "退货完成"}
    REFUND_MAP = {"1": "已退款", "2": "未退款"}
    TRACK_ONLINE_MAP = {"0": "未上网", "1": "已上网", "2": "上网逾期", "3": "上网异常"}
    SYNC_LOGISTICS_MAP = {"0": "未交运", "1": "交运中", "2": "交运成功", "3": "交运失败"}
    SYNC_PLATFORM_MAP = {"1": "未同步", "2": "无需同步", "3": "等待同步", "7": "同步失败", "9": "同步成功"}
    PREORDER_MAP = {"1": "是", "2": "否"}

    output = io.StringIO()
    output.write('\ufeff')
    writer = csv.writer(output)

    writer.writerow([
        "平台订单号", "马帮内部单号", "平台交易号", "销售平台", "店铺名称",
        "订单状态", "待处理/配货(isNewOrder)", "平台原始状态", "订单类型描述", "可否发货",
        "退货状态", "退款状态", "上网状态", "作废前状态", "交运状态", "同步平台状态",
        "预售标识", "是否重发", "海外仓拦截", "物流拦截", "预报标识",
        "发货仓库", "订单总件数", "币种", "订单金额", "商品总额", "运费", "预估成本",
        "买家姓名", "国家代码", "国家名称",
        "物流公司", "物流渠道", "运单号", "追踪单号2",
        "付款时间", "发货时间", "订单创建时间", "订单更新时间",
        # 商品明细字段
        "明细ID", "马帮库存SKU", "平台销售SKU", "海外仓储SKU", "商品标题", "平台商品ID",
        "商品图片URL", "明细仓库名称", "储位/仓位", "购买数量", "平台数量", "销售单价", "原币单价", "成本单价", "单件重量(g)",
        "是否赠品", "是否组合商品", "明细状态"
    ])

    for row in results:
        o = row[0]
        it = row[1]

        st_code = str(o.order_status) if o.order_status is not None else ""
        st_desc = STATUS_DESC.get(st_code, st_code)
        is_new_desc = "待处理" if str(o.is_new_order) == "1" else ("配货中" if str(o.is_new_order) == "2" else (str(o.is_new_order) if o.is_new_order else ""))

        ret_val = str(o.is_returned) if o.is_returned is not None else ""
        ref_val = str(o.is_refund) if o.is_refund is not None else ""
        trk_online_val = str(o.is_track_online) if o.is_track_online is not None else ""
        sync_log_val = str(o.is_sync_logistics) if o.is_sync_logistics is not None else ""
        sync_plat_val = str(o.is_sync_platform) if o.is_sync_platform is not None else ""
        preorder_val = str(o.is_preorder) if o.is_preorder is not None else ""
        resend_val = str(o.is_resend) if o.is_resend is not None else ""
        resend_text = "是重发" if resend_val == "1" else ("非重发" if resend_val == "2" else resend_val)

        can_send_text = "可发货" if str(o.can_send) == "1" else ("不可发货" if str(o.can_send) == "2" else (str(o.can_send) if o.can_send else ""))
        forecast_text = "已预报" if str(o.is_forecast) == "1" else ("预报失败" if str(o.is_forecast) == "2" else (str(o.is_forecast) if o.is_forecast else ""))

        writer.writerow([
            f"\t{o.platform_order_id or ''}",
            f"\t{o.erp_order_id or ''}",
            f"\t{o.sales_record_number or ''}",
            o.platform_id or o.platform_code or "",
            o.shop_name or "",
            st_desc,
            is_new_desc,
            o.platform_order_status or "",
            o.order_type_descr or "",
            can_send_text,
            RETURNED_MAP.get(ret_val, ret_val),
            REFUND_MAP.get(ref_val, ref_val),
            TRACK_ONLINE_MAP.get(trk_online_val, trk_online_val),
            o.before_status or "",
            SYNC_LOGISTICS_MAP.get(sync_log_val, sync_log_val),
            SYNC_PLATFORM_MAP.get(sync_plat_val, sync_plat_val),
            PREORDER_MAP.get(preorder_val, preorder_val),
            resend_text,
            o.cancel_hwc_order or "",
            o.cancel_logistics_order or "",
            forecast_text,
            o.shipping_warehouse or "",
            o.total_quantity or 0,
            o.currency_id or "",
            o.order_fee or 0,
            o.item_total or 0,
            o.shipping_fee or 0,
            o.order_cost or 0,
            o.buyer_name or "",
            o.country_code or "",
            o.country_name_cn or o.country_name_en or "",
            o.my_logistics_name or "",
            o.my_logistics_channel_name or "",
            f"\t{o.track_number or ''}",
            f"\t{o.track_number2 or ''}",
            o.paid_time.strftime("%Y-%m-%d %H:%M:%S") if o.paid_time else "",
            o.express_time.strftime("%Y-%m-%d %H:%M:%S") if o.express_time else "",
            o.create_date.strftime("%Y-%m-%d %H:%M:%S") if o.create_date else "",
            o.update_time.strftime("%Y-%m-%d %H:%M:%S") if o.update_time else "",
            # 明细列
            f"\t{it.order_item_id or it.erp_order_item_id or ''}" if it else "",
            f"\t{it.stock_sku or ''}" if it else "",
            f"\t{it.platform_sku or ''}" if it else "",
            f"\t{it.storage_sku or ''}" if it else "",
            (it.title or "").replace("\r", " ").replace("\n", " ") if it else "",
            f"\t{it.item_id or ''}" if it else "",
            it.picture_url or "" if it else "",
            it.stock_warehouse_name or "" if it else "",
            it.stock_grid or "" if it else "",
            it.quantity if it else 0,
            it.platform_quantity if it else 0,
            it.sell_price or 0 if it else 0,
            it.sell_price_origin or 0 if it else 0,
            it.cost_price or 0 if it else 0,
            it.unit_weight or 0 if it else 0,
            "是" if it and str(it.is_gift) == "1" else ("否" if it and str(it.is_gift) == "2" else (it.is_gift if it else "")),
            "是" if it and str(it.is_combo) == "1" else ("否" if it and str(it.is_combo) == "2" else (it.is_combo if it else "")),
            it.status or "" if it else ""
        ])

    csv_data = output.getvalue()
    filename = f"mabang_sales_order_items_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"

    return StreamingResponse(
        io.BytesIO(csv_data.encode('utf-8-sig')),
        media_type="text/csv",
        headers={
            "Content-Disposition": f"attachment; filename={filename}",
            "Access-Control-Expose-Headers": "Content-Disposition"
        }
    )


@router.get("/mabang/orders/{platform_order_id}/details")
def get_mabang_order_details(
    platform_order_id: str,
    db: Session = Depends(get_db)
):
    """
    根据 platform_order_id 查询马帮销售订单完整详情（含头信息、全部商品明细及原始 JSON 快照）
    """
    from models.entities import MabangOrder, MabangOrderItem
    order = db.query(MabangOrder).filter(MabangOrder.platform_order_id == platform_order_id).first()
    if not order:
        raise HTTPException(status_code=404, detail="未找到对应的马帮销售订单")

    items = db.query(MabangOrderItem).filter(MabangOrderItem.platform_order_id == platform_order_id).all()

    STATUS_DESC = {
        "1": "1: 待处理",
        "2": "2: 配货中",
        "3": "3: 已发货",
        "4": "4: 已完成",
        "5": "5: 已作废"
    }

    item_list = []
    for it in items:
        item_list.append({
            "id": it.id,
            "platformOrderId": it.platform_order_id,
            "erpOrderId": it.erp_order_id,
            "erpOrderItemId": it.erp_order_item_id,
            "orderItemId": it.order_item_id,
            "stockSku": it.stock_sku,
            "platformSku": it.platform_sku,
            "storageSku": it.storage_sku,
            "title": it.title,
            "originTitle": it.origin_title,
            "itemId": it.item_id,
            "pictureUrl": it.picture_url,
            "stockWarehouseId": it.stock_warehouse_id,
            "stockWarehouseName": it.stock_warehouse_name,
            "stockGrid": it.stock_grid,
            "stockStatus": it.stock_status,
            "quantity": it.quantity,
            "platformQuantity": it.platform_quantity,
            "sellPrice": it.sell_price,
            "sellPriceOrigin": it.sell_price_origin,
            "costPrice": it.cost_price,
            "unitWeight": it.unit_weight,
            "isGift": it.is_gift,
            "isCombo": it.is_combo,
            "status": it.status
        })

    order_data = {
        "id": order.id,
        "platformOrderId": order.platform_order_id,
        "erpOrderId": order.erp_order_id,
        "salesRecordNumber": order.sales_record_number,
        "platformId": order.platform_id,
        "platformCode": order.platform_code,
        "shopId": order.shop_id,
        "shopName": order.shop_name,
        "orderStatus": order.order_status,
        "orderStatusDesc": STATUS_DESC.get(str(order.order_status), str(order.order_status) if order.order_status else "-"),
        "platformOrderStatus": order.platform_order_status,
        "orderTypeDescr": order.order_type_descr,
        "canSend": order.can_send,
        "isReturned": order.is_returned,
        "isRefund": order.is_refund,
        "isTrackOnline": order.is_track_online,
        "beforeStatus": order.before_status,
        "isSyncLogistics": order.is_sync_logistics,
        "isSyncPlatform": order.is_sync_platform,
        "is_preorder": order.is_preorder,
        "cancelHwcOrder": order.cancel_hwc_order,
        "cancelLogisticsOrder": order.cancel_logistics_order,
        "isForecast": order.is_forecast,
        "isSplit": order.is_split,
        "isResend": order.is_resend,
        "shippingWarehouse": order.shipping_warehouse,
        "shippingWarehouseId": order.shipping_warehouse_id,
        "myLogisticsName": order.my_logistics_name,
        "myLogisticsChannelName": order.my_logistics_channel_name,
        "trackNumber": order.track_number,
        "trackNumber2": order.track_number2,
        "countryCode": order.country_code,
        "countryNameCN": order.country_name_cn,
        "countryNameEN": order.country_name_en,
        "buyerUserId": order.buyer_user_id,
        "buyerName": order.buyer_name,
        "buyerMessage": order.buyer_message,
        "sellerMessage": order.seller_message,
        "remark": order.remark,
        "currencyId": order.currency_id,
        "currencyRate": order.currency_rate,
        "orderFee": order.order_fee,
        "itemTotal": order.item_total,
        "shippingFee": order.shipping_fee,
        "orderCost": order.order_cost,
        "itemTotalOrigin": order.item_total_origin,
        "totalItemCount": order.total_item_count or len(item_list),
        "totalQuantity": order.total_quantity,
        "createDate": order.create_date.strftime("%Y-%m-%d %H:%M:%S") if order.create_date else "-",
        "paidTime": order.paid_time.strftime("%Y-%m-%d %H:%M:%S") if order.paid_time else "-",
        "expressTime": order.express_time.strftime("%Y-%m-%d %H:%M:%S") if order.express_time else "-",
        "closeDate": order.close_date.strftime("%Y-%m-%d %H:%M:%S") if order.close_date else "-",
        "updateTime": order.update_time.strftime("%Y-%m-%d %H:%M:%S") if order.update_time else "-",
        "syncTime": order.sync_time.strftime("%Y-%m-%d %H:%M:%S") if order.sync_time else "-"
    }

    raw_json = None
    if order.raw_data:
        try:
            raw_json = json.loads(order.raw_data)
            if isinstance(raw_json, str):
                try:
                    raw_json = json.loads(raw_json)
                except Exception:
                    pass
        except Exception:
            raw_json = order.raw_data

    return {
        "success": True,
        "order": order_data,
        "items": item_list,
        "raw_json": raw_json,
        "raw_data": raw_json
    }


@router.post("/mabang/orders/sync")
def trigger_sync_mabang_orders(
    req: MabangOrderSyncRequest,
    db: Session = Depends(get_db)
):
    """
    手动触发马帮销售订单同步:
    - mode="window": 单个时间跨度(<=24h)增量/特定范围同步
    - mode="historical": 历史数据全量按天切片循环初始化
    """
    service = SyncService(db)
    if req.mode in ("watermark", "incremental"):
        res = service.sync_mabang_orders_incremental_watermark(
            safety_buffer_seconds=req.safety_buffer_seconds,
            max_chunk_hours=req.max_chunk_hours,
            force_start_time=req.force_start_time,
            max_slices=req.max_slices
        )
        return {"message": "马帮销售订单增量高水位线同步完成", "result": res}
    elif req.mode in ("historical", "history_init"):
        if not req.start_date or not req.end_date:
            raise HTTPException(status_code=400, detail="历史初始化模式必须指定 start_date 与 end_date (YYYY-MM-DD)")
        res = service.sync_mabang_orders_historical_sliced(
            start_date=req.start_date,
            end_date=req.end_date,
            time_field=req.time_field or "createDate",
            status=req.status,
            can_send=req.can_send or "3"
        )
        return {"message": "马帮历史销售订单切片初始化完成", "result": res}
    else:
        # window 模式
        now = datetime.now()
        u_start = req.update_time_start
        u_end = req.update_time_end
        # 如果指定了具体 platform_order_id，且前端未显式传递时间段，则不强加23小时时间范围限制，由马帮按单号直查
        if not req.platform_order_id:
            if not (u_start or req.create_date_start or req.paid_time_start or req.express_time_start):
                # 默认近 23 小时
                u_start = (now - timedelta(hours=23)).strftime("%Y-%m-%d %H:%M:%S")
                u_end = now.strftime("%Y-%m-%d %H:%M:%S")

        res = service.sync_mabang_orders_window(
            update_time_start=u_start,
            update_time_end=u_end,
            create_date_start=req.create_date_start,
            create_date_end=req.create_date_end,
            paid_time_start=req.paid_time_start,
            paid_time_end=req.paid_time_end,
            express_time_start=req.express_time_start,
            express_time_end=req.express_time_end,
            platform_order_id=req.platform_order_id,
            status=req.status,
            can_send=req.can_send or "3",
            max_pages=req.max_pages or 100
        )
        return {"message": "马帮销售订单同步完成", "result": res}


# =========================================================================
# 退货补偿规则引擎相关 API
# =========================================================================

class CompensationCandidateQueryRequest(BaseModel):
    order_status: Optional[str] = "3"
    is_returned: Optional[str] = "2"
    platform_order_status: Optional[str] = None
    platform_order_statuses: Optional[List[str]] = None
    is_refund: Optional[str] = None
    is_forecast: Optional[str] = "1"
    is_resend: Optional[str] = None
    resend_match_orig: Optional[bool] = False
    shop_name: Optional[str] = None
    my_logistics_channel_name: Optional[str] = None
    my_logistics_channel_names: Optional[List[str]] = None
    return_status: Optional[int] = 60
    source_system: Optional[str] = "YUANCANG"
    page: int = 1
    page_size: int = 50
    platform_order_id: Optional[str] = None
    source_return_sn: Optional[str] = None
    finish_time_start: Optional[str] = None
    finish_time_end: Optional[str] = None
    return_order_status: Optional[str] = None
    return_goods_status: Optional[str] = None
    update_time_start: Optional[str] = None
    update_time_end: Optional[str] = None
    warehouse_name: Optional[str] = None

class CompensationExecuteItem(BaseModel):
    platform_order_id: str
    source_return_sn: str
    source_system: Optional[str] = "YUANCANG"
    rule_code: Optional[str] = None
    policy: Optional[Dict[str, Any]] = None


class CompensationExecuteRequest(BaseModel):
    orders: List[CompensationExecuteItem]
    trigger_mode: Optional[str] = "manual"
    rule_code: Optional[str] = None
    policy: Optional[Dict[str, Any]] = None


@router.post("/compensation/candidates")
def get_compensation_candidates(
    req: CompensationCandidateQueryRequest,
    db: Session = Depends(get_db)
):
    """
    检索待补偿候选单据列表：
    多条件规则过滤马帮销售订单，并与海外仓退货单对齐，带出验货良品明细
    """
    from services.compensation_service import ReturnCompensationService
    svc = ReturnCompensationService(db=db)
    res = svc.preview_candidates(
        order_status=req.order_status,
        is_returned=req.is_returned,
        platform_order_status=req.platform_order_status,
        platform_order_statuses=req.platform_order_statuses,
        is_refund=req.is_refund,
        is_forecast=req.is_forecast,
        is_resend=req.is_resend,
        resend_match_orig=bool(req.resend_match_orig),
        shop_name=req.shop_name,
        my_logistics_channel_name=req.my_logistics_channel_name,
        my_logistics_channel_names=req.my_logistics_channel_names,
        return_status=req.return_status if (req.return_status is not None and str(req.return_status).strip() != "") else None,
        source_system=req.source_system or "YUANCANG",
        page=req.page,
        page_size=req.page_size,
        platform_order_id=req.platform_order_id,
        source_return_sn=req.source_return_sn,
        finish_time_start=req.finish_time_start,
        finish_time_end=req.finish_time_end,
        return_order_status=req.return_order_status,
        return_goods_status=req.return_goods_status,
        update_time_start=req.update_time_start,
        update_time_end=req.update_time_end,
        warehouse_name=req.warehouse_name
    )
    return res


@router.post("/compensation/candidates/export")
def export_compensation_candidates(
    req: CompensationCandidateQueryRequest,
    db: Session = Depends(get_db)
):
    """导出退货补偿候选单据列表至 CSV 文件"""
    import csv
    import io
    from fastapi.responses import StreamingResponse
    from services.compensation_service import ReturnCompensationService

    svc = ReturnCompensationService(db=db)
    # 导出时支持导出最多 10000 条匹配的候选单
    res = svc.preview_candidates(
        order_status=req.order_status,
        is_returned=req.is_returned,
        platform_order_status=req.platform_order_status,
        platform_order_statuses=req.platform_order_statuses,
        is_refund=req.is_refund,
        is_forecast=req.is_forecast,
        is_resend=req.is_resend,
        resend_match_orig=bool(req.resend_match_orig),
        shop_name=req.shop_name,
        my_logistics_channel_name=req.my_logistics_channel_name,
        my_logistics_channel_names=req.my_logistics_channel_names,
        return_status=req.return_status if (req.return_status is not None and str(req.return_status).strip() != "") else None,
        source_system=req.source_system or "YUANCANG",
        page=1,
        page_size=10000,
        platform_order_id=req.platform_order_id,
        source_return_sn=req.source_return_sn,
        finish_time_start=req.finish_time_start,
        finish_time_end=req.finish_time_end,
        return_order_status=req.return_order_status,
        return_goods_status=req.return_goods_status,
        update_time_start=req.update_time_start,
        update_time_end=req.update_time_end,
        warehouse_name=req.warehouse_name
    )

    items = res.get("items", [])

    output = io.StringIO()
    writer = csv.writer(output)
    output.write('\ufeff')  # Excel BOM

    writer.writerow([
        "平台订单号 (platformOrderId)",
        "马帮ERP订单号 (orderId)",
        "海外仓退货单号",
        "海外仓来源",
        "海外仓退货状态",
        "收货仓库",
        "物流渠道名称",
        "验货完成时间",
        "物流运单号",
        "马帮流转状态",
        "马帮退货状态",
        "马帮退款状态",
        "平台原始状态",
        "预报状态",
        "店铺名称",
        "验货总件数",
        "良品总件数",
        "实际验货明细 (SKU*良品数/总数)",
        "补偿推单状态",
        "马帮退货单号",
        "验货入库状态",
        "验货入库时间",
        "推单/入库响应信息"
    ])

    for it in items:
        cd_summary = "; ".join([
            f"{c.get('customer_sku')}(良品:{c.get('good_shelve_quantity')}/总:{c.get('quantity')})"
            for c in it.get("check_details", [])
        ])

        writer.writerow([
            it.get("platform_order_id", ""),
            it.get("erp_order_id", ""),
            it.get("source_return_sn", ""),
            it.get("source_system", ""),
            it.get("return_status_desc", "") or it.get("return_status", ""),
            it.get("receive_warehouse_name", ""),
            it.get("my_logistics_channel_name", ""),
            it.get("finish_time", ""),
            it.get("tracking_number", ""),
            it.get("order_status", ""),
            it.get("is_returned", ""),
            "已退款" if str(it.get("is_refund")) == "1" else ("未退款" if str(it.get("is_refund")) == "2" else it.get("is_refund", "")),
            it.get("platform_order_status", ""),
            "预报成功" if str(it.get("is_forecast")) == "1" else it.get("is_forecast", ""),
            it.get("shop_name", ""),
            it.get("total_check_qty", 0),
            it.get("total_good_shelve_qty", 0),
            cd_summary,
            it.get("compensate_status", ""),
            it.get("mabang_refund_order_id", ""),
            it.get("inspection_status", ""),
            it.get("inspection_time", ""),
            it.get("inspection_message", "") or it.get("push_message", "")
        ])

    output.seek(0)
    filename = f"compensation_candidates_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    return StreamingResponse(
        io.BytesIO(output.getvalue().encode('utf-8-sig')),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename={filename}"}
    )


@router.post("/compensation/execute")
def execute_compensation(
    req: CompensationExecuteRequest,
    db: Session = Depends(get_db)
):
    """
    批量执行退货补偿（以海外仓实际验货良品上架数量为准推送马帮创建退货单）
    """
    from services.compensation_service import ReturnCompensationService
    svc = ReturnCompensationService(db=db)
    order_dicts = [it.dict() for it in req.orders]
    res = svc.batch_compensate(
        order_dicts,
        trigger_mode=req.trigger_mode or "manual",
        rule_code=req.rule_code,
        policy=req.policy
    )
    return res


@router.post("/compensation/execute-single")
def execute_single_compensation(
    item: CompensationExecuteItem,
    db: Session = Depends(get_db)
):
    """
    执行单笔单据退货补偿
    """
    from services.compensation_service import ReturnCompensationService
    svc = ReturnCompensationService(db=db)
    res = svc.compensate_single_order(
        platform_order_id=item.platform_order_id,
        source_return_sn=item.source_return_sn,
        source_system=item.source_system or "YUANCANG",
        trigger_mode="manual",
        rule_code=item.rule_code,
        policy=item.policy
    )
    return res


@router.post("/compensation/inspection-warehouse")
def execute_batch_inspection_warehouse(
    req: CompensationExecuteRequest,
    db: Session = Depends(get_db)
):
    """
    批量向马帮ERP确认验货入库 (order-inspection-warehouse)
    """
    from services.compensation_service import ReturnCompensationService
    svc = ReturnCompensationService(db=db)
    order_dicts = [it.dict() for it in req.orders]
    res = svc.batch_inspection_warehouse(order_dicts)
    return res


@router.post("/compensation/inspection-warehouse-single")
def execute_single_inspection_warehouse(
    item: CompensationExecuteItem,
    db: Session = Depends(get_db)
):
    """
    单笔向马帮ERP确认验货入库 (order-inspection-warehouse)
    """
    from services.compensation_service import ReturnCompensationService
    svc = ReturnCompensationService(db=db)
    res = svc.inspection_warehouse_single_order(
        platform_order_id=item.platform_order_id,
        source_return_sn=item.source_return_sn,
        source_system=item.source_system or "YUANCANG"
    )
    return res


# =========================================================================
# 马帮销售订单直接创建退货单 (无需匹配三方海外仓退货单) API
# =========================================================================

class MabangDirectReturnRequest(BaseModel):
    platform_order_id: str
    rule_code: Optional[str] = "RULE_MABANG_DIRECT_CREATE_RETURN"
    is_sku_storage: Optional[int] = 1
    is_clear_zero: Optional[int] = 1
    return_type_category: Optional[int] = 2
    business_type: Optional[int] = 1
    remark: Optional[str] = None
    force_retry: Optional[bool] = False

class MabangBatchDirectReturnRequest(BaseModel):
    platform_order_ids: List[str]
    rule_code: Optional[str] = "RULE_MABANG_DIRECT_CREATE_RETURN"
    is_sku_storage: Optional[int] = 1
    is_clear_zero: Optional[int] = 1
    return_type_category: Optional[int] = 2
    business_type: Optional[int] = 1
    remark: Optional[str] = None

@router.post("/mabang/orders/{platform_order_id}/create-return")
def direct_create_mabang_return_order(
    platform_order_id: str,
    req: Optional[MabangDirectReturnRequest] = None,
    db: Session = Depends(get_db)
):
    """
    针对单笔马帮销售订单，直接调用马帮开放平台 order-do-return-order 创建退货单（无需三方仓单）
    """
    from services.compensation_service import ReturnCompensationService
    svc = ReturnCompensationService(db=db)
    policy = {
        "is_sku_storage": req.is_sku_storage if req else 1,
        "is_clear_zero": req.is_clear_zero if req else 1,
        "return_type_category": req.return_type_category if req else 2,
        "business_type": req.business_type if req else 1,
        "remark": req.remark if req and req.remark else f"销售订单直接建退货单: {platform_order_id}"
    }
    rule_code = req.rule_code if req and req.rule_code else "RULE_MABANG_DIRECT_CREATE_RETURN"
    force_retry = req.force_retry if req else False

    res = svc.compensate_mabang_order_direct(
        platform_order_id=platform_order_id,
        rule_code=rule_code,
        trigger_mode="manual",
        force_retry=force_retry,
        policy=policy
    )
    return res

@router.post("/mabang/orders/batch-create-return")
def batch_direct_create_mabang_return_orders(
    req: MabangBatchDirectReturnRequest,
    db: Session = Depends(get_db)
):
    """
    批量对马帮销售订单直接创建退货单（无需三方仓单）
    """
    from services.compensation_service import ReturnCompensationService
    svc = ReturnCompensationService(db=db)
    policy = {
        "is_sku_storage": req.is_sku_storage if req.is_sku_storage is not None else 1,
        "is_clear_zero": req.is_clear_zero if req.is_clear_zero is not None else 1,
        "return_type_category": req.return_type_category if req.return_type_category is not None else 2,
        "business_type": req.business_type if req.business_type is not None else 1,
        "remark": req.remark or "批量销售订单直接创建退货单"
    }
    res = svc.batch_compensate_mabang_orders_direct(
        platform_order_ids=req.platform_order_ids,
        rule_code=req.rule_code or "RULE_MABANG_DIRECT_CREATE_RETURN",
        trigger_mode="manual",
        policy=policy
    )
    return res



@router.get("/compensation/records")
def get_compensation_records(
    page: int = 1,
    page_size: int = 50,
    status: Optional[str] = None,
    compensate_status: Optional[str] = None,
    inspection_status: Optional[str] = None,
    source_system: Optional[str] = None,
    platform_order_id: Optional[str] = None,
    source_return_sn: Optional[str] = None,
    keyword: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """
    查询退货补偿执行历史与流水审计记录
    """
    from models.entities import ReturnCompensationRecord
    from sqlalchemy import or_
    q = db.query(ReturnCompensationRecord)
    
    st = status or compensate_status
    if st:
        q = q.filter(ReturnCompensationRecord.compensate_status == st.strip())
    if inspection_status:
        q = q.filter(ReturnCompensationRecord.inspection_status == inspection_status.strip())
    if source_system:
        s_sys = source_system.strip().upper()
        if s_sys == "MABANG_RETURN":
            q = q.filter(ReturnCompensationRecord.source_system.in_(["MABANG_RETURN", "MABANG"]))
        elif s_sys == "MABANG_SALES":
            q = q.filter(ReturnCompensationRecord.source_system.in_(["MABANG_SALES", "MABANG"]))
        elif s_sys == "MABANG":
            q = q.filter(ReturnCompensationRecord.source_system.in_(["MABANG", "MABANG_SALES", "MABANG_RETURN"]))
        else:
            q = q.filter(ReturnCompensationRecord.source_system == source_system.strip())
    if platform_order_id:
        q = q.filter(ReturnCompensationRecord.platform_order_id.like(f"%{platform_order_id.strip()}%"))
    if source_return_sn:
        q = q.filter(ReturnCompensationRecord.source_return_sn.like(f"%{source_return_sn.strip()}%"))
    if keyword and keyword.strip():
        kw = keyword.strip()
        q = q.filter(or_(
            ReturnCompensationRecord.platform_order_id.like(f"%{kw}%"),
            ReturnCompensationRecord.source_return_sn.like(f"%{kw}%"),
            ReturnCompensationRecord.mabang_refund_order_id.like(f"%{kw}%"),
            ReturnCompensationRecord.mabang_order_id.like(f"%{kw}%"),
            ReturnCompensationRecord.push_message.like(f"%{kw}%"),
            ReturnCompensationRecord.inspection_message.like(f"%{kw}%")
        ))

    total = q.count()
    records = q.order_by(ReturnCompensationRecord.id.desc()).offset((page - 1) * page_size).limit(page_size).all()

    items = []
    for r in records:
        items.append({
            "id": r.id,
            "rule_code": r.rule_code,
            "source_system": r.source_system,
            "source_return_sn": r.source_return_sn,
            "platform_order_id": r.platform_order_id,
            "mabang_order_id": r.mabang_order_id,
            "compensate_status": r.compensate_status,
            "mabang_refund_order_id": r.mabang_refund_order_id,
            "inspection_status": r.inspection_status or "UNINSPECTED",
            "inspection_message": r.inspection_message,
            "inspection_time": r.inspection_time.strftime("%Y-%m-%d %H:%M:%S") if r.inspection_time else "",
            "push_message": r.push_message,
            "sku_details_snapshot": r.sku_details_snapshot,
            "check_conditions_snapshot": r.check_conditions_snapshot,
            "retry_count": r.retry_count,
            "trigger_mode": r.trigger_mode,
            "created_at": r.created_at.strftime("%Y-%m-%d %H:%M:%S") if r.created_at else "",
            "updated_at": r.updated_at.strftime("%Y-%m-%d %H:%M:%S") if r.updated_at else ""
        })

    return {
        "success": True,
        "total": total,
        "page": page,
        "page_size": page_size,
        "items": items,
        "data": items
    }


@router.get("/compensation/records/export")
def export_compensation_records(
    status: Optional[str] = None,
    compensate_status: Optional[str] = None,
    inspection_status: Optional[str] = None,
    source_system: Optional[str] = None,
    platform_order_id: Optional[str] = None,
    source_return_sn: Optional[str] = None,
    keyword: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """导出退货补偿履约记录与审计流水 CSV 文件"""
    import csv
    import io
    from fastapi.responses import StreamingResponse
    from models.entities import ReturnCompensationRecord
    from sqlalchemy import or_

    q = db.query(ReturnCompensationRecord)
    st = status or compensate_status
    if st:
        q = q.filter(ReturnCompensationRecord.compensate_status == st.strip())
    if inspection_status:
        q = q.filter(ReturnCompensationRecord.inspection_status == inspection_status.strip())
    if source_system:
        s_sys = source_system.strip().upper()
        if s_sys == "MABANG_RETURN":
            q = q.filter(ReturnCompensationRecord.source_system.in_(["MABANG_RETURN", "MABANG"]))
        elif s_sys == "MABANG_SALES":
            q = q.filter(ReturnCompensationRecord.source_system.in_(["MABANG_SALES", "MABANG"]))
        elif s_sys == "MABANG":
            q = q.filter(ReturnCompensationRecord.source_system.in_(["MABANG", "MABANG_SALES", "MABANG_RETURN"]))
        else:
            q = q.filter(ReturnCompensationRecord.source_system == source_system.strip())
    if platform_order_id:
        q = q.filter(ReturnCompensationRecord.platform_order_id.like(f"%{platform_order_id.strip()}%"))
    if source_return_sn:
        q = q.filter(ReturnCompensationRecord.source_return_sn.like(f"%{source_return_sn.strip()}%"))
    if keyword and keyword.strip():
        kw = keyword.strip()
        q = q.filter(or_(
            ReturnCompensationRecord.platform_order_id.like(f"%{kw}%"),
            ReturnCompensationRecord.source_return_sn.like(f"%{kw}%"),
            ReturnCompensationRecord.mabang_refund_order_id.like(f"%{kw}%"),
            ReturnCompensationRecord.mabang_order_id.like(f"%{kw}%"),
            ReturnCompensationRecord.push_message.like(f"%{kw}%"),
            ReturnCompensationRecord.inspection_message.like(f"%{kw}%")
        ))

    records = q.order_by(ReturnCompensationRecord.id.desc()).limit(10000).all()

    output = io.StringIO()
    writer = csv.writer(output)
    output.write('\ufeff')  # Excel BOM 防止中文乱码

    writer.writerow([
        "ID",
        "匹配规则编码",
        "海外仓源系统",
        "海外仓退货单号",
        "平台订单号 (platformOrderId)",
        "马帮订单编号 (orderId)",
        "补偿推单状态",
        "马帮退货单号",
        "推单响应/提示",
        "验货入库状态",
        "验货入库响应",
        "验货入库时间",
        "触发模式",
        "重试次数",
        "商品明细快照",
        "创建记录时间"
    ])

    for r in records:
        writer.writerow([
            r.id,
            r.rule_code or "",
            r.source_system or "",
            r.source_return_sn or "",
            r.platform_order_id or "",
            r.mabang_order_id or "",
            r.compensate_status or "",
            r.mabang_refund_order_id or "",
            r.push_message or "",
            r.inspection_status or "UNINSPECTED",
            r.inspection_message or "",
            r.inspection_time.strftime("%Y-%m-%d %H:%M:%S") if r.inspection_time else "",
            r.trigger_mode or "auto",
            r.retry_count or 0,
            r.sku_details_snapshot or "",
            r.created_at.strftime("%Y-%m-%d %H:%M:%S") if r.created_at else ""
        ])

    output.seek(0)
    filename = f"return_compensation_records_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    return StreamingResponse(
        io.BytesIO(output.getvalue().encode('utf-8-sig')),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename={filename}"}
    )


# =========================================================================
# 退货验货入库单与马帮出入库流水核对排查 (Return Inspection Storage Audit)
# =========================================================================

class ReturnInspectionAuditTriggerRequest(BaseModel):
    start_date: Optional[str] = None
    end_date: Optional[str] = None
    platform_order_id: Optional[str] = None
    source_return_sn: Optional[str] = None
    stock_sku: Optional[str] = None
    source_system: Optional[str] = None
    anomaly_type: Optional[str] = "ALL"
    resolve_status: Optional[str] = "ALL"


class ReturnInspectionAuditResolveRequest(BaseModel):
    platform_order_id: str
    stock_sku: str
    resolve_status: Optional[str] = "RESOLVED"  # RESOLVED, IGNORED, UNRESOLVED
    resolution_type: Optional[str] = None
    resolved_qty: Optional[int] = 0
    operator: Optional[str] = "admin"
    remark: Optional[str] = None


class ReturnInspectionAuditBatchResolveItem(BaseModel):
    platform_order_id: str
    stock_sku: str
    resolved_qty: Optional[int] = None


class ReturnInspectionAuditBatchResolveRequest(BaseModel):
    items: List[ReturnInspectionAuditBatchResolveItem]
    resolve_status: Optional[str] = "RESOLVED"  # RESOLVED, IGNORED, UNRESOLVED
    resolution_type: Optional[str] = None
    operator: Optional[str] = "admin"
    remark: Optional[str] = None


@router.get("/return-inspection-audit/list")
def get_return_inspection_audit_list(
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    platform_order_id: Optional[str] = None,
    source_return_sn: Optional[str] = None,
    stock_sku: Optional[str] = None,
    source_system: Optional[str] = None,
    anomaly_type: Optional[str] = "ALL",
    resolve_status: Optional[str] = "ALL",
    page: int = 1,
    page_size: int = 50,
    force_refresh: bool = False,
    db: Session = Depends(get_db)
):
    """
    退货验货入库记录与马帮实际出入库流水差异核对列表（含汇总统计指标卡片与处理标记状态）
    """
    from services.compensation_service import ReturnCompensationService
    svc = ReturnCompensationService(db=db)
    result = svc.audit_return_inspection_storage_differences(
        start_date=start_date,
        end_date=end_date,
        platform_order_id=platform_order_id,
        source_return_sn=source_return_sn,
        stock_sku=stock_sku,
        source_system=source_system,
        anomaly_type=anomaly_type or "ALL",
        resolve_status=resolve_status or "ALL",
        page=page,
        page_size=page_size,
        is_export=False,
        force_refresh=force_refresh
    )
    return result


@router.get("/return-inspection-audit/export")
def export_return_inspection_audit(
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    platform_order_id: Optional[str] = None,
    source_return_sn: Optional[str] = None,
    stock_sku: Optional[str] = None,
    source_system: Optional[str] = None,
    anomaly_type: Optional[str] = "ALL",
    resolve_status: Optional[str] = "ALL",
    db: Session = Depends(get_db)
):
    """
    导出退货验货入库单与马帮出入库流水差异核对明细 CSV (UTF-8 with BOM 兼容 Excel 打开防乱码)
    """
    from services.compensation_service import ReturnCompensationService
    svc = ReturnCompensationService(db=db)
    res = svc.audit_return_inspection_storage_differences(
        start_date=start_date,
        end_date=end_date,
        platform_order_id=platform_order_id,
        source_return_sn=source_return_sn,
        stock_sku=stock_sku,
        source_system=source_system,
        anomaly_type=anomaly_type or "ALL",
        resolve_status=resolve_status or "ALL",
        is_export=True
    )
    items = res.get("items", [])

    output = io.StringIO()
    output.write('\ufeff')  # Excel BOM
    writer = csv.writer(output)

    RESOLVE_CN = {
        "UNRESOLVED": "未处理",
        "RESOLVED": "已处理/已核减",
        "IGNORED": "已确认忽略"
    }

    writer.writerow([
        "平台订单号", "海外仓退货单号", "来源系统", "马帮退货单号", "商品库存SKU",
        "核对异常分类", "异常说明",
        "处理标记状态", "处理动作类型", "核减调整件数", "操作人", "处理标记时间", "处理说明凭证",
        "单据期望良品数", "实际流水良品数", "良品多入差异(+多/-少)", "良品入库仓库", "良品流水IDs",
        "单据期望不良品数", "实际流水不良品数", "不良品多入差异(+多/-少)", "不良品入库仓库", "不良品流水IDs",
        "单据总期望数", "实际总入库数", "实际净多入数(+多/-少)",
        "验货入库时间", "最新入库流水时间"
    ])

    for it in items:
        diff_good_str = f"+{it['diff_good']}" if it['diff_good'] > 0 else str(it['diff_good'])
        diff_unq_str = f"+{it['diff_unqualified']}" if it['diff_unqualified'] > 0 else str(it['diff_unqualified'])
        diff_total_str = f"+{it['diff_total']}" if it['diff_total'] > 0 else str(it['diff_total'])
        res_st_text = RESOLVE_CN.get(it.get("resolve_status"), it.get("resolve_status") or "未处理")

        writer.writerow([
            f"\t{it.get('platform_order_id') or ''}",
            f"\t{it.get('source_return_sn') or ''}",
            it.get("source_system") or "",
            f"\t{it.get('mabang_refund_order_id') or ''}",
            f"\t{it.get('stock_sku') or ''}",
            it.get("anomaly_desc") or "",
            it.get("anomaly_type") or "",
            res_st_text,
            it.get("resolution_type") or "",
            it.get("resolved_qty", 0),
            it.get("resolve_operator") or "",
            it.get("resolved_at") or "",
            it.get("resolve_remark") or "",
            it.get("expected_good", 0),
            it.get("actual_good", 0),
            diff_good_str,
            it.get("good_warehouses") or "-",
            f"\t{it.get('good_storage_ids') or '-'}",
            it.get("expected_unqualified", 0),
            it.get("actual_unqualified", 0),
            diff_unq_str,
            it.get("unqualified_warehouses") or "-",
            f"\t{it.get('unqualified_storage_ids') or '-'}",
            it.get("expected_total", 0),
            it.get("actual_total", 0),
            diff_total_str,
            it.get("inspection_time") or "",
            it.get("latest_storage_time") or ""
        ])

    csv_data = output.getvalue()
    filename = f"return_inspection_storage_audit_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"

    return StreamingResponse(
        io.BytesIO(csv_data.encode('utf-8-sig')),
        media_type="text/csv",
        headers={
            "Content-Disposition": f"attachment; filename={filename}",
            "Access-Control-Expose-Headers": "Content-Disposition"
        }
    )


@router.get("/return-inspection-audit/resolution-logs")
def get_return_inspection_audit_resolution_logs(
    platform_order_id: str,
    stock_sku: str,
    db: Session = Depends(get_db)
):
    """
    查询退货验货差异排查指定单号与SKU的多次历史操作审计流水 (Timeline Log)
    """
    from services.compensation_service import ReturnCompensationService
    svc = ReturnCompensationService(db=db)
    return svc.get_audit_resolution_logs(
        platform_order_id=platform_order_id,
        stock_sku=stock_sku
    )


@router.post("/return-inspection-audit/resolve")
def resolve_return_inspection_audit_record(
    req: ReturnInspectionAuditResolveRequest,
    db: Session = Depends(get_db)
):
    """
    单条标记或修改退货验货流水差异排查状态 (RESOLVED/IGNORED/UNRESOLVED)
    """
    from services.compensation_service import ReturnCompensationService
    svc = ReturnCompensationService(db=db)
    try:
        res = svc.resolve_audit_difference(
            platform_order_id=req.platform_order_id,
            stock_sku=req.stock_sku,
            resolve_status=req.resolve_status or "RESOLVED",
            resolution_type=req.resolution_type,
            resolved_qty=req.resolved_qty or 0,
            operator=req.operator or "admin",
            remark=req.remark
        )
        return res
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.post("/return-inspection-audit/batch-resolve")
def batch_resolve_return_inspection_audit_records(
    req: ReturnInspectionAuditBatchResolveRequest,
    db: Session = Depends(get_db)
):
    """
    批量标记退货验货流水差异排查状态
    """
    from services.compensation_service import ReturnCompensationService
    svc = ReturnCompensationService(db=db)
    try:
        items_payload = [item.dict() for item in req.items]
        res = svc.batch_resolve_audit_differences(
            items=items_payload,
            resolve_status=req.resolve_status or "RESOLVED",
            resolution_type=req.resolution_type,
            operator=req.operator or "admin",
            remark=req.remark
        )
        return res
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.post("/return-inspection-audit/trigger")
def trigger_return_inspection_audit(
    req: Optional[ReturnInspectionAuditTriggerRequest] = None,
    db: Session = Depends(get_db)
):
    """
    手动即时触发退货验货流水核对排查
    """
    from services.compensation_service import ReturnCompensationService
    svc = ReturnCompensationService(db=db)
    res = svc.audit_return_inspection_storage_differences(
        start_date=req.start_date if req else None,
        end_date=req.end_date if req else None,
        platform_order_id=req.platform_order_id if req else None,
        source_return_sn=req.source_return_sn if req else None,
        stock_sku=req.stock_sku if req else None,
        source_system=req.source_system if req else None,
        anomaly_type=req.anomaly_type if req else "ALL",
        resolve_status=req.resolve_status if req else "ALL",
        page=1,
        page_size=20,
        is_export=False,
        force_refresh=True
    )
    return {
        "message": "核对排查完成",
        "summary": res.get("summary", {}),
        "total": res.get("total", 0),
        "preview_items": res.get("items", [])[:10]
    }



# ==========================================
# 退货补偿规则配置 CRUD 接口
# ==========================================

class ReturnCompensationRuleCreateOrUpdateReq(BaseModel):
    rule_code: str
    rule_name: str
    rule_type: Optional[str] = "CREATE_RETURN"
    source_system: Optional[str] = "YUANCANG"
    is_active: Optional[int] = 1
    priority: Optional[int] = 100
    days_back: Optional[int] = 15
    mabang_conditions: Optional[Dict[str, Any]] = None
    warehouse_conditions: Optional[Dict[str, Any]] = None
    compensation_policy: Optional[Dict[str, Any]] = None
    remark: Optional[str] = None


@router.get("/compensation/rules")
def get_compensation_rules(rule_type: Optional[str] = None, db: Session = Depends(get_db)):
    """获取所有退货补偿配置规则列表 (支持按 rule_type 筛选)"""
    from models.entities import ReturnCompensationRule
    q = db.query(ReturnCompensationRule)
    if rule_type:
        q = q.filter(ReturnCompensationRule.rule_type == rule_type)

    rules = q.order_by(
        ReturnCompensationRule.priority.desc(),
        ReturnCompensationRule.id.asc()
    ).all()

    items = []
    for r in rules:
        mb_cond = {}
        if r.mabang_conditions:
            try:
                mb_cond = json.loads(r.mabang_conditions) if isinstance(r.mabang_conditions, str) else r.mabang_conditions
            except Exception:
                mb_cond = {}

        wh_cond = {}
        if r.warehouse_conditions:
            try:
                wh_cond = json.loads(r.warehouse_conditions) if isinstance(r.warehouse_conditions, str) else r.warehouse_conditions
            except Exception:
                wh_cond = {}

        comp_pol = {}
        if r.compensation_policy:
            try:
                comp_pol = json.loads(r.compensation_policy) if isinstance(r.compensation_policy, str) else r.compensation_policy
            except Exception:
                comp_pol = {}

        items.append({
            "id": r.id,
            "rule_code": r.rule_code,
            "rule_name": r.rule_name,
            "rule_type": r.rule_type or "CREATE_RETURN",
            "source_system": r.source_system,
            "is_active": r.is_active,
            "priority": r.priority,
            "days_back": r.days_back or 15,
            "mabang_conditions": mb_cond,
            "warehouse_conditions": wh_cond,
            "compensation_policy": comp_pol,
            "remark": r.remark or "",
            "created_at": r.created_at.strftime("%Y-%m-%d %H:%M:%S") if r.created_at else "",
            "updated_at": r.updated_at.strftime("%Y-%m-%d %H:%M:%S") if r.updated_at else ""
        })

    return {
        "success": True,
        "total": len(items),
        "data": items
    }


@router.post("/compensation/rules")
def save_compensation_rule(req: ReturnCompensationRuleCreateOrUpdateReq, db: Session = Depends(get_db)):
    """保存或更新退货补偿规则 (根据 rule_code 自动判重与更新)"""
    from models.entities import ReturnCompensationRule
    code = req.rule_code.strip()
    if not code:
        raise HTTPException(status_code=400, detail="规则编码不能为空")
    if not req.rule_name or not req.rule_name.strip():
        raise HTTPException(status_code=400, detail="规则名称不能为空")

    rule = db.query(ReturnCompensationRule).filter(ReturnCompensationRule.rule_code == code).first()
    if not rule:
        rule = ReturnCompensationRule(rule_code=code)
        db.add(rule)

    rule.rule_name = req.rule_name.strip()
    rule.rule_type = (req.rule_type or "CREATE_RETURN").strip()
    rule.source_system = (req.source_system or "YUANCANG").strip()
    rule.is_active = 1 if req.is_active is None or req.is_active == 1 else 0
    rule.priority = int(req.priority or 100)
    rule.days_back = int(req.days_back or 15)
    rule.mabang_conditions = json.dumps(req.mabang_conditions or {}, ensure_ascii=False)
    rule.warehouse_conditions = json.dumps(req.warehouse_conditions or {}, ensure_ascii=False)
    rule.compensation_policy = json.dumps(req.compensation_policy or {}, ensure_ascii=False)
    rule.remark = req.remark.strip() if req.remark else ""

    db.commit()
    db.refresh(rule)

    return {
        "success": True,
        "message": f"规则 [{rule.rule_code}] 保存成功",
        "rule_id": rule.id
    }


@router.delete("/compensation/rules/{rule_code}")
def delete_compensation_rule(rule_code: str, db: Session = Depends(get_db)):
    """删除指定的退货补偿规则"""
    from models.entities import ReturnCompensationRule
    rule = db.query(ReturnCompensationRule).filter(ReturnCompensationRule.rule_code == rule_code).first()
    if not rule:
        raise HTTPException(status_code=404, detail=f"未找到规则: {rule_code}")

    db.delete(rule)
    db.commit()
    return {
        "success": True,
        "message": f"规则 [{rule_code}] 已成功删除"
    }


@router.post("/compensation/rules/{rule_code}/toggle")
def toggle_compensation_rule_status(rule_code: str, db: Session = Depends(get_db)):
    """一键切换规则启用/停用状态"""
    from models.entities import ReturnCompensationRule
    rule = db.query(ReturnCompensationRule).filter(ReturnCompensationRule.rule_code == rule_code).first()
    if not rule:
        raise HTTPException(status_code=404, detail=f"未找到规则: {rule_code}")

    rule.is_active = 0 if rule.is_active == 1 else 1
    db.commit()
    return {
        "success": True,
        "rule_code": rule_code,
        "is_active": rule.is_active,
        "message": f"规则 [{rule_code}] 已{'启用' if rule.is_active == 1 else '停用'}"
    }


# =========================================================================
# 马帮ERP FBA货件 (调拨发货列表 hwc-shippbatch-get-shipment-list) API
# =========================================================================

class MabangFbaShipmentSyncRequest(BaseModel):
    status: Optional[str] = ""
    shipment_ids: Optional[str] = None
    batch_noes: Optional[str] = None
    create_time_start: Optional[str] = None
    create_time_end: Optional[str] = None
    time_last_modified_start: Optional[str] = None
    time_last_modified_end: Optional[str] = None
    modified_time_start: Optional[str] = None
    modified_time_end: Optional[str] = None
    max_pages: Optional[int] = 100


def _build_mabang_fba_shipments_query(
    db: Session,
    keyword: Optional[str] = None,
    shipment_id: Optional[str] = None,
    batch_no: Optional[str] = None,
    shop_name: Optional[str] = None,
    warehouse_name: Optional[str] = None,
    shipment_status: Optional[str] = None,
    status: Optional[str] = None,
    is_over: Optional[str] = None,
    create_time_start: Optional[str] = None,
    create_time_end: Optional[str] = None,
    modified_time_start: Optional[str] = None,
    modified_time_end: Optional[str] = None
):
    from sqlalchemy import or_
    q = db.query(MabangFbaShipment)

    if shipment_id and shipment_id.strip():
        s_ids = [x.strip() for x in shipment_id.replace("，", ",").split(",") if x.strip()]
        if len(s_ids) == 1:
            q = q.filter(MabangFbaShipment.shipment_id.like(f"%{s_ids[0]}%"))
        elif len(s_ids) > 1:
            q = q.filter(MabangFbaShipment.shipment_id.in_(s_ids))

    if batch_no and batch_no.strip():
        q = q.filter(MabangFbaShipment.batch_no.like(f"%{batch_no.strip()}%"))

    if shop_name and shop_name.strip():
        q = q.filter(MabangFbaShipment.shop_name.like(f"%{shop_name.strip()}%"))

    if warehouse_name and warehouse_name.strip():
        q = q.filter(MabangFbaShipment.warehouse_name.like(f"%{warehouse_name.strip()}%"))

    if shipment_status and shipment_status.strip():
        q = q.filter(MabangFbaShipment.shipment_status == shipment_status.strip())

    if status and str(status).strip():
        q = q.filter(MabangFbaShipment.status == str(status).strip())

    if is_over and str(is_over).strip():
        q = q.filter(MabangFbaShipment.is_over == str(is_over).strip())

    if create_time_start and create_time_start.strip():
        ts = create_time_start.strip()
        if len(ts) == 10:
            ts += " 00:00:00"
        q = q.filter(MabangFbaShipment.create_time >= ts)

    if create_time_end and create_time_end.strip():
        te = create_time_end.strip()
        if len(te) == 10:
            te += " 23:59:59"
        q = q.filter(MabangFbaShipment.create_time <= te)

    if modified_time_start and modified_time_start.strip():
        ms = modified_time_start.strip()
        if len(ms) == 10:
            ms += " 00:00:00"
        q = q.filter(MabangFbaShipment.time_last_modified >= ms)

    if modified_time_end and modified_time_end.strip():
        me = modified_time_end.strip()
        if len(me) == 10:
            me += " 23:59:59"
        q = q.filter(MabangFbaShipment.time_last_modified <= me)

    if keyword and keyword.strip():
        kw = keyword.strip()
        # 既支持按头表字段模糊查，也支持按明细表 SKU / ASIN / FNSKU 反查货件编号
        matched_ship_ids = [
            r[0] for r in db.query(MabangFbaShipmentItem.shipment_id).filter(
                or_(
                    MabangFbaShipmentItem.platform_sku.like(f"%{kw}%"),
                    MabangFbaShipmentItem.stock_sku.like(f"%{kw}%"),
                    MabangFbaShipmentItem.asin.like(f"%{kw}%"),
                    MabangFbaShipmentItem.fnsku.like(f"%{kw}%")
                )
            ).distinct().limit(500).all()
        ]
        conds = [
            MabangFbaShipment.shipment_id.like(f"%{kw}%"),
            MabangFbaShipment.batch_no.like(f"%{kw}%"),
            MabangFbaShipment.shipp_name.like(f"%{kw}%"),
            MabangFbaShipment.shop_name.like(f"%{kw}%"),
            MabangFbaShipment.warehouse_name.like(f"%{kw}%"),
            MabangFbaShipment.content.like(f"%{kw}%")
        ]
        if matched_ship_ids:
            conds.append(MabangFbaShipment.shipment_id.in_(matched_ship_ids))
        q = q.filter(or_(*conds))

    return q


@router.get("/mabang/fba-shipments")
def list_mabang_fba_shipments(
    keyword: Optional[str] = None,
    shipment_id: Optional[str] = None,
    batch_no: Optional[str] = None,
    shop_name: Optional[str] = None,
    warehouse_name: Optional[str] = None,
    shipment_status: Optional[str] = None,
    status: Optional[str] = None,
    is_over: Optional[str] = None,
    create_time_start: Optional[str] = None,
    create_time_end: Optional[str] = None,
    modified_time_start: Optional[str] = None,
    modified_time_end: Optional[str] = None,
    page: int = 1,
    page_size: int = 20,
    db: Session = Depends(get_db)
):
    """分页查询马帮FBA货件(调拨发货列表)及明细摘要"""
    q = _build_mabang_fba_shipments_query(
        db=db,
        keyword=keyword,
        shipment_id=shipment_id,
        batch_no=batch_no,
        shop_name=shop_name,
        warehouse_name=warehouse_name,
        shipment_status=shipment_status,
        status=status,
        is_over=is_over,
        create_time_start=create_time_start,
        create_time_end=create_time_end,
        modified_time_start=modified_time_start,
        modified_time_end=modified_time_end
    )

    total = q.count()
    offset = max(0, (page - 1) * page_size)
    rows = q.order_by(
        MabangFbaShipment.create_time.desc(),
        MabangFbaShipment.id.desc()
    ).offset(offset).limit(page_size).all()

    ship_ids = [r.shipment_id for r in rows if r.shipment_id]
    items_map: Dict[str, List[Dict[str, Any]]] = {}
    if ship_ids:
        item_rows = db.query(MabangFbaShipmentItem).filter(
            MabangFbaShipmentItem.shipment_id.in_(ship_ids)
        ).order_by(MabangFbaShipmentItem.id.asc()).all()
        for it in item_rows:
            items_map.setdefault(it.shipment_id, []).append({
                "id": it.id,
                "platformSku": it.platform_sku or "-",
                "stockSku": it.stock_sku or "-",
                "asin": it.asin or "-",
                "fnsku": it.fnsku or "-",
                "stockType": it.stock_type or "1",
                "pictureUrl": it.picture_url or "",
                "applyQuantity": it.apply_quantity or 0,
                "deliveryQuantity": it.delivery_quantity or 0,
                "receivedQuantity": it.received_quantity or 0
            })

    status_label_map = {
        "1": "等待发货",
        "2": "已发货",
        "3": "已签收",
        "4": "已删除"
    }

    data_list = []
    for r in rows:
        s_items = items_map.get(r.shipment_id, [])
        preview_parts = []
        for it in s_items[:3]:
            sku_label = it["stockSku"] if it["stockSku"] and it["stockSku"] != "-" else it["platformSku"]
            preview_parts.append(f"{sku_label} (发:{it['deliveryQuantity']}/收:{it['receivedQuantity']})")
        if len(s_items) > 3:
            preview_parts.append(f"...共{len(s_items)}项")

        sku_cnt = r.total_item_count or len(s_items)
        box_cnt = r.total_box_count or 0
        apply_qty = r.total_apply_qty or 0
        deliv_qty = r.total_delivery_qty or 0
        recv_qty = r.total_received_qty or 0

        data_list.append({
            "id": r.id,
            "shipmentId": r.shipment_id,
            "mabangId": r.mabang_id or "",
            "batchNo": r.batch_no or "",
            "shippName": r.shipp_name or "",
            "shipmentStatus": r.shipment_status or "",
            "status": r.status or "",
            "statusDesc": status_label_map.get(str(r.status), str(r.status or "-")),
            "isOver": r.is_over or "",
            "isOverDesc": "已完成" if str(r.is_over) == "1" else ("未完成" if str(r.is_over) == "2" else "-"),
            "shopId": r.shop_id or "",
            "shopName": r.shop_name or "",
            "warehouseId": r.warehouse_id or "",
            "warehouseName": r.warehouse_name or "",
            "warehouseCode": r.warehouse_code or "",
            "fbaWarehouseId": r.fba_warehouse_id or "",
            "cityCode": r.city_code or "",
            "startportCode": r.startport_code or "",
            "endportCode": r.endport_code or "",
            "content": r.content or "",
            "skuCount": sku_cnt,
            "totalItemCount": sku_cnt,
            "boxCount": box_cnt,
            "totalBoxCount": box_cnt,
            "totalApplyQuantity": apply_qty,
            "totalApplyQty": apply_qty,
            "totalDeliveryQuantity": deliv_qty,
            "totalDeliveryQty": deliv_qty,
            "totalReceivedQuantity": recv_qty,
            "totalReceivedQty": recv_qty,
            "itemPreview": s_items,
            "itemPreviewText": " | ".join(preview_parts) if preview_parts else "-",
            "itemList": s_items,
            "expressTime": r.express_time.strftime("%Y-%m-%d %H:%M:%S") if r.express_time else "",
            "createTime": r.create_time.strftime("%Y-%m-%d %H:%M:%S") if r.create_time else "",
            "timeLastModified": r.time_last_modified.strftime("%Y-%m-%d %H:%M:%S") if r.time_last_modified else "",
            "overTime": r.over_time.strftime("%Y-%m-%d %H:%M:%S") if r.over_time else "",
            "syncTime": r.sync_time.strftime("%Y-%m-%d %H:%M:%S") if r.sync_time else ""
        })

    # 获取筛选项下拉备选值
    shops = [x[0] for x in db.query(MabangFbaShipment.shop_name).filter(MabangFbaShipment.shop_name.isnot(None), MabangFbaShipment.shop_name != "").distinct().order_by(MabangFbaShipment.shop_name).all()]
    warehouses = [x[0] for x in db.query(MabangFbaShipment.warehouse_name).filter(MabangFbaShipment.warehouse_name.isnot(None), MabangFbaShipment.warehouse_name != "").distinct().order_by(MabangFbaShipment.warehouse_name).all()]
    amz_statuses = [x[0] for x in db.query(MabangFbaShipment.shipment_status).filter(MabangFbaShipment.shipment_status.isnot(None), MabangFbaShipment.shipment_status != "").distinct().order_by(MabangFbaShipment.shipment_status).all()]

    payload_data = {
        "total": total,
        "page": page,
        "page_size": page_size,
        "items": data_list,
        "shops": shops,
        "warehouses": warehouses,
        "shipmentStatuses": amz_statuses
    }

    return {
        "status": "success",
        "success": True,
        "total": total,
        "page": page,
        "page_size": page_size,
        "items": data_list,
        "data": payload_data,
        "filters": {
            "shops": shops,
            "warehouses": warehouses,
            "shipmentStatuses": amz_statuses
        }
    }


@router.get("/mabang/fba-shipments/export")
def export_mabang_fba_shipments_csv(
    keyword: Optional[str] = None,
    shipment_id: Optional[str] = None,
    batch_no: Optional[str] = None,
    shop_name: Optional[str] = None,
    warehouse_name: Optional[str] = None,
    shipment_status: Optional[str] = None,
    status: Optional[str] = None,
    is_over: Optional[str] = None,
    create_time_start: Optional[str] = None,
    create_time_end: Optional[str] = None,
    modified_time_start: Optional[str] = None,
    modified_time_end: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """导出马帮FBA货件主表 CSV"""
    q = _build_mabang_fba_shipments_query(
        db=db,
        keyword=keyword,
        shipment_id=shipment_id,
        batch_no=batch_no,
        shop_name=shop_name,
        warehouse_name=warehouse_name,
        shipment_status=shipment_status,
        status=status,
        is_over=is_over,
        create_time_start=create_time_start,
        create_time_end=create_time_end,
        modified_time_start=modified_time_start,
        modified_time_end=modified_time_end
    )
    rows = q.order_by(MabangFbaShipment.create_time.desc(), MabangFbaShipment.id.desc()).limit(10000).all()

    status_label_map = {"1": "等待发货", "2": "已发货", "3": "已签收", "4": "已删除"}

    output = io.StringIO()
    writer = csv.writer(output)
    output.write('\ufeff')
    writer.writerow([
        "FBA货件编号(shipmentId)",
        "马帮内部ID",
        "批次号(batchNo)",
        "货件申报名称(shippName)",
        "亚马逊状态(ShipmentStatus)",
        "马帮本地状态(status)",
        "是否完成(isOver)",
        "店铺名称(shopName)",
        "发货仓库(warehouseName)",
        "FBA仓库ID(fbaWarehouseId)",
        "SKU种类数",
        "总申报数量",
        "总发货数量",
        "总签收数量",
        "总箱数",
        "创建时间(createTime)",
        "发货时间(expressTime)",
        "最后修改时间(timeLastModified)",
        "完成时间(overTime)",
        "备注(content)",
        "本地同步时间"
    ])
    for r in rows:
        writer.writerow([
            r.shipment_id or "",
            r.mabang_id or "",
            r.batch_no or "",
            r.shipp_name or "",
            r.shipment_status or "",
            status_label_map.get(str(r.status), str(r.status or "")),
            "已完成" if str(r.is_over) == "1" else ("未完成" if str(r.is_over) == "2" else ""),
            r.shop_name or "",
            r.warehouse_name or "",
            r.fba_warehouse_id or "",
            r.total_item_count or 0,
            r.total_apply_qty or 0,
            r.total_delivery_qty or 0,
            r.total_received_qty or 0,
            r.total_box_count or 0,
            r.create_time.strftime("%Y-%m-%d %H:%M:%S") if r.create_time else "",
            r.express_time.strftime("%Y-%m-%d %H:%M:%S") if r.express_time else "",
            r.time_last_modified.strftime("%Y-%m-%d %H:%M:%S") if r.time_last_modified else "",
            r.over_time.strftime("%Y-%m-%d %H:%M:%S") if r.over_time else "",
            r.content or "",
            r.sync_time.strftime("%Y-%m-%d %H:%M:%S") if r.sync_time else ""
        ])

    output.seek(0)
    filename = f"mabang_fba_shipments_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    return StreamingResponse(
        io.BytesIO(output.getvalue().encode("utf-8-sig")),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename={filename}"}
    )


@router.get("/mabang/fba-shipments/export-items")
def export_mabang_fba_shipment_items_csv(
    keyword: Optional[str] = None,
    shipment_id: Optional[str] = None,
    batch_no: Optional[str] = None,
    shop_name: Optional[str] = None,
    warehouse_name: Optional[str] = None,
    shipment_status: Optional[str] = None,
    status: Optional[str] = None,
    is_over: Optional[str] = None,
    create_time_start: Optional[str] = None,
    create_time_end: Optional[str] = None,
    modified_time_start: Optional[str] = None,
    modified_time_end: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """按商品SKU明细行导出马帮FBA货件 CSV"""
    q = _build_mabang_fba_shipments_query(
        db=db,
        keyword=keyword,
        shipment_id=shipment_id,
        batch_no=batch_no,
        shop_name=shop_name,
        warehouse_name=warehouse_name,
        shipment_status=shipment_status,
        status=status,
        is_over=is_over,
        create_time_start=create_time_start,
        create_time_end=create_time_end,
        modified_time_start=modified_time_start,
        modified_time_end=modified_time_end
    )
    shipments = q.order_by(MabangFbaShipment.create_time.desc(), MabangFbaShipment.id.desc()).limit(5000).all()
    ship_map = {s.shipment_id: s for s in shipments if s.shipment_id}
    ship_ids = list(ship_map.keys())

    item_rows = []
    if ship_ids:
        item_rows = db.query(MabangFbaShipmentItem).filter(
            MabangFbaShipmentItem.shipment_id.in_(ship_ids)
        ).order_by(MabangFbaShipmentItem.shipment_id.desc(), MabangFbaShipmentItem.id.asc()).all()

    status_label_map = {"1": "等待发货", "2": "已发货", "3": "已签收", "4": "已删除"}

    output = io.StringIO()
    writer = csv.writer(output)
    output.write('\ufeff')
    writer.writerow([
        "FBA货件编号(shipmentId)",
        "货件申报名称(shippName)",
        "亚马逊状态(ShipmentStatus)",
        "马帮本地状态(status)",
        "店铺名称(shopName)",
        "发货仓库(warehouseName)",
        "平台SKU/MSKU(platformSku)",
        "本地库存SKU(stockSku)",
        "ASIN",
        "FNSKU",
        "商品类型(stockType)",
        "申报数量(applyQuantity)",
        "发货数量(deliveryQuantity)",
        "签收数量(receivedQuantity)",
        "创建时间(createTime)",
        "发货时间(expressTime)",
        "最后修改时间(timeLastModified)"
    ])

    for it in item_rows:
        s = ship_map.get(it.shipment_id)
        writer.writerow([
            it.shipment_id or "",
            s.shipp_name if s else "",
            s.shipment_status if s else "",
            status_label_map.get(str(s.status), str(s.status or "")) if s else "",
            s.shop_name if s else "",
            (it.warehouse_name or (s.warehouse_name if s else "")) or "",
            it.platform_sku or "",
            it.stock_sku or "",
            it.asin or "",
            it.fnsku or "",
            "组合商品" if str(it.stock_type) == "2" else "普通商品",
            it.apply_quantity or 0,
            it.delivery_quantity or 0,
            it.received_quantity or 0,
            s.create_time.strftime("%Y-%m-%d %H:%M:%S") if (s and s.create_time) else "",
            s.express_time.strftime("%Y-%m-%d %H:%M:%S") if (s and s.express_time) else "",
            s.time_last_modified.strftime("%Y-%m-%d %H:%M:%S") if (s and s.time_last_modified) else ""
        ])

    output.seek(0)
    filename = f"mabang_fba_shipment_items_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    return StreamingResponse(
        io.BytesIO(output.getvalue().encode("utf-8-sig")),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename={filename}"}
    )


@router.get("/mabang/fba-shipments/{shipment_id}/details")
def get_mabang_fba_shipment_detail(
    shipment_id: str,
    db: Session = Depends(get_db)
):
    """查询单个马帮FBA货件详情、商品明细(itemList)、箱子信息(boxInfo)、头程费用明细及原始JSON(raw_data)"""
    shipment = db.query(MabangFbaShipment).filter(
        MabangFbaShipment.shipment_id == shipment_id
    ).first()
    if not shipment:
        raise HTTPException(status_code=404, detail=f"未找到马帮FBA货件: {shipment_id}")

    items = db.query(MabangFbaShipmentItem).filter(
        MabangFbaShipmentItem.shipment_id == shipment_id
    ).order_by(MabangFbaShipmentItem.id.asc()).all()

    item_list = []
    for it in items:
        local_info = []
        if it.local_info_json:
            try:
                local_info = json.loads(it.local_info_json)
            except Exception:
                local_info = []
        heading_cost = []
        if it.heading_cost_json:
            try:
                heading_cost = json.loads(it.heading_cost_json)
            except Exception:
                heading_cost = []

        item_list.append({
            "id": it.id,
            "shipmentId": it.shipment_id,
            "mabangShipmentId": it.mabang_shipment_id or "-",
            "fbaStockId": it.fba_stock_id or "-",
            "platformSku": it.platform_sku or "-",
            "stockSku": it.stock_sku or "-",
            "asin": it.asin or "-",
            "fnsku": it.fnsku or "-",
            "stockType": it.stock_type or "1",
            "stockTypeDesc": "组合商品" if str(it.stock_type) == "2" else "普通商品",
            "pictureUrl": it.picture_url or "",
            "warehouseId": it.warehouse_id or "-",
            "warehouseName": it.warehouse_name or "-",
            "applyQuantity": it.apply_quantity or 0,
            "deliveryQuantity": it.delivery_quantity or 0,
            "receivedQuantity": it.received_quantity or 0,
            "localInfo": local_info,
            "headingcostdetail": heading_cost
        })

    box_info = []
    if shipment.box_info_json:
        try:
            box_info = json.loads(shipment.box_info_json)
        except Exception:
            box_info = []

    heading_cost_list = []
    if shipment.heading_cost_json:
        try:
            heading_cost_list = json.loads(shipment.heading_cost_json)
        except Exception:
            heading_cost_list = []

    status_label_map = {"1": "等待发货", "2": "已发货", "3": "已签收", "4": "已删除"}

    sku_cnt = shipment.total_item_count or len(item_list)
    box_cnt = shipment.total_box_count or len(box_info)
    apply_qty = shipment.total_apply_qty or 0
    deliv_qty = shipment.total_delivery_qty or 0
    recv_qty = shipment.total_received_qty or 0

    shipment_data = {
        "id": shipment.id,
        "shipmentId": shipment.shipment_id,
        "mabangId": shipment.mabang_id or "-",
        "batchNo": shipment.batch_no or "-",
        "shippName": shipment.shipp_name or "-",
        "shipmentStatus": shipment.shipment_status or "-",
        "status": shipment.status or "-",
        "statusDesc": status_label_map.get(str(shipment.status), str(shipment.status or "-")),
        "isOver": shipment.is_over or "-",
        "isOverDesc": "已完成" if str(shipment.is_over) == "1" else ("未完成" if str(shipment.is_over) == "2" else "-"),
        "shopId": shipment.shop_id or "-",
        "shopName": shipment.shop_name or "-",
        "warehouseId": shipment.warehouse_id or "-",
        "warehouseName": shipment.warehouse_name or "-",
        "warehouseCode": shipment.warehouse_code or "-",
        "fbaWarehouseId": shipment.fba_warehouse_id or "-",
        "cityCode": shipment.city_code or "-",
        "startportCode": shipment.startport_code or "-",
        "endportCode": shipment.endport_code or "-",
        "content": shipment.content or "",
        "skuCount": sku_cnt,
        "totalItemCount": sku_cnt,
        "boxCount": box_cnt,
        "totalBoxCount": box_cnt,
        "totalApplyQuantity": apply_qty,
        "totalApplyQty": apply_qty,
        "totalDeliveryQuantity": deliv_qty,
        "totalDeliveryQty": deliv_qty,
        "totalReceivedQuantity": recv_qty,
        "totalReceivedQty": recv_qty,
        "expressTime": shipment.express_time.strftime("%Y-%m-%d %H:%M:%S") if shipment.express_time else "-",
        "createTime": shipment.create_time.strftime("%Y-%m-%d %H:%M:%S") if shipment.create_time else "-",
        "timeLastModified": shipment.time_last_modified.strftime("%Y-%m-%d %H:%M:%S") if shipment.time_last_modified else "-",
        "overTime": shipment.over_time.strftime("%Y-%m-%d %H:%M:%S") if shipment.over_time else "-",
        "syncTime": shipment.sync_time.strftime("%Y-%m-%d %H:%M:%S") if shipment.sync_time else "-"
    }

    raw_json = None
    raw_data_str = shipment.raw_data or "{}"
    if shipment.raw_data:
        try:
            raw_json = json.loads(shipment.raw_data)
            if isinstance(raw_json, str):
                try:
                    raw_json = json.loads(raw_json)
                except Exception:
                    pass
        except Exception:
            raw_json = None

    detail_payload = {
        "shipment": shipment_data,
        "items": item_list,
        "box_info": box_info,
        "heading_cost": heading_cost_list,
        "raw_json": raw_json,
        "raw_data": raw_data_str
    }

    return {
        "status": "success",
        "success": True,
        "data": detail_payload,
        "shipment": shipment_data,
        "items": item_list,
        "box_info": box_info,
        "heading_cost": heading_cost_list,
        "raw_json": raw_json,
        "raw_data": raw_data_str
    }


class MabangReturnStorageAuditResolveRequest(BaseModel):
    return_order_id: str
    stock_sku: str
    resolve_status: Optional[str] = "RESOLVED"  # RESOLVED, IGNORED, UNRESOLVED
    resolution_type: Optional[str] = None
    resolved_qty: Optional[int] = 0
    operator: Optional[str] = "admin"
    remark: Optional[str] = None


class MabangReturnStorageAuditBatchResolveItem(BaseModel):
    return_order_id: str
    stock_sku: str
    resolved_qty: Optional[int] = None


class MabangReturnStorageAuditBatchResolveRequest(BaseModel):
    items: List[MabangReturnStorageAuditBatchResolveItem]
    resolve_status: Optional[str] = "RESOLVED"  # RESOLVED, IGNORED, UNRESOLVED
    resolution_type: Optional[str] = None
    operator: Optional[str] = "admin"
    remark: Optional[str] = None


@router.get("/mabang-return-storage-audit/list")
def list_mabang_return_storage_audit(
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    date_type: Optional[str] = "create_date",
    order_no: Optional[str] = None,
    stock_sku: Optional[str] = None,
    warehouse_name: Optional[str] = None,
    anomaly_type: Optional[str] = "ANOMALY_ONLY",
    resolve_status: Optional[str] = "ALL",
    return_order_status: Optional[str] = None,
    return_goods_status: Optional[str] = None,
    page: int = 1,
    page_size: int = 50,
    force_refresh: bool = False,
    db: Session = Depends(get_db)
):
    """
    马帮退货订单收货标识 vs 商品出入库流水 (区分良品/不良品仓维度) 专属核对列表
    """
    from services.mabang_return_reconcile_service import MabangReturnReconcileService
    svc = MabangReturnReconcileService(db=db)
    result = svc.audit_return_vs_storage_logs(
        start_date=start_date,
        end_date=end_date,
        date_type=date_type or "create_date",
        order_no=order_no,
        stock_sku=stock_sku,
        warehouse_name=warehouse_name,
        anomaly_type=anomaly_type or "ANOMALY_ONLY",
        resolve_status_filter=resolve_status or "ALL",
        return_order_status=return_order_status,
        return_goods_status=return_goods_status,
        page=page,
        page_size=page_size,
        is_export=False,
        force_refresh=force_refresh
    )
    return result


@router.get("/mabang-return-storage-audit/export")
def export_mabang_return_storage_audit_csv(
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    date_type: Optional[str] = "create_date",
    order_no: Optional[str] = None,
    stock_sku: Optional[str] = None,
    warehouse_name: Optional[str] = None,
    anomaly_type: Optional[str] = "ANOMALY_ONLY",
    resolve_status: Optional[str] = "ALL",
    return_order_status: Optional[str] = None,
    return_goods_status: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """
    导出马帮退货单与出入库流水核对明细 CSV (UTF-8 with BOM 兼容 Excel 打开无乱码)
    """
    from services.mabang_return_reconcile_service import MabangReturnReconcileService
    svc = MabangReturnReconcileService(db=db)
    res = svc.audit_return_vs_storage_logs(
        start_date=start_date,
        end_date=end_date,
        date_type=date_type or "create_date",
        order_no=order_no,
        stock_sku=stock_sku,
        warehouse_name=warehouse_name,
        anomaly_type=anomaly_type or "ANOMALY_ONLY",
        resolve_status_filter=resolve_status or "ALL",
        return_order_status=return_order_status,
        return_goods_status=return_goods_status,
        is_export=True
    )
    items = res.get("items", [])

    output = io.StringIO()
    output.write('\ufeff')
    writer = csv.writer(output)

    RESOLVE_CN = {
        "UNRESOLVED": "未处理",
        "RESOLVED": "已处理/已核减",
        "IGNORED": "已确认忽略"
    }

    writer.writerow([
        "退货单号", "退款单号", "平台订单号", "店铺名称",
        "退货状态", "退回状态",
        "商品SKU", "商品名称",
        "申请退货数", "退货单标识收货数", "退货单计划仓库",
        "出入库流水总入库数", "良品仓流水入库数", "不良品仓流水入库数", "出入库流水仓库",
        "核对差异分类", "差异详细说明",
        "处理标记状态", "处理动作类型", "核减调整件数", "操作人", "处理标记时间", "处理说明凭证",
        "退货单创建时间", "退货单更新时间", "流水最新入库时间"
    ])

    DIFF_CN = {
        "ZERO_RECEIVED_BUT_STORAGE": "未标收货但流水已入库",
        "STORAGE_GT_RETURN": "流水多于退货单标识",
        "WAREHOUSE_MISMATCH": "良次品仓错位",
        "RETURN_GT_STORAGE": "退货单已标收货但流水缺失/少入",
        "QTY_MISMATCH": "数量不一致",
        "MATCH": "完全一致"
    }

    for it in items:
        diff_label = DIFF_CN.get(it.get("diff_type"), it.get("diff_type") or "")
        res_st_text = RESOLVE_CN.get(it.get("resolve_status"), it.get("resolve_status") or "未处理")
        writer.writerow([
            f"\t{it.get('return_order_id') or ''}",
            f"\t{it.get('refunds_order_id') or ''}",
            f"\t{it.get('platform_order_id') or ''}",
            it.get("shop_name") or "",
            it.get("return_order_status_cn") or it.get("return_order_status") or "",
            it.get("return_goods_status_cn") or it.get("return_goods_status") or "",
            f"\t{it.get('stock_sku') or ''}",
            it.get("stock_name") or "",
            it.get("return_qty") or 0,
            it.get("received_qty") or 0,
            it.get("return_warehouse") or "",
            it.get("total_log_qty") or 0,
            it.get("good_qty") or 0,
            it.get("reject_qty") or 0,
            it.get("storage_warehouses_str") or "",
            diff_label,
            it.get("diff_desc") or "",
            res_st_text,
            it.get("resolution_type") or "",
            it.get("resolved_qty", 0),
            it.get("resolve_operator") or "",
            it.get("resolved_at") or "",
            it.get("resolve_remark") or "",
            it.get("create_date") or "",
            it.get("update_time") or "",
            it.get("storage_latest_time") or ""
        ])

    csv_data = output.getvalue()
    filename = f"mabang_return_storage_diffs_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    return StreamingResponse(
        io.BytesIO(csv_data.encode('utf-8-sig')),
        media_type="text/csv",
        headers={
            "Content-Disposition": f"attachment; filename={filename}",
            "Access-Control-Expose-Headers": "Content-Disposition"
        }
    )


@router.get("/mabang-return-storage-audit/resolution-logs")
def get_mabang_return_storage_audit_resolution_logs(
    return_order_id: str,
    stock_sku: str,
    db: Session = Depends(get_db)
):
    """
    查询马帮退货单与流水差异核对指定单号与SKU的多次历史操作审计流水 (Timeline Log)
    """
    from services.mabang_return_reconcile_service import MabangReturnReconcileService
    svc = MabangReturnReconcileService(db=db)
    return svc.get_audit_resolution_logs(
        return_order_id=return_order_id,
        stock_sku=stock_sku
    )


@router.post("/mabang-return-storage-audit/resolve")
def resolve_mabang_return_storage_audit_record(
    req: MabangReturnStorageAuditResolveRequest,
    db: Session = Depends(get_db)
):
    """
    单条标记或修改马帮退货单与流水差异排查状态 (RESOLVED/IGNORED/UNRESOLVED)
    """
    from services.mabang_return_reconcile_service import MabangReturnReconcileService
    svc = MabangReturnReconcileService(db=db)
    try:
        res = svc.resolve_audit_difference(
            return_order_id=req.return_order_id,
            stock_sku=req.stock_sku,
            resolve_status=req.resolve_status or "RESOLVED",
            resolution_type=req.resolution_type,
            resolved_qty=req.resolved_qty or 0,
            operator=req.operator or "admin",
            remark=req.remark
        )
        return res
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.post("/mabang-return-storage-audit/batch-resolve")
def batch_resolve_mabang_return_storage_audit_records(
    req: MabangReturnStorageAuditBatchResolveRequest,
    db: Session = Depends(get_db)
):
    """
    批量标记马帮退货单与流水差异排查状态 (批量标记已处理/批量忽略/批量恢复未处理)
    """
    from services.mabang_return_reconcile_service import MabangReturnReconcileService
    svc = MabangReturnReconcileService(db=db)
    try:
        items_payload = [item.dict() for item in req.items]
        res = svc.batch_resolve_audit_differences(
            items=items_payload,
            resolve_status=req.resolve_status or "RESOLVED",
            resolution_type=req.resolution_type,
            operator=req.operator or "admin",
            remark=req.remark
        )
        return res
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))



@router.post("/mabang/fba-shipments/sync")
def trigger_sync_mabang_fba_shipments(
    req: MabangFbaShipmentSyncRequest,
    db: Session = Depends(get_db)
):
    """手动触发马帮FBA货件(调拨发货列表)同步入库"""
    service = SyncService(db)
    mod_start = req.time_last_modified_start or req.modified_time_start
    mod_end = req.time_last_modified_end or req.modified_time_end
    res = service.sync_mabang_fba_shipments(
        status=req.status if req.status is not None else "",
        shipment_ids=req.shipment_ids,
        batch_noes=req.batch_noes,
        create_time_start=req.create_time_start,
        create_time_end=req.create_time_end,
        time_last_modified_start=mod_start,
        time_last_modified_end=mod_end,
        max_pages=req.max_pages or 100
    )
    sync_data = {
        **(res if isinstance(res, dict) else {}),
        "total_fetched": res.get("total_shipments_fetched", 0) if isinstance(res, dict) else 0,
        "saved_shipments": res.get("total_shipments_saved", 0) if isinstance(res, dict) else 0,
        "saved_items": res.get("total_items_saved", 0) if isinstance(res, dict) else 0
    }
    return {
        "status": "success",
        "success": True,
        "message": "马帮FBA货件同步完成",
        "data": sync_data,
        "result": res
    }


# ==================== 马帮商品出入库流水 (warehouse-get-storage-log-data) ====================

CTYPE_MAP = {
    "1": "入库",
    "2": "出库",
    "3": "调拨",
    "4": "盘点"
}

PTYPE_MAP = {
    "0": "excel库存初始值导入/取消关联海外仓/库存合并/仓库停用",
    "1": "手工入库",
    "2": "手工出库",
    "3": "同库调拨",
    "4": "盘点",
    "5": "FBA调拨发货",
    "7": "采购入库",
    "8": "分仓调拨出库",
    "9": "分仓调拨入库",
    "10": "加工商品入库",
    "11": "加工原材料出库",
    "16": "订单退货入库",
    "17": "手工还原加工商品出库",
    "18": "手工还原原材料入库",
    "19": "还原未使用原材料入库",
    "27": "分仓调拨作废入库",
    "28": "海外仓出入库",
    "29": "海外仓出库",
    "30": "采购单退货出库",
    "31": "销售订单出库",
    "32": "重发销售订单出库",
    "50": "FBA调拨发货作废入库",
    "51": "快速调整库存",
    "52": "FBA发货单出库",
    "54": "分仓调拨标记已签收入库",
    "55": "WMS盘点",
    "56": "WMS手工出库",
    "57": "WMS退货入库",
    "58": "WMS手工入库",
    "59": "WMS快速调拨",
    "61": "平台仓调拨出库",
    "62": "平台仓调拨入库",
    "71": "海外仓取消授权清空库存",
    "73": "不良品出库",
    "100": "TMEU退货包裹入库",
    "101": "修改sku的仓位",
}

class MabangStorageLogSyncRequest(BaseModel):
    sync_type: Optional[str] = None          # "incremental", "historical", "window"
    mode: Optional[str] = None               # 兼容前端传入的 mode 字段
    start_date: Optional[str] = None         # 历史开始日期，如 2024-01-01
    end_date: Optional[str] = None           # 历史结束日期
    chunk_days: Optional[int] = 5            # 切片天数 (<= 6)
    update_time_start: Optional[str] = None  # 单窗口开始时间
    update_time_end: Optional[str] = None    # 单窗口结束时间
    code: Optional[str] = None               # 单据号
    stock_sku: Optional[str] = None          # SKU
    warehouse_id: Optional[str] = None       # 仓库ID
    safety_buffer_seconds: Optional[int] = 1800 # 增量安全缓冲秒数(默认30分钟)
    update_watermark: Optional[bool] = False # 单窗口是否自动推进高水位线

def _build_mabang_storage_logs_query(
    db: Session,
    keyword: Optional[str] = None,
    storage_id: Optional[str] = None,
    code: Optional[str] = None,
    order_bill_no: Optional[str] = None,
    stock_sku: Optional[str] = None,
    stock_name: Optional[str] = None,
    warehouse_id: Optional[str] = None,
    warehouse_name: Optional[str] = None,
    warehouses: Optional[List[str]] = None,
    ctype: Optional[str] = None,
    ptype: Optional[str] = None,
    ptypes: Optional[List[str]] = None,
    time_created_start: Optional[str] = None,
    time_created_end: Optional[str] = None
):
    q = db.query(MabangStorageLog)

    if storage_id and str(storage_id).strip():
        q = q.filter(MabangStorageLog.storage_id == str(storage_id).strip())

    # 业务单号：支持多单号批量精准查询(IN)与单单号前缀匹配
    if code and str(code).strip():
        raw_codes = [c.strip() for c in re.split(r'[\r\n,;\s]+', str(code).strip()) if c.strip()]
        if len(raw_codes) > 1:
            q = q.filter(MabangStorageLog.code.in_(raw_codes))
        elif len(raw_codes) == 1:
            single_code = raw_codes[0]
            if len(single_code) >= 6:
                q = q.filter((MabangStorageLog.code == single_code) | (MabangStorageLog.code.like(f"{single_code}%")))
            else:
                q = q.filter(MabangStorageLog.code.like(f"%{single_code}%"))

    # 来源单据号：支持批量精准匹配与前缀匹配
    if order_bill_no and str(order_bill_no).strip():
        raw_bills = [b.strip() for b in re.split(r'[\r\n,;\s]+', str(order_bill_no).strip()) if b.strip()]
        if len(raw_bills) > 1:
            q = q.filter(MabangStorageLog.order_bill_no.in_(raw_bills))
        elif len(raw_bills) == 1:
            single_bill = raw_bills[0]
            if len(single_bill) >= 6:
                q = q.filter((MabangStorageLog.order_bill_no == single_bill) | (MabangStorageLog.order_bill_no.like(f"{single_bill}%")))
            else:
                q = q.filter(MabangStorageLog.order_bill_no.like(f"%{single_bill}%"))

    if stock_sku and str(stock_sku).strip():
        raw_skus = [s.strip() for s in re.split(r'[\r\n,;\s]+', str(stock_sku).strip()) if s.strip()]
        if len(raw_skus) > 1:
            q = q.filter(MabangStorageLog.stock_sku.in_(raw_skus))
        elif len(raw_skus) == 1:
            single_sku = raw_skus[0]
            if len(single_sku) >= 4:
                q = q.filter((MabangStorageLog.stock_sku == single_sku) | (MabangStorageLog.stock_sku.like(f"{single_sku}%")))
            else:
                q = q.filter(MabangStorageLog.stock_sku.like(f"%{single_sku}%"))

    if stock_name and str(stock_name).strip():
        q = q.filter(MabangStorageLog.stock_name.like(f"%{str(stock_name).strip()}%"))

    # 仓库多选 (支持仓库ID或编码多选)
    selected_whs = []
    if warehouses:
        for w in warehouses:
            if not w:
                continue
            for part in str(w).split(","):
                part_clean = part.strip()
                if part_clean and part_clean not in selected_whs:
                    selected_whs.append(part_clean)
    if warehouse_id and str(warehouse_id).strip():
        for part in str(warehouse_id).split(","):
            part_clean = part.strip()
            if part_clean and part_clean not in selected_whs:
                selected_whs.append(part_clean)

    if selected_whs:
        # 尝试从主档中扩充可能关联的仓库ID/编码/名称别名，确保无论流水存的是哪个标识都能命中
        try:
            wh_records = db.query(
                MabangWarehouseMaster.warehouse_id,
                MabangWarehouseMaster.code,
                MabangWarehouseMaster.name
            ).filter(or_(
                MabangWarehouseMaster.warehouse_id.in_(selected_whs),
                MabangWarehouseMaster.code.in_(selected_whs),
                MabangWarehouseMaster.name.in_(selected_whs)
            )).all()
            for r in wh_records:
                for val in (r[0], r[1], r[2]):
                    val_s = str(val or "").strip()
                    if val_s and val_s not in selected_whs:
                        selected_whs.append(val_s)
        except Exception as e:
            logger.warning(f"扩充仓库别名查询失败: {e}")

        if len(selected_whs) == 1:
            single_wh = selected_whs[0]
            q = q.filter(or_(
                MabangStorageLog.warehouse_id == single_wh,
                MabangStorageLog.warehouse_code == single_wh,
                MabangStorageLog.warehouse_name == single_wh
            ))
        else:
            q = q.filter(or_(
                MabangStorageLog.warehouse_id.in_(selected_whs),
                MabangStorageLog.warehouse_code.in_(selected_whs),
                MabangStorageLog.warehouse_name.in_(selected_whs)
            ))

    # 仓库名称/编码模糊搜索
    if warehouse_name and str(warehouse_name).strip():
        wh_kw = f"%{str(warehouse_name).strip()}%"
        q = q.filter(or_(
            MabangStorageLog.warehouse_name.like(wh_kw),
            MabangStorageLog.warehouse_code.like(wh_kw)
        ))

    if ctype and str(ctype).strip():
        q = q.filter(MabangStorageLog.ctype == str(ctype).strip())

    # 流水类型多选与单选
    selected_ptypes = []
    if ptypes:
        for pt in ptypes:
            if not pt:
                continue
            for part in str(pt).split(","):
                part_clean = part.strip()
                if part_clean and part_clean not in selected_ptypes:
                    selected_ptypes.append(part_clean)
    if ptype and str(ptype).strip():
        for part in str(ptype).split(","):
            part_clean = part.strip()
            if part_clean and part_clean not in selected_ptypes:
                selected_ptypes.append(part_clean)

    if selected_ptypes:
        if len(selected_ptypes) == 1:
            q = q.filter(MabangStorageLog.ptype == selected_ptypes[0])
        else:
            q = q.filter(MabangStorageLog.ptype.in_(selected_ptypes))

    if time_created_start and str(time_created_start).strip():
        q = q.filter(MabangStorageLog.time_created >= str(time_created_start).strip())

    if time_created_end and str(time_created_end).strip():
        end_val = str(time_created_end).strip()
        q = q.filter(MabangStorageLog.time_created <= (f"{end_val} 23:59:59" if len(end_val) <= 10 else end_val))

    if keyword and str(keyword).strip():
        kw = str(keyword).strip()
        kw_like = f"%{kw}%"
        q = q.filter(or_(
            MabangStorageLog.storage_id == kw,
            MabangStorageLog.code == kw,
            MabangStorageLog.order_bill_no == kw,
            MabangStorageLog.stock_sku == kw,
            MabangStorageLog.stock_sku.like(f"{kw}%"),
            MabangStorageLog.stock_name.like(kw_like),
            MabangStorageLog.warehouse_name.like(kw_like),
            MabangStorageLog.warehouse_code.like(kw_like),
            MabangStorageLog.grid_code.like(kw_like),
            MabangStorageLog.oper_name.like(kw_like),
            MabangStorageLog.remark.like(kw_like)
        ))

    return q


_STORAGE_LOG_META_CACHE = {"data": None, "timestamp": 0}
_STORAGE_LOG_SYNC_STATUS_CACHE = {"data": None, "timestamp": 0}


@router.get("/mabang/storage-logs/meta")
def get_mabang_storage_logs_meta(db: Session = Depends(get_db)):
    """获取出入库流水元数据：实际存在仓库列表、流水类型分组统计及枚举字典 (带内存缓存，避免重复全表扫描)"""
    import time
    now = time.time()
    if _STORAGE_LOG_META_CACHE["data"] and (now - _STORAGE_LOG_META_CACHE["timestamp"] < 300):
        return _STORAGE_LOG_META_CACHE["data"]

    from sqlalchemy import func, or_
    
    # 优先从仓库主档秒级读取仓库列表
    warehouses = []
    seen = set()
    try:
        from models.entities import MabangWarehouseMaster
        wh_masters = db.query(MabangWarehouseMaster.warehouse_id, MabangWarehouseMaster.code, MabangWarehouseMaster.name).all()
        for wm in wh_masters:
            wid = str(wm[0] or "").strip()
            wcode = str(wm[1] or "").strip()
            wname = str(wm[2] or "").strip()
            key = (wid, wcode, wname)
            if key not in seen and (wid or wcode or wname):
                seen.add(key)
                name_label = wname or wcode or wid
                sub_label = f" ({wcode})" if wcode and wname and wcode != wname else ""
                warehouses.append({
                    "warehouse_id": wid,
                    "warehouse_code": wcode,
                    "warehouse_name": wname,
                    "label": f"{name_label}{sub_label}",
                    "count": 0
                })
    except Exception as e:
        logger.warning(f"从仓库主档读取仓库元数据失败: {e}")

    # 补充在出入库流水中实际存在但未录入主档的已知仓库
    known_storage_log_warehouses = [
        ('1067182', 'C0000000696', 'MY+SG+ID+TH-京东FOP'),
        ('1100942', '印尼寄售仓', '印尼寄售仓'),
        ('1089371', 'USWE', '美西仓库-易可达的代发仓'),
        ('1065819', '10237', '马来海外仓-来虾赞马来海外仓（18750650083）'),
    ]
    for wid, wcode, wname in known_storage_log_warehouses:
        key = (wid, wcode, wname)
        if key not in seen and (wid or wcode or wname):
            seen.add(key)
            name_label = wname or wcode or wid
            sub_label = f" ({wcode})" if wcode and wname and wcode != wname else ""
            warehouses.append({
                "warehouse_id": wid,
                "warehouse_code": wcode,
                "warehouse_name": wname,
                "label": f"{name_label}{sub_label}",
                "count": 0
            })

    # 按仓库名称排序便于用户查找
    warehouses.sort(key=lambda x: str(x.get("warehouse_name") or x.get("warehouse_code") or ""))

    resp = {
        "status": "success",
        "data": {
            "warehouses": warehouses,
            "ctype_map": CTYPE_MAP,
            "ptype_map": PTYPE_MAP
        }
    }
    _STORAGE_LOG_META_CACHE["data"] = resp
    _STORAGE_LOG_META_CACHE["timestamp"] = now
    return resp


@router.get("/mabang/storage-logs")
def list_mabang_storage_logs(
    keyword: Optional[str] = None,
    storage_id: Optional[str] = None,
    code: Optional[str] = None,
    order_bill_no: Optional[str] = None,
    stock_sku: Optional[str] = None,
    stock_name: Optional[str] = None,
    warehouse_id: Optional[str] = None,
    warehouse_name: Optional[str] = None,
    warehouses: Optional[List[str]] = Query(None),
    ctype: Optional[str] = None,
    ptype: Optional[str] = None,
    ptypes: Optional[List[str]] = Query(None),
    time_created_start: Optional[str] = None,
    time_created_end: Optional[str] = None,
    page: int = 1,
    page_size: int = 20,
    db: Session = Depends(get_db)
):
    """分页多条件查询马帮商品出入库流水列表（高性能索引查询优化版）"""
    from sqlalchemy import func
    q = _build_mabang_storage_logs_query(
        db=db,
        keyword=keyword,
        storage_id=storage_id,
        code=code,
        order_bill_no=order_bill_no,
        stock_sku=stock_sku,
        stock_name=stock_name,
        warehouse_id=warehouse_id,
        warehouse_name=warehouse_name,
        warehouses=warehouses,
        ctype=ctype,
        ptype=ptype,
        ptypes=ptypes,
        time_created_start=time_created_start,
        time_created_end=time_created_end
    )

    # 极速 count: 避免 SQLAlchemy 生成外层 SELECT count(*) FROM (SELECT ... ORDER BY ...) 嵌套扫描
    total = q.with_entities(func.count(MabangStorageLog.id)).order_by(None).scalar() or 0
    offset = max(0, (page - 1) * page_size)
    rows = q.order_by(
        MabangStorageLog.time_created.desc(),
        MabangStorageLog.id.desc()
    ).offset(offset).limit(page_size).all()

    data_list = []
    for r in rows:
        data_list.append({
            "id": r.id,
            "storageId": r.storage_id,
            "storage_id": r.storage_id,
            "stockId": r.stock_id or "",
            "stock_id": r.stock_id or "",
            "stockSku": r.stock_sku or "",
            "stock_sku": r.stock_sku or "",
            "stockName": r.stock_name or "",
            "stock_name": r.stock_name or "",
            "code": r.code or "",
            "orderBillNo": r.order_bill_no or "",
            "order_bill_no": r.order_bill_no or "",
            "warehouseId": r.warehouse_id or "",
            "warehouse_id": r.warehouse_id or "",
            "warehouseCode": r.warehouse_code or "",
            "warehouse_code": r.warehouse_code or "",
            "warehouseName": r.warehouse_name or "",
            "warehouse_name": r.warehouse_name or "",
            "gridCode": r.grid_code or "",
            "grid_code": r.grid_code or "",
            "ctype": r.ctype or "",
            "ctypeDesc": CTYPE_MAP.get(str(r.ctype), str(r.ctype or "-")),
            "ctype_desc": CTYPE_MAP.get(str(r.ctype), str(r.ctype or "-")),
            "ptype": r.ptype or "",
            "ptypeDesc": PTYPE_MAP.get(str(r.ptype), str(r.ptype or "-")),
            "ptype_desc": PTYPE_MAP.get(str(r.ptype), str(r.ptype or "-")),
            "quantity": float(r.quantity) if r.quantity is not None else 0.0,
            "quantityBefore": float(r.quantity_before) if r.quantity_before is not None else None,
            "quantity_before": float(r.quantity_before) if r.quantity_before is not None else None,
            "inventory": float(r.inventory) if r.inventory is not None else None,
            "price": float(r.price) if r.price is not None else 0.0,
            "salesPrice": float(r.sales_price) if r.sales_price is not None else 0.0,
            "sales_price": float(r.sales_price) if r.sales_price is not None else 0.0,
            "priceSum": float(r.price_sum) if r.price_sum is not None else 0.0,
            "price_sum": float(r.price_sum) if r.price_sum is not None else 0.0,
            "unitFreight": float(r.unit_freight) if r.unit_freight is not None else 0.0,
            "unitTax": float(r.unit_tax) if r.unit_tax is not None else 0.0,
            "unitDiscount": float(r.unit_discount) if r.unit_discount is not None else 0.0,
            "shopId": r.shop_id or "",
            "providerId": r.provider_id or "",
            "labelId": r.label_id or "",
            "operName": r.oper_name or "",
            "remark": r.remark or "",
            "timeCreated": r.time_created.strftime("%Y-%m-%d %H:%M:%S") if r.time_created else "",
            "time_created": r.time_created.strftime("%Y-%m-%d %H:%M:%S") if r.time_created else "",
            "syncTime": r.sync_time.strftime("%Y-%m-%d %H:%M:%S") if r.sync_time else "",
            "sync_time": r.sync_time.strftime("%Y-%m-%d %H:%M:%S") if r.sync_time else ""
        })

    return {
        "status": "success",
        "total": total,
        "page": page,
        "page_size": page_size,
        "items": data_list,
        "data": {
            "total": total,
            "page": page,
            "page_size": page_size,
            "items": data_list
        }
    }


@router.get("/mabang/storage-logs/{storage_id}/details")
def get_mabang_storage_log_detail(
    storage_id: str,
    db: Session = Depends(get_db)
):
    """查询单个马帮出入库流水详情及原始 JSON 报文"""
    log_item = db.query(MabangStorageLog).filter(
        MabangStorageLog.storage_id == storage_id
    ).first()
    if not log_item:
        raise HTTPException(status_code=404, detail=f"未找到对应的马帮出入库流水: {storage_id}")

    raw_json = None
    if log_item.raw_data:
        try:
            raw_json = json.loads(log_item.raw_data)
        except Exception:
            raw_json = log_item.raw_data

    item_dict = {
        "id": log_item.id,
        "storageId": log_item.storage_id,
        "storage_id": log_item.storage_id,
        "stockId": log_item.stock_id or "",
        "stock_id": log_item.stock_id or "",
        "stockSku": log_item.stock_sku or "",
        "stock_sku": log_item.stock_sku or "",
        "stockName": log_item.stock_name or "",
        "stock_name": log_item.stock_name or "",
        "code": log_item.code or "",
        "orderBillNo": log_item.order_bill_no or "",
        "order_bill_no": log_item.order_bill_no or "",
        "warehouseId": log_item.warehouse_id or "",
        "warehouse_id": log_item.warehouse_id or "",
        "warehouseCode": log_item.warehouse_code or "",
        "warehouse_code": log_item.warehouse_code or "",
        "warehouseName": log_item.warehouse_name or "",
        "warehouse_name": log_item.warehouse_name or "",
        "gridCode": log_item.grid_code or "",
        "grid_code": log_item.grid_code or "",
        "ctype": log_item.ctype or "",
        "ctypeDesc": CTYPE_MAP.get(str(log_item.ctype), str(log_item.ctype or "-")),
        "ctype_desc": CTYPE_MAP.get(str(log_item.ctype), str(log_item.ctype or "-")),
        "ptype": log_item.ptype or "",
        "ptypeDesc": PTYPE_MAP.get(str(log_item.ptype), str(log_item.ptype or "-")),
        "ptype_desc": PTYPE_MAP.get(str(log_item.ptype), str(log_item.ptype or "-")),
        "quantity": float(log_item.quantity) if log_item.quantity is not None else 0.0,
        "quantityBefore": float(log_item.quantity_before) if log_item.quantity_before is not None else None,
        "quantity_before": float(log_item.quantity_before) if log_item.quantity_before is not None else None,
        "inventory": float(log_item.inventory) if log_item.inventory is not None else None,
        "price": float(log_item.price) if log_item.price is not None else 0.0,
        "salesPrice": float(log_item.sales_price) if log_item.sales_price is not None else 0.0,
        "sales_price": float(log_item.sales_price) if log_item.sales_price is not None else 0.0,
        "priceSum": float(log_item.price_sum) if log_item.price_sum is not None else 0.0,
        "price_sum": float(log_item.price_sum) if log_item.price_sum is not None else 0.0,
        "unitFreight": float(log_item.unit_freight) if log_item.unit_freight is not None else 0.0,
        "unitTax": float(log_item.unit_tax) if log_item.unit_tax is not None else 0.0,
        "unitDiscount": float(log_item.unit_discount) if log_item.unit_discount is not None else 0.0,
        "shopId": log_item.shop_id or "",
        "providerId": log_item.provider_id or "",
        "labelId": log_item.label_id or "",
        "operName": log_item.oper_name or "",
        "remark": log_item.remark or "",
        "timeCreated": log_item.time_created.strftime("%Y-%m-%d %H:%M:%S") if log_item.time_created else "",
        "time_created": log_item.time_created.strftime("%Y-%m-%d %H:%M:%S") if log_item.time_created else "",
        "syncTime": log_item.sync_time.strftime("%Y-%m-%d %H:%M:%S") if log_item.sync_time else "",
        "sync_time": log_item.sync_time.strftime("%Y-%m-%d %H:%M:%S") if log_item.sync_time else ""
    }

    return {
        "status": "success",
        "data": {
            **item_dict,
            "log": item_dict,
            "raw_json": raw_json if isinstance(raw_json, (dict, list)) else None,
            "raw_data": log_item.raw_data or "",
            "rawData": raw_json
        }
    }


@router.get("/mabang/storage-logs/sync-status")
def get_mabang_storage_logs_sync_status(db: Session = Depends(get_db)):
    """获取马帮商品出入库流水的落库与同步水位线状态 (复合单SQL查询 + 30s内存缓存)"""
    import time
    now = time.time()
    if _STORAGE_LOG_SYNC_STATUS_CACHE["data"] and (now - _STORAGE_LOG_SYNC_STATUS_CACHE["timestamp"] < 30):
        return _STORAGE_LOG_SYNC_STATUS_CACHE["data"]

    from sqlalchemy import func
    # 采用一条复合聚合 SQL，极大降低全表扫面开销
    agg_res = db.query(
        func.count(MabangStorageLog.id),
        func.min(MabangStorageLog.time_created),
        func.max(MabangStorageLog.time_created),
        func.max(MabangStorageLog.sync_time)
    ).first()

    total = int(agg_res[0] if agg_res and agg_res[0] is not None else 0)
    min_time = agg_res[1] if agg_res else None
    max_time = agg_res[2] if agg_res else None
    latest_sync = agg_res[3] if agg_res else None

    # 从系统参数读取 watermark
    watermark_val = None
    try:
        from models.entities import SystemConfig
        sys_cfg = db.query(SystemConfig).filter(SystemConfig.config_key == "mabang_storage_logs_sync_watermark").first()
        if sys_cfg:
            watermark_val = sys_cfg.config_value
    except Exception:
        pass

    resp = {
        "status": "success",
        "data": {
            "total_count": total,
            "earliest_time": min_time.strftime("%Y-%m-%d %H:%M:%S") if min_time else None,
            "latest_time": max_time.strftime("%Y-%m-%d %H:%M:%S") if max_time else None,
            "watermark": watermark_val,
            "latest_sync_time": latest_sync.strftime("%Y-%m-%d %H:%M:%S") if latest_sync else None
        }
    }
    _STORAGE_LOG_SYNC_STATUS_CACHE["data"] = resp
    _STORAGE_LOG_SYNC_STATUS_CACHE["timestamp"] = now
    return resp


@router.post("/mabang/storage-logs/sync")
def trigger_sync_mabang_storage_logs(
    req: MabangStorageLogSyncRequest,
    db: Session = Depends(get_db)
):
    """手动触发马帮出入库流水同步 (支持按时间段分片历史补齐、增量高水位线同步与单窗口查询)"""
    service = SyncService(db)
    st = (req.sync_type or req.mode or "incremental").strip().lower()

    if st in ("historical", "history", "history_init"):
        start_date = req.start_date or "2024-01-01"
        end_date = req.end_date
        chunk_days = min(6, max(1, req.chunk_days or 5))
        res = service.sync_mabang_storage_logs_historical_sliced(
            start_date=start_date,
            end_date=end_date,
            chunk_days=chunk_days,
            code=req.code,
            stock_sku=req.stock_sku,
            warehouse_id=req.warehouse_id
        )
        msg = f"已完成历史出入库流水补齐 (起始: {start_date}, 结束: {res.get('final_end_date', end_date or 'now')})"
    elif st == "window" or (req.update_time_start and req.update_time_end):
        res = service.sync_mabang_storage_logs_window(
            update_time_start=req.update_time_start,
            update_time_end=req.update_time_end,
            code=req.code,
            stock_sku=req.stock_sku,
            warehouse_id=req.warehouse_id,
            update_watermark=bool(req.update_watermark)
        )
        msg = f"单窗口流水同步完成 ({req.update_time_start} ~ {req.update_time_end})"
    else:
        buf_secs = req.safety_buffer_seconds if req.safety_buffer_seconds is not None else 1800
        res = service.sync_mabang_storage_logs_incremental_watermark(
            safety_buffer_seconds=buf_secs,
            max_chunk_days=min(6, max(1, req.chunk_days or 5))
        )
        msg = "增量流水同步完成"

    _STORAGE_LOG_SYNC_STATUS_CACHE["data"] = None
    _STORAGE_LOG_SYNC_STATUS_CACHE["timestamp"] = 0

    return {
        "status": "success",
        "success": True,
        "message": msg,
        "data": res,
        "result": res
    }


@router.get("/mabang/storage-logs/export")
def export_mabang_storage_logs(
    keyword: Optional[str] = None,
    storage_id: Optional[str] = None,
    code: Optional[str] = None,
    order_bill_no: Optional[str] = None,
    stock_sku: Optional[str] = None,
    stock_name: Optional[str] = None,
    warehouse_id: Optional[str] = None,
    warehouse_name: Optional[str] = None,
    warehouses: Optional[List[str]] = Query(None),
    ctype: Optional[str] = None,
    ptype: Optional[str] = None,
    ptypes: Optional[List[str]] = Query(None),
    time_created_start: Optional[str] = None,
    time_created_end: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """导出马帮商品出入库流水为 CSV 文件 (UTF-8 BOM 兼容 Excel 打开防乱码)"""
    q = _build_mabang_storage_logs_query(
        db=db,
        keyword=keyword,
        storage_id=storage_id,
        code=code,
        order_bill_no=order_bill_no,
        stock_sku=stock_sku,
        stock_name=stock_name,
        warehouse_id=warehouse_id,
        warehouse_name=warehouse_name,
        warehouses=warehouses,
        ctype=ctype,
        ptype=ptype,
        ptypes=ptypes,
        time_created_start=time_created_start,
        time_created_end=time_created_end
    )

    rows = q.order_by(MabangStorageLog.time_created.desc(), MabangStorageLog.id.desc()).all()

    output = io.StringIO()
    output.write('\ufeff')
    writer = csv.writer(output)

    writer.writerow([
        "流水编号", "业务单号", "相关单号", "商品库存SKU", "商品名称",
        "仓库代码", "仓库名称", "储位编码", "变动大类", "流水类型",
        "变动数量", "变动前库存", "变动后结存", "成本单价", "销售单价", "总金额",
        "店铺ID", "操作人", "业务创建时间", "入库同步时间", "备注"
    ])

    for r in rows:
        writer.writerow([
            f"\t{r.storage_id}",
            f"\t{r.code or ''}",
            f"\t{r.order_bill_no or ''}",
            f"\t{r.stock_sku or ''}",
            r.stock_name or "",
            r.warehouse_code or "",
            r.warehouse_name or "",
            r.grid_code or "",
            CTYPE_MAP.get(str(r.ctype), str(r.ctype or "")),
            PTYPE_MAP.get(str(r.ptype), str(r.ptype or "")),
            float(r.quantity) if r.quantity is not None else 0,
            float(r.quantity_before) if r.quantity_before is not None else "",
            float(r.inventory) if r.inventory is not None else "",
            float(r.price) if r.price is not None else 0,
            float(r.sales_price) if r.sales_price is not None else 0,
            float(r.price_sum) if r.price_sum is not None else 0,
            r.shop_id or "",
            r.oper_name or "",
            r.time_created.strftime("%Y-%m-%d %H:%M:%S") if r.time_created else "",
            r.sync_time.strftime("%Y-%m-%d %H:%M:%S") if r.sync_time else "",
            (r.remark or "").replace("\n", " ")
        ])

    csv_data = output.getvalue()
    filename = f"mabang_storage_logs_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"

    return StreamingResponse(
        io.BytesIO(csv_data.encode('utf-8-sig')),
        media_type="text/csv",
        headers={
            "Content-Disposition": f"attachment; filename={filename}",
            "Access-Control-Expose-Headers": "Content-Disposition"
        }
    )


# ==================== 中通亚太退货订单（Excel 导入覆盖更新 + 目录定时扫描） ====================

class ZtoReturnScanDirRequest(BaseModel):
    watch_dir: Optional[str] = None
    force_reimport: bool = False


class ZtoReturnEnrichRequest(BaseModel):
    limit: int = 2000
    force_all: bool = False


class ZtoReturnWatchDirUpdateRequest(BaseModel):
    watch_dir: str = "data/zto_return_imports"


def _build_zto_return_orders_query(
    db: Session,
    keyword: Optional[str] = None,
    batch_codes: Optional[str] = None,
    shop_name: Optional[str] = None,
    platform: Optional[str] = None,
    site: Optional[str] = None,
    receive_warehouse_code: Optional[str] = None,
    order_status: Optional[str] = None,
    return_type: Optional[str] = None,
    has_diff: Optional[str] = None,
    is_enriched: Optional[int] = None,
    create_time_start: Optional[str] = None,
    create_time_end: Optional[str] = None,
    inbound_time_start: Optional[str] = None,
    inbound_time_end: Optional[str] = None,
):
    q = db.query(ZtoReturnOrder)

    if keyword and keyword.strip():
        kw = f"%{keyword.strip()}%"
        kw_item_subq = (
            db.query(ZtoReturnOrderItem.return_order_no)
            .filter(
                or_(
                    ZtoReturnOrderItem.customer_sku.like(kw),
                    ZtoReturnOrderItem.product_name.like(kw),
                )
            )
            .distinct()
        )
        q = q.filter(
            or_(
                ZtoReturnOrder.return_order_no.like(kw),
                ZtoReturnOrder.external_return_no.like(kw),
                ZtoReturnOrder.original_sale_order_no.like(kw),
                ZtoReturnOrder.shop_name.like(kw),
                ZtoReturnOrder.receive_warehouse_name.like(kw),
                ZtoReturnOrder.return_order_no.in_(kw_item_subq),
            )
        )

    if batch_codes and batch_codes.strip():
        import re as _re
        tokens = [t.strip() for t in _re.split(r"[\s,;，；\r\n]+", batch_codes.strip()) if t.strip()]
        if tokens:
            item_order_nos = [
                r[0] for r in db.query(ZtoReturnOrderItem.return_order_no)
                .filter(ZtoReturnOrderItem.customer_sku.in_(tokens))
                .distinct().all()
            ]
            conds = [
                ZtoReturnOrder.return_order_no.in_(tokens),
                ZtoReturnOrder.external_return_no.in_(tokens),
                ZtoReturnOrder.original_sale_order_no.in_(tokens),
                ZtoReturnOrder.platform_order_id.in_(tokens),
            ]
            if item_order_nos:
                conds.append(ZtoReturnOrder.return_order_no.in_(item_order_nos))
            q = q.filter(or_(*conds))

    if shop_name and shop_name.strip():
        q = q.filter(ZtoReturnOrder.shop_name.like(f"%{shop_name.strip()}%"))

    if platform and platform.strip():
        q = q.filter(ZtoReturnOrder.platform_code.like(f"%{platform.strip()}%"))

    if site and site.strip():
        q = q.filter(ZtoReturnOrder.site_code.like(f"%{site.strip()}%"))

    if receive_warehouse_code and receive_warehouse_code.strip():
        wh = receive_warehouse_code.strip()
        q = q.filter(
            or_(
                ZtoReturnOrder.receive_warehouse_code == wh,
                ZtoReturnOrder.receive_warehouse_name.like(f"%{wh}%"),
            )
        )

    if order_status is not None and str(order_status).strip() != "":
        st = str(order_status).strip()
        if st in ("10", "60", "-1", "0"):
            q = q.filter(ZtoReturnOrder.order_status == int(st))
        else:
            q = q.filter(ZtoReturnOrder.order_status_desc == st)

    if return_type is not None and str(return_type).strip() != "":
        rt = str(return_type).strip()
        if rt in ("1", "2", "9"):
            q = q.filter(ZtoReturnOrder.return_type == int(rt))
        else:
            q = q.filter(ZtoReturnOrder.return_type_desc.like(f"%{rt}%"))

    if has_diff is not None and str(has_diff).strip() != "":
        hd = str(has_diff).strip()
        if hd == "1":
            q = q.filter(ZtoReturnOrder.total_diff_quantity != 0)
        elif hd == "0":
            q = q.filter(ZtoReturnOrder.total_diff_quantity == 0)

    if is_enriched is not None:
        q = q.filter(ZtoReturnOrder.order_enrich_status == int(is_enriched))

    if create_time_start and create_time_start.strip():
        s = create_time_start.strip()
        if len(s) == 10:
            s += " 00:00:00"
        q = q.filter(ZtoReturnOrder.created_at >= s)

    if create_time_end and create_time_end.strip():
        e = create_time_end.strip()
        if len(e) == 10:
            e += " 23:59:59"
        q = q.filter(ZtoReturnOrder.created_at <= e)

    if inbound_time_start and inbound_time_start.strip():
        s = inbound_time_start.strip()
        if len(s) == 10:
            s += " 00:00:00"
        q = q.filter(ZtoReturnOrder.inbound_time >= s)

    if inbound_time_end and inbound_time_end.strip():
        e = inbound_time_end.strip()
        if len(e) == 10:
            e += " 23:59:59"
        q = q.filter(ZtoReturnOrder.inbound_time <= e)

    return q


@router.get("/zto/return-orders")
def list_zto_return_orders(
    keyword: Optional[str] = None,
    batch_codes: Optional[str] = None,
    shop_name: Optional[str] = None,
    platform: Optional[str] = None,
    site: Optional[str] = None,
    receive_warehouse_code: Optional[str] = None,
    order_status: Optional[str] = None,
    return_type: Optional[str] = None,
    has_diff: Optional[str] = None,
    is_enriched: Optional[int] = None,
    create_time_start: Optional[str] = None,
    create_time_end: Optional[str] = None,
    inbound_time_start: Optional[str] = None,
    inbound_time_end: Optional[str] = None,
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=500),
    db: Session = Depends(get_db)
):
    """分页查询中通亚太退货订单列表及统计摘要"""
    q = _build_zto_return_orders_query(
        db=db,
        keyword=keyword,
        batch_codes=batch_codes,
        shop_name=shop_name,
        platform=platform,
        site=site,
        receive_warehouse_code=receive_warehouse_code,
        order_status=order_status,
        return_type=return_type,
        has_diff=has_diff,
        is_enriched=is_enriched,
        create_time_start=create_time_start,
        create_time_end=create_time_end,
        inbound_time_start=inbound_time_start,
        inbound_time_end=inbound_time_end,
    )

    total = q.count()
    pending_inbound_count = q.filter(ZtoReturnOrder.order_status == 10).count()
    inbound_done_count = q.filter(ZtoReturnOrder.order_status == 60).count()
    diff_order_count = q.filter(ZtoReturnOrder.total_diff_quantity != 0).count()
    enriched_order_count = q.filter(ZtoReturnOrder.order_enrich_status == 1).count()

    rows = (
        q.order_by(ZtoReturnOrder.created_at.desc(), ZtoReturnOrder.id.desc())
        .offset((page - 1) * page_size)
        .limit(page_size)
        .all()
    )

    order_nos = [r.return_order_no for r in rows if r.return_order_no]
    order_map = {r.return_order_no: r for r in rows if r.return_order_no}
    items_by_order: Dict[str, List[Dict[str, Any]]] = {}
    if order_nos:
        item_rows = (
            db.query(ZtoReturnOrderItem)
            .filter(ZtoReturnOrderItem.return_order_no.in_(order_nos))
            .order_by(ZtoReturnOrderItem.id.asc())
            .all()
        )
        for it in item_rows:
            parent_ord = order_map.get(it.return_order_no)
            items_by_order.setdefault(it.return_order_no, []).append({
                "id": it.id,
                "customer_sku": it.customer_sku or "",
                "product_name": it.product_name or "",
                "plan_quantity": it.plan_quantity or 0,
                "actual_quantity": it.actual_quantity or 0,
                "diff_quantity": it.diff_quantity or 0,
                "order_status": (parent_ord.order_status_desc if parent_ord else "") or "",
                "inbound_time": parent_ord.inbound_time.strftime("%Y-%m-%d %H:%M:%S") if (parent_ord and parent_ord.inbound_time) else "",
            })

    data_list = []
    for r in rows:
        ord_items = items_by_order.get(r.return_order_no, [])
        sku_sum_str = ", ".join(
            f"{it['customer_sku']}*{it['plan_quantity']}/{it['actual_quantity']}" for it in ord_items
        )
        data_list.append({
            "id": r.id,
            "return_order_no": r.return_order_no or "",
            "external_return_no": r.external_return_no or "",
            "original_sale_order_no": r.original_sale_order_no or "",
            "owner_code": r.owner_name or r.owner_code or "usmile",
            "return_type": r.return_type_desc or "",
            "return_type_code": r.return_type,
            "receive_warehouse_code": r.receive_warehouse_code or "",
            "receive_warehouse_name": r.receive_warehouse_name or "",
            "order_status": r.order_status_desc or "",
            "order_status_code": r.order_status,
            "shop_id": "",
            "shop_name": r.shop_name or "",
            "platform": r.platform_code or "",
            "site": r.site_code or "",
            "is_enriched": 1 if r.order_enrich_status == 1 else 0,
            "sku_count": r.total_sku_count or len(ord_items),
            "total_plan_qty": r.total_plan_quantity or 0,
            "total_actual_qty": r.total_actual_quantity or 0,
            "total_diff_qty": r.total_diff_quantity or 0,
            "sku_summary": sku_sum_str,
            "created_at": r.created_at.strftime("%Y-%m-%d %H:%M:%S") if r.created_at else "",
            "inbound_time": r.inbound_time.strftime("%Y-%m-%d %H:%M:%S") if r.inbound_time else "",
            "source_file_name": r.source_file_name or "",
            "sync_time": r.sync_time.strftime("%Y-%m-%d %H:%M:%S") if r.sync_time else "",
            "items": ord_items,
        })

    return {
        "total": total,
        "page": page,
        "page_size": page_size,
        "summary": {
            "total_orders": total,
            "pending_inbound_count": pending_inbound_count,
            "inbound_done_count": inbound_done_count,
            "diff_order_count": diff_order_count,
            "enriched_order_count": enriched_order_count,
        },
        "items": data_list,
    }


@router.get("/zto/return-orders/import-logs")
def get_zto_return_import_logs(
    limit: int = Query(30, ge=1, le=200),
    db: Session = Depends(get_db)
):
    """查询中通亚太退货单 Excel 监控目录状态与最近导入历史流水"""
    import os
    import hashlib
    from config.settings import settings, resolve_zto_return_watch_dir

    zto_cfg = getattr(settings, "zto_ap", None)
    configured_watch_dir = (getattr(zto_cfg, "return_excel_watch_dir", None) or "data/zto_return_imports").strip()
    env_override = (os.environ.get("ZTO_RETURN_EXCEL_WATCH_DIR") or "").strip() or None
    watch_dir = resolve_zto_return_watch_dir()
    os.makedirs(watch_dir, exist_ok=True)
    os_platform = "Windows" if os.name == "nt" else "Linux"

    logs = (
        db.query(ZtoReturnImportLog)
        .order_by(ZtoReturnImportLog.id.desc())
        .limit(limit)
        .all()
    )

    imported_hashes = {
        r[0] for r in db.query(ZtoReturnImportLog.file_hash)
        .filter(ZtoReturnImportLog.status == "SUCCESS", ZtoReturnImportLog.file_hash.isnot(None))
        .all()
    }

    dir_files = []
    try:
        for fname in sorted(os.listdir(watch_dir), reverse=True):
            if fname.startswith("~$") or not fname.lower().endswith(".xlsx"):
                continue
            fpath = os.path.join(watch_dir, fname)
            if not os.path.isfile(fpath):
                continue
            stat = os.stat(fpath)
            fhash = ""
            try:
                with open(fpath, "rb") as f:
                    fhash = hashlib.sha256(f.read()).hexdigest()
            except Exception:
                pass
            dir_files.append({
                "file_name": fname,
                "file_path": fpath,
                "file_size": stat.st_size,
                "modified_time": datetime.fromtimestamp(stat.st_mtime).strftime("%Y-%m-%d %H:%M:%S"),
                "file_hash": fhash,
                "already_imported": fhash in imported_hashes if fhash else False,
            })
    except Exception:
        pass

    sched_cfg = getattr(settings.scheduler, "sync_zto_return_orders", None)

    return {
        "watch_dir": watch_dir,
        "configured_watch_dir": configured_watch_dir,
        "os_platform": os_platform,
        "env_override": env_override,
        "scheduler": {
            "enabled": sched_cfg.enabled if sched_cfg else True,
            "cron": sched_cfg.cron if sched_cfg else "*/15 * * * *",
        },
        "dir_files": dir_files,
        "logs": [
            {
                "id": lg.id,
                "batch_no": f"ZTO_IMP_{lg.id}",
                "file_name": lg.file_name,
                "file_path": lg.file_path or "",
                "file_hash": lg.file_hash or "",
                "file_size": lg.file_size or 0,
                "file_mtime": lg.import_time.strftime("%Y-%m-%d %H:%M:%S") if lg.import_time else "",
                "trigger_type": lg.trigger_type or "",
                "total_rows": lg.total_rows or 0,
                "total_orders": lg.order_count or 0,
                "inserted_orders": lg.inserted_orders or 0,
                "updated_orders": lg.updated_orders or 0,
                "total_items": lg.total_rows or 0,
                "status": lg.status or "",
                "message": lg.message or "",
                "import_time": lg.import_time.strftime("%Y-%m-%d %H:%M:%S") if lg.import_time else "",
            }
            for lg in logs
        ],
    }


@router.post("/zto/return-orders/watch-dir")
def update_zto_return_watch_dir(req: ZtoReturnWatchDirUpdateRequest):
    """自定义设置并持久化中通亚太退货单 Excel 监控目录（兼容 Windows / Linux 绝对路径及相对路径）"""
    import os
    from config.settings import settings, save_config, resolve_zto_return_watch_dir

    raw_dir = (req.watch_dir or "").strip()
    if not raw_dir:
        raw_dir = "data/zto_return_imports"

    os_platform = "Windows" if os.name == "nt" else "Linux"
    is_win_drive = len(raw_dir) >= 2 and raw_dir[0].isalpha() and raw_dir[1] == ":"
    is_unix_abs = raw_dir.startswith("/") and not raw_dir.startswith("//")

    if os.name != "nt" and is_win_drive:
        raise HTTPException(
            status_code=400,
            detail=f"当前运行环境为 Linux，不支持直接配置 Windows 盘符路径 ({raw_dir})，请填写 Linux 路径（如 /data/zto_return_imports）或跨平台相对路径（如 data/zto_return_imports）"
        )
    if os.name == "nt" and is_unix_abs:
        raise HTTPException(
            status_code=400,
            detail=f"当前运行环境为 Windows，不支持直接配置 Linux 根路径 ({raw_dir})，请填写 Windows 路径（如 D:\\data\\zto_return_imports）或跨平台相对路径（如 data/zto_return_imports）"
        )

    resolved_dir = resolve_zto_return_watch_dir(raw_dir)
    try:
        os.makedirs(resolved_dir, exist_ok=True)
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"无法创建或访问目录 ({resolved_dir}): {e}")

    settings.zto_ap.return_excel_watch_dir = raw_dir
    save_config(settings)

    env_override = (os.environ.get("ZTO_RETURN_EXCEL_WATCH_DIR") or "").strip() or None
    effective_dir = resolve_zto_return_watch_dir()

    return {
        "success": True,
        "configured_watch_dir": raw_dir,
        "watch_dir": effective_dir,
        "os_platform": os_platform,
        "env_override": env_override,
        "message": f"监控目录已保存并生效：{effective_dir}" + (
            f"（注意：当前存在环境变量 ZTO_RETURN_EXCEL_WATCH_DIR={env_override} 优先覆盖）" if env_override else ""
        ),
    }


@router.post("/zto/return-orders/import-excel")
async def upload_and_import_zto_return_excel(
    file: UploadFile = File(...),
    save_to_watch_dir: bool = Form(True),
    db: Session = Depends(get_db)
):
    """手动上传中通亚太《销售退仓单》Excel (.xlsx) 并执行按单号幂等覆盖更新"""
    if not file.filename or not file.filename.lower().endswith(".xlsx"):
        raise HTTPException(status_code=400, detail="请上传 .xlsx 格式的中通亚太《销售退仓单》Excel 文件")

    file_bytes = await file.read()
    if not file_bytes:
        raise HTTPException(status_code=400, detail="上传的 Excel 文件内容为空")

    service = SyncService(db)
    res = service.import_zto_return_orders_from_excel(
        file_bytes=file_bytes,
        file_name=file.filename,
        trigger_type="MANUAL_UPLOAD",
        save_to_watch_dir=save_to_watch_dir,
    )
    if not res.get("success"):
        raise HTTPException(status_code=400, detail=res.get("message", "导入失败"))

    return res


@router.post("/zto/return-orders/scan-dir")
def trigger_scan_zto_return_excel_dir(
    req: Optional[ZtoReturnScanDirRequest] = None,
    db: Session = Depends(get_db)
):
    """立即扫描本地监控目录下的中通亚太退货单 Excel 文件并自动导入更新"""
    service = SyncService(db)
    res = service.scan_and_import_zto_return_excel_dir(
        watch_dir=req.watch_dir if req else None,
        force_reimport=req.force_reimport if req else False,
        trigger_type="MANUAL_SCAN",
    )
    return res


@router.post("/zto/return-orders/enrich-mabang")
def trigger_enrich_zto_return_orders(
    req: Optional[ZtoReturnEnrichRequest] = None,
    db: Session = Depends(get_db)
):
    """手动触发中通亚太退货单关联马帮销售单补全店铺/平台/站点信息"""
    service = SyncService(db)
    res = service.enrich_zto_return_orders_from_mabang(
        limit=req.limit if req else 2000,
        force_all=req.force_all if req else False,
    )
    return res


# ==================== 元仓海外仓库存动态记录 (/api/openPlatform/stock/logs) ====================

YUANCANG_OPERATE_TYPE_MAP = {
    "1-10": "采购入库",
    "1-100": "特殊入库",
    "1-190": "头程预报入库",
    "1-20": "调拨入库",
    "1-210": "退件入库",
    "1-30": "盘点入库",
    "2-10": "销售订单出库",
    "2-140": "特殊出库",
    "2-190": "移仓出库",
    "2-20": "调拨出库",
    "2-30": "盘点出库",
    "2-60": "良转不良出库",
    "2-90": "不良出"
}

def _build_yuancang_stock_logs_query(
    db: Session,
    keyword: Optional[str] = None,
    warehouse_code: Optional[str] = None,
    warehouse_name: Optional[str] = None,
    warehouses: Optional[List[str]] = None,
    customer_sku: Optional[str] = None,
    sku: Optional[str] = None,
    operate_type_code: Optional[str] = None,
    operate_type_codes: Optional[List[str]] = None,
    operate_sn: Optional[str] = None,
    origin_order_sn: Optional[str] = None,
    operator: Optional[str] = None,
    operate_time_start: Optional[str] = None,
    operate_time_end: Optional[str] = None,
    is_bidirectional: Optional[bool] = False
):
    q = db.query(YuancangStockLog)

    # 1. 仓库筛选
    wh_filters = []
    if warehouses and isinstance(warehouses, (list, tuple, set)):
        clean_whs = [w.strip() for w in warehouses if w and isinstance(w, str) and w.strip()]
        if clean_whs:
            wh_conds = []
            for w in clean_whs:
                wh_conds.append(YuancangStockLog.warehouse_code == w)
                wh_conds.append(YuancangStockLog.warehouse_name == w)
            wh_filters.append(or_(*wh_conds))
    if warehouse_code and isinstance(warehouse_code, str) and warehouse_code.strip():
        wc = warehouse_code.strip()
        wh_filters.append(or_(
            YuancangStockLog.warehouse_code == wc,
            YuancangStockLog.warehouse_name.like(f"%{wc}%")
        ))
    if warehouse_name and isinstance(warehouse_name, str) and warehouse_name.strip():
        wh_filters.append(YuancangStockLog.warehouse_name.like(f"%{warehouse_name.strip()}%"))
    if wh_filters:
        q = q.filter(*wh_filters)

    # 2. 变动类型筛选
    type_conds = []
    if operate_type_codes and isinstance(operate_type_codes, (list, tuple, set)):
        clean_codes = [c.strip() for c in operate_type_codes if c and isinstance(c, str) and c.strip()]
        if clean_codes:
            type_conds.append(YuancangStockLog.operate_type_code.in_(clean_codes))
    if operate_type_code and isinstance(operate_type_code, str) and operate_type_code.strip():
        otc = operate_type_code.strip()
        type_conds.append(or_(
            YuancangStockLog.operate_type_code == otc,
            YuancangStockLog.operate_type.like(f"%{otc}%")
        ))
    if type_conds:
        q = q.filter(or_(*type_conds))

    # 3. 业务单号与原始单号 (支持换行/逗号批量查询)
    if operate_sn and operate_sn.strip():
        raw_sns = [s.strip() for s in re.split(r"[\r\n,;\s]+", operate_sn) if s.strip()]
        if len(raw_sns) > 1:
            q = q.filter(YuancangStockLog.operate_sn.in_(raw_sns))
        elif len(raw_sns) == 1:
            q = q.filter(YuancangStockLog.operate_sn.like(f"%{raw_sns[0]}%"))

    if origin_order_sn and origin_order_sn.strip():
        raw_osns = [s.strip() for s in re.split(r"[\r\n,;\s]+", origin_order_sn) if s.strip()]
        if len(raw_osns) > 1:
            q = q.filter(YuancangStockLog.origin_order_sn.in_(raw_osns))
        elif len(raw_osns) == 1:
            q = q.filter(YuancangStockLog.origin_order_sn.like(f"%{raw_osns[0]}%"))

    # 4. SKU 筛选
    if customer_sku and customer_sku.strip():
        raw_skus = [s.strip() for s in re.split(r"[\r\n,;\s]+", customer_sku) if s.strip()]
        if len(raw_skus) > 1:
            q = q.filter(YuancangStockLog.customer_sku.in_(raw_skus))
        elif len(raw_skus) == 1:
            q = q.filter(YuancangStockLog.customer_sku.like(f"%{raw_skus[0]}%"))

    if sku and sku.strip():
        q = q.filter(YuancangStockLog.sku.like(f"%{sku.strip()}%"))

    # 4.1 操作人筛选
    if operator and operator.strip():
        q = q.filter(YuancangStockLog.operator.like(f"%{operator.strip()}%"))

    # 5. 操作发生时间范围
    if operate_time_start and operate_time_start.strip():
        st = operate_time_start.strip()
        if len(st) == 10:
            st += " 00:00:00"
        q = q.filter(YuancangStockLog.operate_time >= st)

    if operate_time_end and operate_time_end.strip():
        et = operate_time_end.strip()
        if len(et) == 10:
            et += " 23:59:59"
        q = q.filter(YuancangStockLog.operate_time <= et)

    # 6. 全局关键字模糊匹配
    if keyword and keyword.strip():
        kw = keyword.strip()
        q = q.filter(or_(
            YuancangStockLog.log_id.like(f"%{kw}%"),
            YuancangStockLog.warehouse_code.like(f"%{kw}%"),
            YuancangStockLog.warehouse_name.like(f"%{kw}%"),
            YuancangStockLog.customer_sku.like(f"%{kw}%"),
            YuancangStockLog.sku.like(f"%{kw}%"),
            YuancangStockLog.sku_name.like(f"%{kw}%"),
            YuancangStockLog.operate_sn.like(f"%{kw}%"),
            YuancangStockLog.origin_order_sn.like(f"%{kw}%"),
            YuancangStockLog.operator.like(f"%{kw}%"),
            YuancangStockLog.remark.like(f"%{kw}%")
        ))

    # 7. 双向出入库单号快捷筛选（同一原始单号既有入库（>0）又有出库（<0））
    if is_bidirectional:
        subq = db.query(YuancangStockLog.origin_order_sn).filter(
            YuancangStockLog.origin_order_sn.isnot(None),
            YuancangStockLog.origin_order_sn != ''
        ).group_by(
            YuancangStockLog.origin_order_sn
        ).having(
            func.sum(case((YuancangStockLog.quantity > 0, 1), else_=0)) > 0
        ).having(
            func.sum(case((YuancangStockLog.quantity < 0, 1), else_=0)) > 0
        )
        q = q.filter(YuancangStockLog.origin_order_sn.in_(subq))

    return q

@router.get("/yuancang/stock-logs/meta")
def get_yuancang_stock_logs_meta(db: Session = Depends(get_db)):
    """获取元仓库存动态记录页面的元数据（仓库列表、变动类型枚举等）"""
    # 1. 仓库列表 (从流水表去重 + 适配器默认仓)
    wh_rows = db.query(
        YuancangStockLog.warehouse_code,
        YuancangStockLog.warehouse_name
    ).distinct().all()

    wh_map = {}
    for wc, wn in wh_rows:
        if wc:
            wh_map[wc] = wn or wc

    try:
        from adapters.yuancang_adapter import YuancangAdapter
        adapter_whs = YuancangAdapter().get_customer_warehouses()
        for aw in adapter_whs:
            code = aw.get("code")
            name = aw.get("name")
            if code and code not in wh_map:
                wh_map[code] = name or code
    except Exception:
        pass

    warehouse_options = [{"code": k, "name": v} for k, v in wh_map.items()]

    # 2. 变动类型选项
    operate_type_options = [{"code": k, "name": v} for k, v in YUANCANG_OPERATE_TYPE_MAP.items()]

    return {
        "warehouses": warehouse_options,
        "operate_types": operate_type_options
    }

@router.get("/yuancang/stock-logs")
def get_yuancang_stock_logs(
    keyword: Optional[str] = None,
    warehouse: Optional[str] = None,
    warehouse_code: Optional[str] = None,
    warehouse_name: Optional[str] = None,
    warehouses: Optional[List[str]] = Query(None),
    warehouse_codes: Optional[str] = None,
    customer_sku: Optional[str] = None,
    sku: Optional[str] = None,
    operate_type_code: Optional[str] = None,
    operate_type_codes: Optional[List[str]] = Query(None),
    operate_sn: Optional[str] = None,
    origin_order_sn: Optional[str] = None,
    operator: Optional[str] = None,
    operate_time_start: Optional[str] = None,
    operate_time_end: Optional[str] = None,
    operate_time_from: Optional[str] = None,
    operate_time_to: Optional[str] = None,
    is_bidirectional: Optional[bool] = Query(False),
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=500),
    db: Session = Depends(get_db)
):
    """查询元仓库存动态记录列表"""
    wh_code = warehouse_code or warehouse
    st_time = operate_time_start or operate_time_from
    et_time = operate_time_end or operate_time_to
    wh_list = list(warehouses) if isinstance(warehouses, (list, tuple, set)) else []
    if warehouse_codes and isinstance(warehouse_codes, str):
        wh_list.extend([w.strip() for w in warehouse_codes.split(',') if w.strip()])

    type_codes_list = list(operate_type_codes) if isinstance(operate_type_codes, (list, tuple, set)) else None
    bidi_flag = True if (is_bidirectional is True or str(is_bidirectional).lower() in ("true", "1")) else False

    q = _build_yuancang_stock_logs_query(
        db=db,
        keyword=keyword,
        warehouse_code=wh_code,
        warehouse_name=warehouse_name,
        warehouses=wh_list,
        customer_sku=customer_sku,
        sku=sku,
        operate_type_code=operate_type_code,
        operate_type_codes=type_codes_list,
        operate_sn=operate_sn,
        origin_order_sn=origin_order_sn,
        operator=operator,
        operate_time_start=st_time,
        operate_time_end=et_time,
        is_bidirectional=bidi_flag
    )

    total = q.count()
    rows = q.order_by(YuancangStockLog.operate_time.desc(), YuancangStockLog.id.desc()).offset((page - 1) * page_size).limit(page_size).all()

    items = []
    for r in rows:
        items.append({
            "id": r.id,
            "log_id": r.log_id,
            "warehouse_code": r.warehouse_code,
            "warehouse_name": r.warehouse_name or r.warehouse_code,
            "custom_code": r.custom_code or "",
            "customer_code": r.customer_code or "",
            "customer_name": r.customer_name or "",
            "customer_sku": r.customer_sku,
            "sku": r.sku or "",
            "sku_name": r.sku_name or "",
            "quantity": float(r.quantity) if r.quantity is not None else 0,
            "operate_type": r.operate_type or YUANCANG_OPERATE_TYPE_MAP.get(str(r.operate_type_code), ""),
            "operate_type_code": r.operate_type_code or "",
            "operate_sn": r.operate_sn or "",
            "origin_order_sn": r.origin_order_sn or "",
            "operator": r.operator or "",
            "remark": r.remark or "",
            "product_link": r.product_link or "",
            "product_images": r.product_images or "",
            "operate_time": r.operate_time.strftime("%Y-%m-%d %H:%M:%S") if r.operate_time else "",
            "sync_time": r.sync_time.strftime("%Y-%m-%d %H:%M:%S") if r.sync_time else ""
        })

    return {
        "total": total,
        "page": page,
        "page_size": page_size,
        "items": items
    }

@router.get("/yuancang/stock-logs/{log_id}")
@router.get("/yuancang/stock-logs/{log_id}/details")
def get_yuancang_stock_log_details(log_id: str, db: Session = Depends(get_db)):
    """获取单条元仓库存动态记录详情及原始 JSON 报文"""
    import urllib.parse
    cleaned_id = urllib.parse.unquote(log_id).strip()
    
    conds = [YuancangStockLog.log_id == cleaned_id]
    if cleaned_id.isdigit():
        conds.append(YuancangStockLog.id == int(cleaned_id))
    # 增加 operate_sn 兜底匹配
    conds.append(YuancangStockLog.operate_sn == cleaned_id)

    row = db.query(YuancangStockLog).filter(or_(*conds)).first()
    if not row:
        raise HTTPException(status_code=404, detail="元仓库存动态记录不存在")

    raw_json = None
    if row.raw_data:
        try:
            raw_json = json.loads(row.raw_data)
        except Exception:
            raw_json = row.raw_data

    item_dict = {
        "id": row.id,
        "log_id": row.log_id,
        "warehouse_code": row.warehouse_code,
        "warehouse_name": row.warehouse_name or row.warehouse_code,
        "custom_code": row.custom_code or "",
        "customer_code": row.customer_code or "",
        "customer_name": row.customer_name or "",
        "customer_sku": row.customer_sku,
        "sku": row.sku or "",
        "sku_name": row.sku_name or "",
        "quantity": float(row.quantity) if row.quantity is not None else 0,
        "operate_type": row.operate_type or YUANCANG_OPERATE_TYPE_MAP.get(str(row.operate_type_code), ""),
        "operate_type_code": row.operate_type_code or "",
        "operate_sn": row.operate_sn or "",
        "origin_order_sn": row.origin_order_sn or "",
        "operator": row.operator or "",
        "remark": row.remark or "",
        "product_link": row.product_link or "",
        "product_images": row.product_images or "",
        "operate_time": row.operate_time.strftime("%Y-%m-%d %H:%M:%S") if row.operate_time else "",
        "sync_time": row.sync_time.strftime("%Y-%m-%d %H:%M:%S") if row.sync_time else "",
        "raw_data": raw_json,
    }

    return {
        "status": "success",
        "data": {
            **item_dict,
            "item": item_dict,
            "log": item_dict,
            "raw_json": raw_json if isinstance(raw_json, (dict, list)) else None,
            "raw_data": row.raw_data or "",
            "rawData": raw_json
        },
        **item_dict
    }

@router.get("/yuancang/stock-logs/sync-status")
def get_yuancang_stock_logs_sync_status(db: Session = Depends(get_db)):
    """获取元仓库存动态流水当前水位线与同步状态"""
    from models.entities import SystemConfig
    from config.settings import settings

    watermark_row = db.query(SystemConfig).filter(SystemConfig.config_key == "yuancang_stock_logs_sync_watermark").first()
    base_row = db.query(SystemConfig).filter(SystemConfig.config_key == "yuancang_stock_logs_initial_base_time").first()
    buffer_row = db.query(SystemConfig).filter(SystemConfig.config_key == "yuancang_stock_logs_safety_buffer_seconds").first()

    total_logs = db.query(YuancangStockLog).count()
    latest_log = db.query(YuancangStockLog).order_by(YuancangStockLog.operate_time.desc()).first()

    sched_cfg = getattr(settings.scheduler, "sync_yuancang_stock_logs", None)

    return {
        "current_watermark": watermark_row.config_value if watermark_row else None,
        "initial_base_time": base_row.config_value if base_row else None,
        "safety_buffer_seconds": int(buffer_row.config_value) if (buffer_row and buffer_row.config_value.isdigit()) else 1800,
        "total_logs": total_logs,
        "latest_operate_time": latest_log.operate_time.strftime("%Y-%m-%d %H:%M:%S") if latest_log and latest_log.operate_time else None,
        "job_config": {
            "enabled": sched_cfg.enabled if sched_cfg else True,
            "cron": sched_cfg.cron if sched_cfg else "45 */2 * * *"
        }
    }

class YuancangStockLogsSyncRequest(BaseModel):
    mode: str = "watermark" # "watermark" 增量滚动 | "window" 指定窗口 | "historical"
    warehouse_code: Optional[str] = None
    warehouse_codes: Optional[List[str]] = None
    start_time: Optional[str] = None # YYYY-MM-DD HH:MM:SS
    end_time: Optional[str] = None   # YYYY-MM-DD HH:MM:SS
    operate_time_from: Optional[str] = None
    operate_time_to: Optional[str] = None
    update_watermark: Optional[bool] = False
    safety_buffer_minutes: Optional[int] = 30
    safety_buffer_seconds: Optional[int] = None
    customer_skus: Optional[List[str]] = None
    operate_type_codes: Optional[List[str]] = None

@router.post("/yuancang/stock-logs/sync")
def trigger_yuancang_stock_logs_sync(payload: YuancangStockLogsSyncRequest, db: Session = Depends(get_db)):
    """手动触发元仓库存动态记录同步 (增量高水位线或指定窗口拉取，支持单仓或自动遍历全量海外仓)"""
    service = SyncService(db)

    mode = (payload.mode or "").strip().lower()
    if mode in ("window", "slice", "historical"):
        start_time = payload.start_time or payload.operate_time_from
        end_time = payload.end_time or payload.operate_time_to
        if not start_time or not end_time:
            raise HTTPException(status_code=400, detail="指定窗口同步必须提供起始时间与结束时间 (start_time 或 operate_time_from / end_time 或 operate_time_to)")
        
        target_wh = payload.warehouse_code.strip() if payload.warehouse_code and payload.warehouse_code.strip() else None
        res = service.sync_yuancang_stock_logs_window(
            warehouse_code=target_wh,
            warehouse_codes=payload.warehouse_codes,
            operate_time_from=start_time.strip(),
            operate_time_to=end_time.strip(),
            customer_skus=payload.customer_skus,
            operate_type_codes=payload.operate_type_codes,
            update_watermark=bool(payload.update_watermark)
        )
        if not res.get("success", True):
            raise HTTPException(status_code=500, detail=res.get("message") or "元仓库存动态窗口同步失败")
        return {
            "status": "success",
            "message": "单窗口同步完成",
            "data": res,
            "result": res
        }
    else:
        buf_sec = payload.safety_buffer_seconds
        if buf_sec is None:
            buf_sec = (payload.safety_buffer_minutes or 30) * 60
        target_whs = payload.warehouse_codes or ([payload.warehouse_code.strip()] if payload.warehouse_code and payload.warehouse_code.strip() else None)
        res = service.sync_yuancang_stock_logs_incremental_watermark(
            warehouse_codes=target_whs,
            safety_buffer_seconds=buf_sec,
            max_chunk_days=7
        )
        if not res.get("success", True):
            raise HTTPException(status_code=500, detail=res.get("message") or "元仓库存动态增量水位线同步失败")
        return {
            "status": "success",
            "message": "增量高水位线同步完成",
            "data": res,
            "result": res
        }

class YuancangStockLogsHistorySyncRequest(BaseModel):
    start_time: str # 起始时间 YYYY-MM-DD HH:MM:SS
    end_time: str   # 结束时间 YYYY-MM-DD HH:MM:SS
    warehouse_codes: Optional[List[str]] = None # 指定仓库列表，留空表示客户所有仓库
    chunk_days: int = 7 # 每段切片天数，必须 <= 9（规避元仓接口10天上限）
    customer_skus: Optional[List[str]] = None
    operate_type_codes: Optional[List[str]] = None

@router.post("/yuancang/stock-logs/sync-history")
def trigger_yuancang_stock_logs_history_sync(payload: YuancangStockLogsHistorySyncRequest, db: Session = Depends(get_db)):
    """历史切片批量补齐元仓库存动态记录"""
    service = SyncService(db)
    res = service.sync_yuancang_stock_logs_historical_sliced(
        start_date=payload.start_time.strip(),
        end_date=payload.end_time.strip() if payload.end_time else None,
        warehouse_codes=payload.warehouse_codes,
        chunk_days=min(payload.chunk_days, 9),
        customer_skus=payload.customer_skus,
        operate_type_codes=payload.operate_type_codes
    )
    if not res.get("success", True):
        raise HTTPException(status_code=500, detail=res.get("message") or "历史切片批量补齐失败")
    return {
        "status": "success",
        "message": "历史数据切片补齐完成",
        "data": res,
        "result": res
    }

@router.get("/yuancang/stock-logs/export")
def export_yuancang_stock_logs(
    keyword: Optional[str] = None,
    warehouse: Optional[str] = None,
    warehouse_code: Optional[str] = None,
    warehouse_name: Optional[str] = None,
    warehouses: Optional[List[str]] = Query(None),
    warehouse_codes: Optional[str] = None,
    customer_sku: Optional[str] = None,
    sku: Optional[str] = None,
    operate_type_code: Optional[str] = None,
    operate_type_codes: Optional[List[str]] = Query(None),
    operate_sn: Optional[str] = None,
    origin_order_sn: Optional[str] = None,
    operator: Optional[str] = None,
    operate_time_start: Optional[str] = None,
    operate_time_end: Optional[str] = None,
    operate_time_from: Optional[str] = None,
    operate_time_to: Optional[str] = None,
    is_bidirectional: Optional[bool] = Query(False),
    db: Session = Depends(get_db)
):
    """导出元仓库存动态记录为 CSV 文件 (UTF-8 BOM 兼容 Excel 打开防乱码)"""
    wh_code = warehouse_code or warehouse
    st_time = operate_time_start or operate_time_from
    et_time = operate_time_end or operate_time_to
    wh_list = list(warehouses) if isinstance(warehouses, (list, tuple, set)) else []
    if warehouse_codes and isinstance(warehouse_codes, str):
        wh_list.extend([w.strip() for w in warehouse_codes.split(',') if w.strip()])

    type_codes_list = list(operate_type_codes) if isinstance(operate_type_codes, (list, tuple, set)) else None
    bidi_flag = True if (is_bidirectional is True or str(is_bidirectional).lower() in ("true", "1")) else False

    q = _build_yuancang_stock_logs_query(
        db=db,
        keyword=keyword,
        warehouse_code=wh_code,
        warehouse_name=warehouse_name,
        warehouses=wh_list,
        customer_sku=customer_sku,
        sku=sku,
        operate_type_code=operate_type_code,
        operate_type_codes=type_codes_list,
        operate_sn=operate_sn,
        origin_order_sn=origin_order_sn,
        operator=operator,
        operate_time_start=st_time,
        operate_time_end=et_time,
        is_bidirectional=bidi_flag
    )

    rows = q.order_by(YuancangStockLog.operate_time.desc(), YuancangStockLog.id.desc()).all()

    output = io.StringIO()
    output.write('\ufeff')
    writer = csv.writer(output)

    writer.writerow([
        "流水ID", "仓库编码", "仓库名称", "客户SKU", "元仓系统SKU",
        "商品名称", "变动数量", "变动类型", "变动类型代码", "业务单号",
        "原始单号", "操作人", "变动发生时间", "入库同步时间", "备注"
    ])

    for r in rows:
        writer.writerow([
            f"\t{r.log_id}",
            f"\t{r.warehouse_code}",
            r.warehouse_name or "",
            f"\t{r.customer_sku}",
            f"\t{r.sku or ''}",
            r.sku_name or "",
            float(r.quantity) if r.quantity is not None else 0,
            r.operate_type or YUANCANG_OPERATE_TYPE_MAP.get(str(r.operate_type_code), ""),
            f"\t{r.operate_type_code or ''}",
            f"\t{r.operate_sn or ''}",
            f"\t{r.origin_order_sn or ''}",
            r.operator or "",
            r.operate_time.strftime("%Y-%m-%d %H:%M:%S") if r.operate_time else "",
            r.sync_time.strftime("%Y-%m-%d %H:%M:%S") if r.sync_time else "",
            (r.remark or "").replace("\n", " ")
        ])

    csv_data = output.getvalue()
    filename = f"yuancang_stock_logs_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"

    return StreamingResponse(
        io.BytesIO(csv_data.encode('utf-8-sig')),
        media_type="text/csv",
        headers={
            "Content-Disposition": f"attachment; filename={filename}",
            "Access-Control-Expose-Headers": "Content-Disposition"
        }
    )



@router.get("/zto/return-orders/export")
def export_zto_return_orders_csv(
    keyword: Optional[str] = None,
    batch_codes: Optional[str] = None,
    shop_name: Optional[str] = None,
    platform: Optional[str] = None,
    site: Optional[str] = None,
    receive_warehouse_code: Optional[str] = None,
    order_status: Optional[str] = None,
    return_type: Optional[str] = None,
    has_diff: Optional[str] = None,
    is_enriched: Optional[int] = None,
    create_time_start: Optional[str] = None,
    create_time_end: Optional[str] = None,
    inbound_time_start: Optional[str] = None,
    inbound_time_end: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """导出中通亚太退货订单单头汇总 CSV"""
    q = _build_zto_return_orders_query(
        db=db,
        keyword=keyword,
        batch_codes=batch_codes,
        shop_name=shop_name,
        platform=platform,
        site=site,
        receive_warehouse_code=receive_warehouse_code,
        order_status=order_status,
        return_type=return_type,
        has_diff=has_diff,
        is_enriched=is_enriched,
        create_time_start=create_time_start,
        create_time_end=create_time_end,
        inbound_time_start=inbound_time_start,
        inbound_time_end=inbound_time_end,
    )
    rows = q.order_by(ZtoReturnOrder.created_at.desc(), ZtoReturnOrder.id.desc()).limit(25000).all()

    output = io.StringIO()
    writer = csv.writer(output)
    output.write('\ufeff')
    writer.writerow([
        "货主",
        "退仓单号",
        "外部退仓单号",
        "原销售单号",
        "退仓类型",
        "目的仓编码",
        "目的仓名称",
        "单据状态",
        "关联马帮店铺",
        "销售平台",
        "站点",
        "SKU种类数",
        "商品明细汇总(SKU*计划/实收)",
        "计划退货总数量",
        "实际入库总数量",
        "总差异数量",
        "创建时间",
        "实际入库时间",
        "来源Excel文件",
        "最后导入更新时间",
    ])
    for r in rows:
        writer.writerow([
            r.owner_name or r.owner_code or "usmile",
            r.return_order_no or "",
            r.external_return_no or "",
            r.original_sale_order_no or "",
            r.return_type_desc or "",
            r.receive_warehouse_code or "",
            r.receive_warehouse_name or "",
            r.order_status_desc or "",
            r.shop_name or "",
            r.platform_code or "",
            r.site_code or "",
            r.total_sku_count or 0,
            "",
            r.total_plan_quantity or 0,
            r.total_actual_quantity or 0,
            r.total_diff_quantity or 0,
            r.created_at.strftime("%Y-%m-%d %H:%M:%S") if r.created_at else "",
            r.inbound_time.strftime("%Y-%m-%d %H:%M:%S") if r.inbound_time else "",
            r.source_file_name or "",
            r.sync_time.strftime("%Y-%m-%d %H:%M:%S") if r.sync_time else "",
        ])

    output.seek(0)
    filename = f"zto_return_orders_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    return StreamingResponse(
        io.BytesIO(output.getvalue().encode("utf-8-sig")),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename={filename}"}
    )


@router.get("/zto/return-orders/export-items")
def export_zto_return_order_items_csv(
    keyword: Optional[str] = None,
    batch_codes: Optional[str] = None,
    shop_name: Optional[str] = None,
    platform: Optional[str] = None,
    site: Optional[str] = None,
    receive_warehouse_code: Optional[str] = None,
    order_status: Optional[str] = None,
    return_type: Optional[str] = None,
    has_diff: Optional[str] = None,
    is_enriched: Optional[int] = None,
    create_time_start: Optional[str] = None,
    create_time_end: Optional[str] = None,
    inbound_time_start: Optional[str] = None,
    inbound_time_end: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """按商品 SKU 明细行导出中通亚太退货订单 CSV（对齐原表13列 + 马帮店铺/平台/站点/商品名称）"""
    q = _build_zto_return_orders_query(
        db=db,
        keyword=keyword,
        batch_codes=batch_codes,
        shop_name=shop_name,
        platform=platform,
        site=site,
        receive_warehouse_code=receive_warehouse_code,
        order_status=order_status,
        return_type=return_type,
        has_diff=has_diff,
        is_enriched=is_enriched,
        create_time_start=create_time_start,
        create_time_end=create_time_end,
        inbound_time_start=inbound_time_start,
        inbound_time_end=inbound_time_end,
    )
    orders = q.order_by(ZtoReturnOrder.created_at.desc(), ZtoReturnOrder.id.desc()).limit(25000).all()
    order_map = {o.return_order_no: o for o in orders if o.return_order_no}
    order_nos = list(order_map.keys())

    item_rows = []
    if order_nos:
        # 分批查询明细，防止 IN 列表过大
        chunk_size = 2000
        for i in range(0, len(order_nos), chunk_size):
            sub_nos = order_nos[i:i + chunk_size]
            sub_items = (
                db.query(ZtoReturnOrderItem)
                .filter(ZtoReturnOrderItem.return_order_no.in_(sub_nos))
                .order_by(ZtoReturnOrderItem.return_order_no.desc(), ZtoReturnOrderItem.id.asc())
                .all()
            )
            item_rows.extend(sub_items)

    output = io.StringIO()
    writer = csv.writer(output)
    output.write('\ufeff')
    writer.writerow([
        "货主",
        "退仓单号",
        "外部退仓单号",
        "原销售单号",
        "退仓类型",
        "目的仓",
        "外部商品编码(SKU)",
        "商品名称",
        "计划退货数量",
        "实际入库数量",
        "差异数量",
        "单据状态",
        "创建时间",
        "实际入库时间",
        "关联马帮店铺",
        "销售平台",
        "站点",
        "来源Excel文件",
    ])
    for it in item_rows:
        o = order_map.get(it.return_order_no)
        writer.writerow([
            (o.owner_name or o.owner_code if o else "usmile") or "usmile",
            it.return_order_no or "",
            (o.external_return_no if o else "") or "",
            (o.original_sale_order_no if o else "") or "",
            (o.return_type_desc if o else "") or "",
            (o.receive_warehouse_name if o else "") or "",
            it.customer_sku or "",
            it.product_name or "",
            it.plan_quantity or 0,
            it.actual_quantity or 0,
            it.diff_quantity or 0,
            (o.order_status_desc if o else "") or "",
            o.created_at.strftime("%Y-%m-%d %H:%M:%S") if (o and o.created_at) else "",
            o.inbound_time.strftime("%Y-%m-%d %H:%M:%S") if (o and o.inbound_time) else "",
            (o.shop_name if o else "") or "",
            (o.platform_code if o else "") or "",
            (o.site_code if o else "") or "",
            (o.source_file_name if o else "") or "",
        ])

    output.seek(0)
    filename = f"zto_return_order_items_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    return StreamingResponse(
        io.BytesIO(output.getvalue().encode("utf-8-sig")),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename={filename}"}
    )


@router.get("/zto/return-orders/{return_order_no}/details")
def get_zto_return_order_detail(
    return_order_no: str,
    db: Session = Depends(get_db)
):
    """查询单张中通亚太退货订单详情及包含的 SKU 明细列表"""
    order = db.query(ZtoReturnOrder).filter(
        ZtoReturnOrder.return_order_no == return_order_no
    ).first()
    if not order:
        raise HTTPException(status_code=404, detail=f"未找到中通亚太退货单: {return_order_no}")

    items = (
        db.query(ZtoReturnOrderItem)
        .filter(ZtoReturnOrderItem.return_order_no == return_order_no)
        .order_by(ZtoReturnOrderItem.id.asc())
        .all()
    )

    item_list = []
    for it in items:
        item_list.append({
            "id": it.id,
            "return_order_no": it.return_order_no,
            "external_return_no": order.external_return_no or "",
            "original_sale_order_no": order.original_sale_order_no or "",
            "customer_sku": it.customer_sku or "",
            "product_name": it.product_name or "-",
            "plan_quantity": it.plan_quantity or 0,
            "actual_quantity": it.actual_quantity or 0,
            "diff_quantity": it.diff_quantity or 0,
            "order_status": order.order_status_desc or "",
            "inbound_time": order.inbound_time.strftime("%Y-%m-%d %H:%M:%S") if order.inbound_time else "-",
        })

    raw_json = None
    if order.raw_data:
        try:
            raw_json = json.loads(order.raw_data)
        except Exception:
            raw_json = None

    sku_sum_str = ", ".join(
        f"{it['customer_sku']}*{it['plan_quantity']}/{it['actual_quantity']}" for it in item_list
    )

    order_data = {
        "id": order.id,
        "return_order_no": order.return_order_no,
        "external_return_no": order.external_return_no or "-",
        "original_sale_order_no": order.original_sale_order_no or "-",
        "owner_code": order.owner_name or order.owner_code or "usmile",
        "return_type": order.return_type_desc or "-",
        "return_type_code": order.return_type,
        "receive_warehouse_code": order.receive_warehouse_code or "-",
        "receive_warehouse_name": order.receive_warehouse_name or "-",
        "order_status": order.order_status_desc or "-",
        "order_status_code": order.order_status,
        "shop_id": "-",
        "shop_name": order.shop_name or "-",
        "platform": order.platform_code or "-",
        "site": order.site_code or "-",
        "is_enriched": 1 if order.order_enrich_status == 1 else 0,
        "sku_count": order.total_sku_count or len(item_list),
        "total_plan_qty": order.total_plan_quantity or 0,
        "total_actual_qty": order.total_actual_quantity or 0,
        "total_diff_qty": order.total_diff_quantity or 0,
        "sku_summary": sku_sum_str or "-",
        "created_at": order.created_at.strftime("%Y-%m-%d %H:%M:%S") if order.created_at else "-",
        "inbound_time": order.inbound_time.strftime("%Y-%m-%d %H:%M:%S") if order.inbound_time else "-",
        "source_file_name": order.source_file_name or "-",
        "sync_time": order.sync_time.strftime("%Y-%m-%d %H:%M:%S") if order.sync_time else "-",
    }

    return {
        "status": "success",
        "success": True,
        "order": order_data,
        "items": item_list,
        "raw_json": raw_json,
        "raw_data": order.raw_data or "{}",
    }


# ==================== 马帮亚马逊配送货件报告 (/api/reconcile/mabang/fulfilled-shipments) ====================

def _build_mabang_fulfilled_shipments_query(
    db: Session,
    keyword: Optional[str] = None,
    amazon_order_id: Optional[str] = None,
    merchant_order_id: Optional[str] = None,
    shipment_id: Optional[str] = None,
    shipment_item_id: Optional[str] = None,
    sku: Optional[str] = None,
    local_sku: Optional[str] = None,
    carrier: Optional[str] = None,
    tracking_number: Optional[str] = None,
    fulfillment_center_id: Optional[str] = None,
    fulfillment_channel: Optional[str] = None,
    sales_channel: Optional[str] = None,
    shop_id: Optional[str] = None,
    shop_name: Optional[str] = None,
    amazonsite: Optional[str] = None,
    shipment_date_start: Optional[str] = None,
    shipment_date_end: Optional[str] = None,
    reporting_date_start: Optional[str] = None,
    reporting_date_end: Optional[str] = None,
    payments_date_start: Optional[str] = None,
    payments_date_end: Optional[str] = None,
):
    """构建马帮配送货件报告列表多维筛选查询"""
    q = db.query(MabangFulfilledShipment)

    if keyword and keyword.strip():
        kw = f"%{keyword.strip()}%"
        q = q.filter(
            or_(
                MabangFulfilledShipment.amazon_order_id.like(kw),
                MabangFulfilledShipment.merchant_order_id.like(kw),
                MabangFulfilledShipment.shipment_id.like(kw),
                MabangFulfilledShipment.shipment_item_id.like(kw),
                MabangFulfilledShipment.sku.like(kw),
                MabangFulfilledShipment.local_sku.like(kw),
                MabangFulfilledShipment.product_name.like(kw),
                MabangFulfilledShipment.tracking_number.like(kw),
                MabangFulfilledShipment.carrier.like(kw),
                MabangFulfilledShipment.shop_name.like(kw),
                MabangFulfilledShipment.amazonsite.like(kw),
                MabangFulfilledShipment.fulfillment_center_id.like(kw),
                MabangFulfilledShipment.fulfillment_channel.like(kw),
                MabangFulfilledShipment.sales_channel.like(kw),
            )
        )

    if amazon_order_id and amazon_order_id.strip():
        q = q.filter(MabangFulfilledShipment.amazon_order_id.like(f"%{amazon_order_id.strip()}%"))

    if merchant_order_id and merchant_order_id.strip():
        q = q.filter(MabangFulfilledShipment.merchant_order_id.like(f"%{merchant_order_id.strip()}%"))

    if shipment_id and shipment_id.strip():
        q = q.filter(MabangFulfilledShipment.shipment_id.like(f"%{shipment_id.strip()}%"))

    if shipment_item_id and shipment_item_id.strip():
        q = q.filter(MabangFulfilledShipment.shipment_item_id == shipment_item_id.strip())

    if sku and sku.strip():
        q = q.filter(MabangFulfilledShipment.sku.like(f"%{sku.strip()}%"))

    if local_sku and local_sku.strip():
        q = q.filter(MabangFulfilledShipment.local_sku.like(f"%{local_sku.strip()}%"))

    if carrier and carrier.strip():
        q = q.filter(MabangFulfilledShipment.carrier.like(f"%{carrier.strip()}%"))

    if tracking_number and tracking_number.strip():
        q = q.filter(MabangFulfilledShipment.tracking_number.like(f"%{tracking_number.strip()}%"))

    if fulfillment_center_id and fulfillment_center_id.strip():
        q = q.filter(MabangFulfilledShipment.fulfillment_center_id == fulfillment_center_id.strip())

    if fulfillment_channel and fulfillment_channel.strip():
        q = q.filter(MabangFulfilledShipment.fulfillment_channel == fulfillment_channel.strip())

    if sales_channel and sales_channel.strip():
        q = q.filter(MabangFulfilledShipment.sales_channel.like(f"%{sales_channel.strip()}%"))

    if shop_id and shop_id.strip():
        q = q.filter(MabangFulfilledShipment.shop_id == shop_id.strip())

    if shop_name and shop_name.strip():
        q = q.filter(MabangFulfilledShipment.shop_name.like(f"%{shop_name.strip()}%"))

    if amazonsite and amazonsite.strip():
        q = q.filter(MabangFulfilledShipment.amazonsite == amazonsite.strip())

    # 装运时间范围
    if shipment_date_start and shipment_date_start.strip():
        try:
            dt_s = datetime.strptime(shipment_date_start.strip()[:19], "%Y-%m-%d %H:%M:%S") if len(shipment_date_start.strip()) > 10 else datetime.strptime(shipment_date_start.strip(), "%Y-%m-%d")
            q = q.filter(MabangFulfilledShipment.shipment_date >= dt_s)
        except Exception:
            pass

    if shipment_date_end and shipment_date_end.strip():
        try:
            dt_e = datetime.strptime(shipment_date_end.strip()[:19], "%Y-%m-%d %H:%M:%S") if len(shipment_date_end.strip()) > 10 else datetime.strptime(shipment_date_end.strip() + " 23:59:59", "%Y-%m-%d %H:%M:%S")
            q = q.filter(MabangFulfilledShipment.shipment_date <= dt_e)
        except Exception:
            pass

    # 报表时间范围
    if reporting_date_start and reporting_date_start.strip():
        try:
            dt_rs = datetime.strptime(reporting_date_start.strip()[:19], "%Y-%m-%d %H:%M:%S") if len(reporting_date_start.strip()) > 10 else datetime.strptime(reporting_date_start.strip(), "%Y-%m-%d")
            q = q.filter(MabangFulfilledShipment.reporting_date >= dt_rs)
        except Exception:
            pass

    if reporting_date_end and reporting_date_end.strip():
        try:
            dt_re = datetime.strptime(reporting_date_end.strip()[:19], "%Y-%m-%d %H:%M:%S") if len(reporting_date_end.strip()) > 10 else datetime.strptime(reporting_date_end.strip() + " 23:59:59", "%Y-%m-%d %H:%M:%S")
            q = q.filter(MabangFulfilledShipment.reporting_date <= dt_re)
        except Exception:
            pass

    # 付款时间范围
    if payments_date_start and payments_date_start.strip():
        try:
            dt_ps = datetime.strptime(payments_date_start.strip()[:19], "%Y-%m-%d %H:%M:%S") if len(payments_date_start.strip()) > 10 else datetime.strptime(payments_date_start.strip(), "%Y-%m-%d")
            q = q.filter(MabangFulfilledShipment.payments_date >= dt_ps)
        except Exception:
            pass

    if payments_date_end and payments_date_end.strip():
        try:
            dt_pe = datetime.strptime(payments_date_end.strip()[:19], "%Y-%m-%d %H:%M:%S") if len(payments_date_end.strip()) > 10 else datetime.strptime(payments_date_end.strip() + " 23:59:59", "%Y-%m-%d %H:%M:%S")
            q = q.filter(MabangFulfilledShipment.payments_date <= dt_pe)
        except Exception:
            pass

    return q


@router.get("/mabang/fulfilled-shipments")
def get_mabang_fulfilled_shipments(
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=500),
    keyword: Optional[str] = None,
    amazon_order_id: Optional[str] = None,
    merchant_order_id: Optional[str] = None,
    shipment_id: Optional[str] = None,
    shipment_item_id: Optional[str] = None,
    sku: Optional[str] = None,
    local_sku: Optional[str] = None,
    carrier: Optional[str] = None,
    tracking_number: Optional[str] = None,
    fulfillment_center_id: Optional[str] = None,
    fulfillment_channel: Optional[str] = None,
    sales_channel: Optional[str] = None,
    shop_id: Optional[str] = None,
    shop_name: Optional[str] = None,
    amazonsite: Optional[str] = None,
    shipment_date_start: Optional[str] = None,
    shipment_date_end: Optional[str] = None,
    start_shipment_date: Optional[str] = None,
    end_shipment_date: Optional[str] = None,
    reporting_date_start: Optional[str] = None,
    reporting_date_end: Optional[str] = None,
    payments_date_start: Optional[str] = None,
    payments_date_end: Optional[str] = None,
    order_by: Optional[str] = "shipment_date",
    order_dir: Optional[str] = "desc",
    db: Session = Depends(get_db)
):
    """分页查询马帮配送货件报告列表，支持多维精准与组合模糊检索"""
    actual_shipment_start = shipment_date_start or start_shipment_date
    actual_shipment_end = shipment_date_end or end_shipment_date

    query = _build_mabang_fulfilled_shipments_query(
        db=db,
        keyword=keyword,
        amazon_order_id=amazon_order_id,
        merchant_order_id=merchant_order_id,
        shipment_id=shipment_id,
        shipment_item_id=shipment_item_id,
        sku=sku,
        local_sku=local_sku,
        carrier=carrier,
        tracking_number=tracking_number,
        fulfillment_center_id=fulfillment_center_id,
        fulfillment_channel=fulfillment_channel,
        sales_channel=sales_channel,
        shop_id=shop_id,
        shop_name=shop_name,
        amazonsite=amazonsite,
        shipment_date_start=actual_shipment_start,
        shipment_date_end=actual_shipment_end,
        reporting_date_start=reporting_date_start,
        reporting_date_end=reporting_date_end,
        payments_date_start=payments_date_start,
        payments_date_end=payments_date_end,
    )

    total = query.count()

    # 排序字段映射
    sort_column = MabangFulfilledShipment.shipment_date
    order_by_str = str(order_by) if order_by is not None else "shipment_date"
    if order_by_str == "reporting_date":
        sort_column = MabangFulfilledShipment.reporting_date
    elif order_by_str == "payments_date":
        sort_column = MabangFulfilledShipment.payments_date
    elif order_by_str == "sync_time":
        sort_column = MabangFulfilledShipment.sync_time
    elif order_by_str == "id":
        sort_column = MabangFulfilledShipment.id
    elif order_by_str == "quantity_shipped":
        sort_column = MabangFulfilledShipment.quantity_shipped

    dir_str = str(order_dir) if order_dir is not None else "desc"
    if dir_str.lower() == "asc":
        query = query.order_by(sort_column.asc(), MabangFulfilledShipment.id.asc())
    else:
        query = query.order_by(sort_column.desc(), MabangFulfilledShipment.id.desc())

    offset = (page - 1) * page_size
    records = query.offset(offset).limit(page_size).all()

    items = []
    for r in records:
        items.append({
            "id": r.id,
            "shipment_item_id": r.shipment_item_id,
            "shipment_id": r.shipment_id or "-",
            "amazon_order_id": r.amazon_order_id,
            "merchant_order_id": r.merchant_order_id or "-",
            "amazon_order_item_id": r.amazon_order_item_id or "-",
            "merchant_order_item_id": r.merchant_order_item_id or "-",
            "sku": r.sku or "-",
            "local_sku": r.local_sku or "-",
            "product_name": r.product_name or r.title or "-",
            "title": r.title or "-",
            "quantity_shipped": r.quantity_shipped or 0,
            "currency": r.currency or "-",
            "item_price": float(r.item_price) if r.item_price is not None else 0.0,
            "item_tax": float(r.item_tax) if r.item_tax is not None else 0.0,
            "shipping_price": float(r.shipping_price) if r.shipping_price is not None else 0.0,
            "shipping_tax": float(r.shipping_tax) if r.shipping_tax is not None else 0.0,
            "gift_wrap_price": float(r.gift_wrap_price) if r.gift_wrap_price is not None else 0.0,
            "gift_wrap_tax": float(r.gift_wrap_tax) if r.gift_wrap_tax is not None else 0.0,
            "item_promotion_discount": float(r.item_promotion_discount) if r.item_promotion_discount is not None else 0.0,
            "ship_promotion_discount": float(r.ship_promotion_discount) if r.ship_promotion_discount is not None else 0.0,
            "carrier": r.carrier or "-",
            "tracking_number": r.tracking_number or "-",
            "ship_service_level": r.ship_service_level or "-",
            "fulfillment_center_id": r.fulfillment_center_id or "-",
            "fulfillment_channel": r.fulfillment_channel or "-",
            "sales_channel": r.sales_channel or "-",
            "fbawarehouseid": r.fbawarehouseid or "-",
            "shop_id": r.shop_id or "-",
            "shop_name": r.shop_name or "-",
            "amazonsite": r.amazonsite or "-",
            "merchantid": r.merchantid or "-",
            "recipient_name": r.recipient_name or "-",
            "ship_city": r.ship_city or "-",
            "ship_state": r.ship_state or "-",
            "ship_postal_code": r.ship_postal_code or "-",
            "ship_country": r.ship_country or "-",
            "purchase_date": r.purchase_date.strftime("%Y-%m-%d %H:%M:%S") if r.purchase_date else "-",
            "payments_date": r.payments_date.strftime("%Y-%m-%d %H:%M:%S") if r.payments_date else "-",
            "shipment_date": r.shipment_date.strftime("%Y-%m-%d %H:%M:%S") if r.shipment_date else "-",
            "reporting_date": r.reporting_date.strftime("%Y-%m-%d %H:%M:%S") if r.reporting_date else "-",
            "estimated_arrival_date": r.estimated_arrival_date.strftime("%Y-%m-%d %H:%M:%S") if r.estimated_arrival_date else "-",
            "sync_time": r.sync_time.strftime("%Y-%m-%d %H:%M:%S") if r.sync_time else "-",
        })

    return {
        "status": "success",
        "total": total,
        "page": page,
        "page_size": page_size,
        "pages": (total + page_size - 1) // page_size if page_size > 0 else 0,
        "data": {
            "list": items,
            "total": total,
            "page": page,
            "page_size": page_size,
            "pages": (total + page_size - 1) // page_size if page_size > 0 else 0
        },
        "list": items
    }


@router.get("/mabang/fulfilled-shipments/stats")
def get_mabang_fulfilled_shipments_stats(db: Session = Depends(get_db)):
    """统计马帮配送货件报告大盘关键指标（总记录数、独立订单数、货件数、SKU种数、总件数等）"""
    total_records = db.query(func.count(MabangFulfilledShipment.id)).scalar() or 0
    unique_orders = db.query(func.count(func.distinct(MabangFulfilledShipment.amazon_order_id))).scalar() or 0
    unique_shipments = db.query(func.count(func.distinct(MabangFulfilledShipment.shipment_id))).scalar() or 0
    unique_skus = db.query(func.count(func.distinct(MabangFulfilledShipment.sku))).scalar() or 0
    total_shipped_qty = db.query(func.sum(MabangFulfilledShipment.quantity_shipped)).scalar() or 0
    fc_count = db.query(func.count(func.distinct(MabangFulfilledShipment.fulfillment_center_id))).scalar() or 0

    latest_rec = db.query(MabangFulfilledShipment).order_by(MabangFulfilledShipment.shipment_date.desc()).first()
    latest_sync = db.query(MabangFulfilledShipment).order_by(MabangFulfilledShipment.sync_time.desc()).first()

    return {
        "status": "success",
        "data": {
            "total_records": total_records,
            "total_count": total_records,
            "unique_orders": unique_orders,
            "unique_orders_count": unique_orders,
            "unique_shipments": unique_shipments,
            "unique_shipments_count": unique_shipments,
            "unique_skus": unique_skus,
            "unique_skus_count": unique_skus,
            "total_shipped_qty": int(total_shipped_qty) if total_shipped_qty is not None else 0,
            "total_shipped_quantity": int(total_shipped_qty) if total_shipped_qty is not None else 0,
            "fulfillment_centers_count": fc_count,
            "latest_shipment_date": latest_rec.shipment_date.strftime("%Y-%m-%d %H:%M:%S") if (latest_rec and latest_rec.shipment_date) else None,
            "latest_sync_time": latest_sync.sync_time.strftime("%Y-%m-%d %H:%M:%S") if (latest_sync and latest_sync.sync_time) else None,
        }
    }


@router.get("/mabang/fulfilled-shipments/sync-status")
def get_mabang_fulfilled_shipments_sync_status(db: Session = Depends(get_db)):
    """获取马帮配送货件报告的增量高水位线同步状态与定时调度配置"""
    from config.settings import settings

    watermark_row = db.query(SystemConfig).filter(SystemConfig.config_key == "mabang_fulfilled_shipments_sync_watermark").first()
    base_row = db.query(SystemConfig).filter(SystemConfig.config_key == "mabang_fulfilled_shipments_initial_base_time").first()
    buffer_row = db.query(SystemConfig).filter(SystemConfig.config_key == "mabang_fulfilled_shipments_safety_buffer_seconds").first()

    total_records = db.query(func.count(MabangFulfilledShipment.id)).scalar() or 0
    latest_rec = db.query(MabangFulfilledShipment).order_by(MabangFulfilledShipment.shipment_date.desc()).first()

    sched_cfg = getattr(settings.scheduler, "sync_mabang_fulfilled_shipments", None)

    return {
        "status": "success",
        "data": {
            "current_watermark": watermark_row.config_value if watermark_row else None,
            "initial_base_time": base_row.config_value if base_row else None,
            "safety_buffer_seconds": int(buffer_row.config_value) if (buffer_row and buffer_row.config_value.isdigit()) else 600,
            "total_records": total_records,
            "latest_shipment_date": latest_rec.shipment_date.strftime("%Y-%m-%d %H:%M:%S") if (latest_rec and latest_rec.shipment_date) else None,
            "job_config": {
                "enabled": sched_cfg.enabled if sched_cfg else True,
                "cron": sched_cfg.cron if sched_cfg else "30 */2 * * *"
            }
        }
    }


class MabangFulfilledShipmentsSyncRequest(BaseModel):
    mode: str = "watermark"  # "watermark" / "incremental" 增量滚动 | "window" 指定窗口
    start_shipment_date: Optional[str] = None  # YYYY-MM-DD 或 YYYY-MM-DD HH:MM:SS
    end_shipment_date: Optional[str] = None
    start_shipment_date2: Optional[str] = None
    end_shipment_date2: Optional[str] = None
    start_payments_date: Optional[str] = None
    start_payments_date2: Optional[str] = None
    end_payments_date: Optional[str] = None
    end_payments_date2: Optional[str] = None
    shop_id: Optional[Union[int, str]] = None
    safety_buffer_seconds: Optional[int] = 600
    max_chunk_hours: Optional[int] = 12
    force_start_time: Optional[str] = None
    update_watermark: Optional[bool] = False


@router.post("/mabang/fulfilled-shipments/sync")
def trigger_mabang_fulfilled_shipments_sync(payload: MabangFulfilledShipmentsSyncRequest, db: Session = Depends(get_db)):
    """手动触发马帮配送货件报告同步（支持增量高水位线切片推进或指定时间窗口拉取）"""
    try:
        service = SyncService(db)
        mode = (payload.mode or "").strip().lower()

        if mode in ("window", "slice", "range"):
            s_date = payload.start_shipment_date2 or payload.start_shipment_date
            e_date = payload.end_shipment_date2 or payload.end_shipment_date
            p_start = payload.start_payments_date2 or payload.start_payments_date
            p_end = payload.end_payments_date2 or payload.end_payments_date

            if not s_date and not p_start:
                raise HTTPException(status_code=400, detail="指定窗口同步必须提供起始时间 (发货时间或付款时间)")

            res = service.sync_mabang_fulfilled_shipments_window(
                start_shipment_date2=s_date,
                end_shipment_date2=e_date,
                start_payments_date2=p_start,
                end_payments_date2=p_end,
                shop_id=payload.shop_id,
                update_watermark=bool(payload.update_watermark)
            )
            if not res.get("success", True):
                return {
                    "status": "error",
                    "message": res.get("message") or "马帮配送货件报告单窗口同步失败",
                    "detail": res.get("message") or "马帮配送货件报告单窗口同步失败",
                    "data": res
                }
            return {
                "status": "success",
                "message": "单窗口同步完成",
                "data": res,
                "result": res
            }
        else:
            # 高水位线增量同步
            res = service.sync_mabang_fulfilled_shipments_incremental_watermark(
                safety_buffer_seconds=payload.safety_buffer_seconds or 600,
                max_chunk_hours=payload.max_chunk_hours or 12,
                force_start_time=payload.force_start_time
            )
            if not res.get("success", True):
                return {
                    "status": "error",
                    "message": res.get("message") or "马帮配送货件报告增量水位线同步失败",
                    "detail": res.get("message") or "马帮配送货件报告增量水位线同步失败",
                    "data": res
                }
            return {
                "status": "success",
                "message": "增量高水位线同步完成",
                "data": res,
                "result": res
            }
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"触发马帮配送货件同步接口异常: {e}", exc_info=True)
        return {
            "status": "error",
            "message": f"服务器内部错误: {str(e)}",
            "detail": f"服务器内部错误: {str(e)}",
            "data": None
        }


@router.get("/mabang/fulfilled-shipments/{shipment_item_id}/details")
def get_mabang_fulfilled_shipment_details(shipment_item_id: str, db: Session = Depends(get_db)):
    """查询单条马帮配送货件报告详情（包含原始 JSON 报文）"""
    rec = db.query(MabangFulfilledShipment).filter(
        MabangFulfilledShipment.shipment_item_id == shipment_item_id.strip()
    ).first()

    if not rec:
        raise HTTPException(status_code=404, detail=f"未找到配送货件记录: {shipment_item_id}")

    raw_json = None
    if rec.raw_data:
        try:
            raw_json = json.loads(rec.raw_data)
        except Exception:
            raw_json = None

    data = {
        "id": rec.id,
        "shipment_item_id": rec.shipment_item_id,
        "shipment_id": rec.shipment_id or "-",
        "amazon_order_id": rec.amazon_order_id,
        "merchant_order_id": rec.merchant_order_id or "-",
        "amazon_order_item_id": rec.amazon_order_item_id or "-",
        "merchant_order_item_id": rec.merchant_order_item_id or "-",
        "sku": rec.sku or "-",
        "local_sku": rec.local_sku or "-",
        "product_name": rec.product_name or rec.title or "-",
        "title": rec.title or "-",
        "quantity_shipped": rec.quantity_shipped or 0,
        "currency": rec.currency or "-",
        "item_price": float(rec.item_price) if rec.item_price is not None else 0.0,
        "item_tax": float(rec.item_tax) if rec.item_tax is not None else 0.0,
        "shipping_price": float(rec.shipping_price) if rec.shipping_price is not None else 0.0,
        "shipping_tax": float(rec.shipping_tax) if rec.shipping_tax is not None else 0.0,
        "gift_wrap_price": float(rec.gift_wrap_price) if rec.gift_wrap_price is not None else 0.0,
        "gift_wrap_tax": float(rec.gift_wrap_tax) if rec.gift_wrap_tax is not None else 0.0,
        "item_promotion_discount": float(rec.item_promotion_discount) if rec.item_promotion_discount is not None else 0.0,
        "ship_promotion_discount": float(rec.ship_promotion_discount) if rec.ship_promotion_discount is not None else 0.0,
        "carrier": rec.carrier or "-",
        "tracking_number": rec.tracking_number or "-",
        "ship_service_level": rec.ship_service_level or "-",
        "fulfillment_center_id": rec.fulfillment_center_id or "-",
        "fulfillment_channel": rec.fulfillment_channel or "-",
        "sales_channel": rec.sales_channel or "-",
        "fbawarehouseid": rec.fbawarehouseid or "-",
        "shop_id": rec.shop_id or "-",
        "shop_name": rec.shop_name or "-",
        "amazonsite": rec.amazonsite or "-",
        "merchantid": rec.merchantid or "-",
        "is_shop_error": rec.is_shop_error or 0,
        "buyer_email": rec.buyer_email or "-",
        "buyer_name": rec.buyer_name or "-",
        "buyer_phone_number": rec.buyer_phone_number or "-",
        "recipient_name": rec.recipient_name or "-",
        "ship_address_1": rec.ship_address_1 or "-",
        "ship_address_2": rec.ship_address_2 or "-",
        "ship_address_3": rec.ship_address_3 or "-",
        "ship_city": rec.ship_city or "-",
        "ship_state": rec.ship_state or "-",
        "ship_postal_code": rec.ship_postal_code or "-",
        "ship_country": rec.ship_country or "-",
        "ship_phone_number": rec.ship_phone_number or "-",
        "purchase_date": rec.purchase_date.strftime("%Y-%m-%d %H:%M:%S") if rec.purchase_date else "-",
        "payments_date": rec.payments_date.strftime("%Y-%m-%d %H:%M:%S") if rec.payments_date else "-",
        "shipment_date": rec.shipment_date.strftime("%Y-%m-%d %H:%M:%S") if rec.shipment_date else "-",
        "reporting_date": rec.reporting_date.strftime("%Y-%m-%d %H:%M:%S") if rec.reporting_date else "-",
        "estimated_arrival_date": rec.estimated_arrival_date.strftime("%Y-%m-%d %H:%M:%S") if rec.estimated_arrival_date else "-",
        "site_shipment_date": rec.site_shipment_date.strftime("%Y-%m-%d %H:%M:%S") if rec.site_shipment_date else "-",
        "create_time": rec.create_time.strftime("%Y-%m-%d %H:%M:%S") if rec.create_time else "-",
        "sync_time": rec.sync_time.strftime("%Y-%m-%d %H:%M:%S") if rec.sync_time else "-",
        "raw_json": raw_json,
    }

    return {
        "status": "success",
        "data": data
    }


@router.get("/mabang/fulfilled-shipments/export")
def export_mabang_fulfilled_shipments_csv(
    keyword: Optional[str] = None,
    amazon_order_id: Optional[str] = None,
    merchant_order_id: Optional[str] = None,
    shipment_id: Optional[str] = None,
    shipment_item_id: Optional[str] = None,
    sku: Optional[str] = None,
    local_sku: Optional[str] = None,
    carrier: Optional[str] = None,
    tracking_number: Optional[str] = None,
    fulfillment_center_id: Optional[str] = None,
    fulfillment_channel: Optional[str] = None,
    sales_channel: Optional[str] = None,
    shop_id: Optional[str] = None,
    shop_name: Optional[str] = None,
    amazonsite: Optional[str] = None,
    shipment_date_start: Optional[str] = None,
    shipment_date_end: Optional[str] = None,
    reporting_date_start: Optional[str] = None,
    reporting_date_end: Optional[str] = None,
    payments_date_start: Optional[str] = None,
    payments_date_end: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """导出马帮配送货件报告 CSV 文件（最多支持导出最新 25000 条）"""
    query = _build_mabang_fulfilled_shipments_query(
        db=db,
        keyword=keyword,
        amazon_order_id=amazon_order_id,
        merchant_order_id=merchant_order_id,
        shipment_id=shipment_id,
        shipment_item_id=shipment_item_id,
        sku=sku,
        local_sku=local_sku,
        carrier=carrier,
        tracking_number=tracking_number,
        fulfillment_center_id=fulfillment_center_id,
        fulfillment_channel=fulfillment_channel,
        sales_channel=sales_channel,
        shop_id=shop_id,
        shop_name=shop_name,
        amazonsite=amazonsite,
        shipment_date_start=shipment_date_start,
        shipment_date_end=shipment_date_end,
        reporting_date_start=reporting_date_start,
        reporting_date_end=reporting_date_end,
        payments_date_start=payments_date_start,
        payments_date_end=payments_date_end,
    )

    records = query.order_by(MabangFulfilledShipment.shipment_date.desc(), MabangFulfilledShipment.id.desc()).limit(25000).all()

    output = io.StringIO()
    output.write('\ufeff')  # UTF-8 BOM 防止 Excel 乱码
    writer = csv.writer(output)

    writer.writerow([
        "装运详情ID", "装运ID", "亚马逊订单号", "商户订单号",
        "平台SKU", "本地SKU", "商品名称/标题", "出运数量",
        "币种", "商品售价", "商品税项", "运费价格", "运输税",
        "承运人", "物流追踪号", "配送服务等级", "亚马逊仓库(FC)",
        "配送渠道", "销售渠道", "店铺名称", "店铺ID", "站点",
        "收件人", "收件城市", "收件州/省", "收件国家",
        "装运日期", "报表日期", "付款日期", "购买日期", "预计到达日期", "入库同步时间"
    ])

    for r in records:
        writer.writerow([
            f"\t{r.shipment_item_id}",
            f"\t{r.shipment_id or ''}",
            f"\t{r.amazon_order_id or ''}",
            f"\t{r.merchant_order_id or ''}",
            f"\t{r.sku or ''}",
            f"\t{r.local_sku or ''}",
            (r.product_name or r.title or "").replace("\n", " "),
            r.quantity_shipped or 0,
            r.currency or "",
            float(r.item_price) if r.item_price is not None else 0.0,
            float(r.item_tax) if r.item_tax is not None else 0.0,
            float(r.shipping_price) if r.shipping_price is not None else 0.0,
            float(r.shipping_tax) if r.shipping_tax is not None else 0.0,
            r.carrier or "",
            f"\t{r.tracking_number or ''}",
            r.ship_service_level or "",
            r.fulfillment_center_id or "",
            r.fulfillment_channel or "",
            r.sales_channel or "",
            r.shop_name or "",
            f"\t{r.shop_id or ''}",
            r.amazonsite or "",
            r.recipient_name or "",
            r.ship_city or "",
            r.ship_state or "",
            r.ship_country or "",
            r.shipment_date.strftime("%Y-%m-%d %H:%M:%S") if r.shipment_date else "",
            r.reporting_date.strftime("%Y-%m-%d %H:%M:%S") if r.reporting_date else "",
            r.payments_date.strftime("%Y-%m-%d %H:%M:%S") if r.payments_date else "",
            r.purchase_date.strftime("%Y-%m-%d %H:%M:%S") if r.purchase_date else "",
            r.estimated_arrival_date.strftime("%Y-%m-%d %H:%M:%S") if r.estimated_arrival_date else "",
            r.sync_time.strftime("%Y-%m-%d %H:%M:%S") if r.sync_time else "",
        ])

    csv_data = output.getvalue()
    filename = f"mabang_fulfilled_shipments_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"

    return StreamingResponse(
        io.BytesIO(csv_data.encode('utf-8-sig')),
        media_type="text/csv",
        headers={
            "Content-Disposition": f"attachment; filename={filename}",
            "Access-Control-Expose-Headers": "Content-Disposition"
        }
    )














