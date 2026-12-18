from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.orm import Session
from typing import List, Optional
from pydantic import BaseModel
from decimal import Decimal
from datetime import datetime

from core.database import get_db
from core.warehouse_sources import warehouse_sources
from models.entities import (
    Supplier, WarehouseMapping, SkuMapping, SystemConfig, 
    PhysicalWarehouseMapping, MabangWarehouseMaster, TargetInventory
)
from config.settings import settings, save_config, AppConfig
from scheduler.manager import get_scheduler_status, reload_scheduler_jobs
from services.mabang_order_sync import (
    LOCK_NAME, PROGRESS_KEY, MabangOrderSyncBusy, now_local,
    order_sync_options, sales_order_sync_lock,
)
from sqlalchemy import text
import json

router = APIRouter(prefix="/api/config", tags=["配置管理"])

class SupplierCreate(BaseModel):
    supplier_code: str
    supplier_name: str
    contact_person: Optional[str] = None
    contact_phone: Optional[str] = None
    status: Optional[int] = 1

class SupplierUpdate(BaseModel):
    supplier_name: Optional[str] = None
    contact_person: Optional[str] = None
    contact_phone: Optional[str] = None
    status: Optional[int] = None

class WarehouseMappingCreate(BaseModel):
    mapping_type: Optional[str] = "LOGICAL"  # PHYSICAL 或 LOGICAL
    source_warehouse_code: Optional[str] = None
    mabang_warehouse_id: str
    mabang_warehouse_name: str
    exclude_virtual_types: Optional[str] = None  # 如 "REJECTS,TRANSIT"
    target_system: str = "YUANCANG"
    target_warehouse_code: str
    target_warehouse_name: Optional[str] = None
    supplier_code: str
    is_active: int = 1

class WarehouseMappingUpdate(BaseModel):
    mapping_type: Optional[str] = None
    source_warehouse_code: Optional[str] = None
    mabang_warehouse_id: Optional[str] = None
    mabang_warehouse_name: Optional[str] = None
    exclude_virtual_types: Optional[str] = None
    target_system: Optional[str] = None
    target_warehouse_code: Optional[str] = None
    target_warehouse_name: Optional[str] = None
    supplier_code: Optional[str] = None
    is_active: Optional[int] = None

class SkuMappingCreate(BaseModel):
    supplier_code: str
    mabang_sku: str
    target_system: str = "YUANCANG"
    target_sku: str
    target_warehouse_code: Optional[str] = ""
    mabang_warehouse_id: Optional[str] = ""
    sku_name: Optional[str] = None
    ratio: float = 1.0
    is_active: int = 1

class SkuMappingUpdate(BaseModel):
    supplier_code: Optional[str] = None
    mabang_sku: Optional[str] = None
    target_system: Optional[str] = None
    target_sku: Optional[str] = None
    target_warehouse_code: Optional[str] = None
    mabang_warehouse_id: Optional[str] = None
    sku_name: Optional[str] = None
    ratio: Optional[float] = None
    is_active: Optional[int] = None

class PhysicalWarehouseMappingCreate(BaseModel):
    physical_warehouse_code: str
    physical_warehouse_name: str
    mabang_warehouse_id: str
    mabang_warehouse_name: Optional[str] = None
    virtual_type: Optional[str] = "NORMAL"
    country_code: Optional[str] = None
    city: Optional[str] = None
    address: Optional[str] = None
    remark: Optional[str] = None
    is_active: Optional[int] = 1

class PhysicalWarehouseMappingUpdate(BaseModel):
    physical_warehouse_code: Optional[str] = None
    physical_warehouse_name: Optional[str] = None
    mabang_warehouse_name: Optional[str] = None
    virtual_type: Optional[str] = None
    country_code: Optional[str] = None
    city: Optional[str] = None
    address: Optional[str] = None
    remark: Optional[str] = None
    is_active: Optional[int] = None

# ==================== 供应商相关 CRUD ====================
@router.get("/warehouse-sources")
def list_warehouse_sources():
    return warehouse_sources()


@router.get("/suppliers")
def list_suppliers(keyword: Optional[str] = None, db: Session = Depends(get_db)):
    q = db.query(Supplier)
    if keyword:
        q = q.filter((Supplier.supplier_code.like(f"%{keyword}%")) | (Supplier.supplier_name.like(f"%{keyword}%")))
    return q.order_by(Supplier.id.desc()).all()

@router.post("/suppliers")
def add_supplier(item: SupplierCreate, db: Session = Depends(get_db)):
    exist = db.query(Supplier).filter(Supplier.supplier_code == item.supplier_code).first()
    if exist:
        raise HTTPException(status_code=400, detail=f"供应商编码 '{item.supplier_code}' 已存在")
    s = Supplier(**item.model_dump())
    db.add(s)
    db.commit()
    db.refresh(s)
    return s

@router.put("/suppliers/{supplier_id}")
def update_supplier(supplier_id: int, item: SupplierUpdate, db: Session = Depends(get_db)):
    s = db.query(Supplier).filter(Supplier.id == supplier_id).first()
    if not s:
        raise HTTPException(status_code=404, detail="供应商未找到")
    for k, v in item.model_dump(exclude_unset=True).items():
        if v is not None:
            setattr(s, k, v)
    db.commit()
    db.refresh(s)
    return s

@router.delete("/suppliers/{supplier_id}")
def delete_supplier(supplier_id: int, db: Session = Depends(get_db)):
    s = db.query(Supplier).filter(Supplier.id == supplier_id).first()
    if not s:
        raise HTTPException(status_code=404, detail="供应商未找到")
    db.delete(s)
    db.commit()
    return {"message": "供应商删除成功"}

# ==================== 仓库映射 CRUD ====================
@router.get("/warehouses")
def list_warehouse_mappings(supplier_code: Optional[str] = None, db: Session = Depends(get_db)):
    q = db.query(WarehouseMapping)
    if supplier_code:
        q = q.filter(WarehouseMapping.supplier_code == supplier_code)
    return q.order_by(WarehouseMapping.id.desc()).all()

@router.post("/warehouses")
def add_warehouse_mapping(item: WarehouseMappingCreate, db: Session = Depends(get_db)):
    # 自动处理 source_warehouse_code 与默认 mapping_type
    mapping_data = item.model_dump()
    if not mapping_data.get("source_warehouse_code"):
        mapping_data["source_warehouse_code"] = mapping_data["mabang_warehouse_id"]

    exist = db.query(WarehouseMapping).filter(
        WarehouseMapping.mabang_warehouse_id == item.mabang_warehouse_id,
        WarehouseMapping.target_system == item.target_system,
        WarehouseMapping.target_warehouse_code == item.target_warehouse_code,
        WarehouseMapping.supplier_code == item.supplier_code
    ).first()
    if exist:
        raise HTTPException(status_code=400, detail="该仓库映射关系已存在")
    m = WarehouseMapping(**mapping_data)
    db.add(m)
    db.commit()
    db.refresh(m)
    return m

@router.put("/warehouses/{mapping_id}")
def update_warehouse_mapping(mapping_id: int, item: WarehouseMappingUpdate, db: Session = Depends(get_db)):
    """更新仓库与供应商映射关系"""
    m = db.query(WarehouseMapping).filter(WarehouseMapping.id == mapping_id).first()
    if not m:
        raise HTTPException(status_code=404, detail="仓库映射未找到")

    update_data = item.model_dump(exclude_unset=True)

    # 如果有变更主键判定字段，进行唯一性防重校验
    new_mb_wh = update_data.get("mabang_warehouse_id", m.mabang_warehouse_id)
    new_sys = update_data.get("target_system", m.target_system)
    new_tg_wh = update_data.get("target_warehouse_code", m.target_warehouse_code)
    new_supp = update_data.get("supplier_code", m.supplier_code)

    exist = db.query(WarehouseMapping).filter(
        WarehouseMapping.mabang_warehouse_id == new_mb_wh,
        WarehouseMapping.target_system == new_sys,
        WarehouseMapping.target_warehouse_code == new_tg_wh,
        WarehouseMapping.supplier_code == new_supp,
        WarehouseMapping.id != mapping_id
    ).first()
    if exist:
        raise HTTPException(status_code=400, detail="该仓库映射关系已存在")

    for k, v in update_data.items():
        setattr(m, k, v)

    # 自动对齐 source_warehouse_code
    if not m.source_warehouse_code:
        m.source_warehouse_code = m.mabang_warehouse_id

    db.commit()
    db.refresh(m)
    return m

@router.delete("/warehouses/{mapping_id}")
def delete_warehouse_mapping(mapping_id: int, db: Session = Depends(get_db)):
    m = db.query(WarehouseMapping).filter(WarehouseMapping.id == mapping_id).first()
    if not m:
        raise HTTPException(status_code=404, detail="仓库映射未找到")
    db.delete(m)
    db.commit()
    return {"message": "仓库映射删除成功"}

@router.get("/target-warehouses/options")
def get_target_warehouse_options(supplier_code: Optional[str] = None, system_code: Optional[str] = None, db: Session = Depends(get_db)):
    """获取下游海外仓选项列表 (从 target_inventory 中提取唯一仓库数据，支持按供应商/系统筛选，并补齐中通亚太已配置仓库)"""
    q = db.query(
        TargetInventory.warehouse_code,
        TargetInventory.warehouse_name,
        TargetInventory.system_code,
        TargetInventory.country,
        TargetInventory.supplier_code
    )
    if supplier_code:
        q = q.filter(TargetInventory.supplier_code == supplier_code.strip())
    if system_code:
        q = q.filter(TargetInventory.system_code == system_code.strip())
    
    records = q.distinct().all()
    res = []
    seen = set()
    for wcode, wname, scode, country, supp in records:
        key = (supp, scode, wcode)
        if key not in seen:
            seen.add(key)
            res.append({
                "warehouse_code": wcode,
                "warehouse_name": wname or f"{scode}-{wcode}",
                "system_code": scode,
                "country": country or "",
                "supplier_code": supp
            })

    # 若筛选包含 ZTO_AP，兜底补齐 config.yaml 中配置的全部中通亚太仓库
    sys_filter = (system_code or "").strip().upper()
    supp_filter = (supplier_code or "").strip()
    if sys_filter in ("", "ZTO_AP") and supp_filter in ("", "SUP_ZTO_AP_01"):
        try:
            from adapters.zto_adapter import ZtoApAdapter
            zto_whs = ZtoApAdapter().get_customer_warehouses()
            for zw in zto_whs:
                wcode = zw.get("code")
                key = ("SUP_ZTO_AP_01", "ZTO_AP", wcode)
                if wcode and key not in seen:
                    seen.add(key)
                    res.append({
                        "warehouse_code": wcode,
                        "warehouse_name": zw.get("name") or f"ZTO_AP-{wcode}",
                        "system_code": "ZTO_AP",
                        "country": zw.get("country") or "",
                        "supplier_code": "SUP_ZTO_AP_01",
                    })
        except Exception:
            pass

    from adapters.locad_adapter import LocadAdapter
    locad_source = next(s for s in warehouse_sources() if s["system_code"] == "LOCAD")
    if sys_filter in ("", "LOCAD") and supp_filter in ("", locad_source["supplier_code"]):
        for wh in LocadAdapter().get_customer_warehouses():
            key = (locad_source["supplier_code"], "LOCAD", wh["code"])
            if key not in seen:
                seen.add(key)
                res.append({"warehouse_code": wh["code"], "warehouse_name": wh["name"], "system_code": "LOCAD", "supplier_code": locad_source["supplier_code"], "country": wh["country"]})
    return res

# ==================== 物理仓与逻辑虚拟仓映射 CRUD ====================
@router.get("/physical-warehouses/options")
def get_physical_warehouse_options(db: Session = Depends(get_db)):
    """获取已配置的所有不重复物理仓选项 (编码与名称)"""
    rows = db.query(
        PhysicalWarehouseMapping.physical_warehouse_code,
        PhysicalWarehouseMapping.physical_warehouse_name
    ).filter(PhysicalWarehouseMapping.is_active == 1).distinct().all()
    return [{"code": r[0], "name": r[1]} for r in rows]

@router.get("/physical-warehouses")
def list_physical_warehouse_mappings(
    keyword: Optional[str] = None, 
    physical_code: Optional[str] = None,
    country_code: Optional[str] = None,
    virtual_type: Optional[str] = None,
    is_active: Optional[int] = None,
    page: int = 1,
    page_size: int = 50,
    db: Session = Depends(get_db)
):
    """查询物理实体仓与马帮逻辑仓的映射关系列表"""
    from sqlalchemy import or_
    q = db.query(PhysicalWarehouseMapping)
    if physical_code:
        q = q.filter(PhysicalWarehouseMapping.physical_warehouse_code == physical_code.strip())
    if country_code:
        q = q.filter(PhysicalWarehouseMapping.country_code == country_code.strip())
    if virtual_type:
        q = q.filter(PhysicalWarehouseMapping.virtual_type == virtual_type.strip())
    if is_active is not None:
        q = q.filter(PhysicalWarehouseMapping.is_active == is_active)
    if keyword:
        kw = keyword.strip()
        q = q.filter(or_(
            PhysicalWarehouseMapping.physical_warehouse_code.like(f"%{kw}%"),
            PhysicalWarehouseMapping.physical_warehouse_name.like(f"%{kw}%"),
            PhysicalWarehouseMapping.mabang_warehouse_id.like(f"%{kw}%"),
            PhysicalWarehouseMapping.mabang_warehouse_name.like(f"%{kw}%"),
            PhysicalWarehouseMapping.country_code.like(f"%{kw}%"),
            PhysicalWarehouseMapping.city.like(f"%{kw}%"),
            PhysicalWarehouseMapping.address.like(f"%{kw}%"),
            PhysicalWarehouseMapping.remark.like(f"%{kw}%")
        ))
    
    total = q.count()
    items = q.order_by(PhysicalWarehouseMapping.physical_warehouse_code.asc(), PhysicalWarehouseMapping.id.asc()).offset((page - 1) * page_size).limit(page_size).all()
    return {"total": total, "page": page, "page_size": page_size, "items": items}

@router.post("/physical-warehouses")
def add_physical_warehouse_mapping(item: PhysicalWarehouseMappingCreate, db: Session = Depends(get_db)):
    """新增物理仓与马帮逻辑仓映射关系"""
    # 校验该马帮逻辑仓是否已被绑定
    exist = db.query(PhysicalWarehouseMapping).filter(
        PhysicalWarehouseMapping.mabang_warehouse_id == item.mabang_warehouse_id.strip()
    ).first()
    if exist:
        raise HTTPException(
            status_code=400, 
            detail=f"马帮逻辑仓库 [{item.mabang_warehouse_id}] 已归属于物理仓 [{exist.physical_warehouse_code} - {exist.physical_warehouse_name}]，请勿重复绑定"
        )
    
    # 自动关联补全马帮仓库名称与地址
    mb_wh = db.query(MabangWarehouseMaster).filter(
        MabangWarehouseMaster.warehouse_id == item.mabang_warehouse_id.strip()
    ).first()
    mb_name = item.mabang_warehouse_name or (mb_wh.name if mb_wh else "")
    c_code = item.country_code or (mb_wh.country_code if mb_wh else "")
    city_val = item.city or (mb_wh.city if mb_wh else "")
    addr_val = item.address or (mb_wh.address if mb_wh else "")

    mapping = PhysicalWarehouseMapping(
        physical_warehouse_code=item.physical_warehouse_code.strip(),
        physical_warehouse_name=item.physical_warehouse_name.strip(),
        mabang_warehouse_id=item.mabang_warehouse_id.strip(),
        mabang_warehouse_name=mb_name,
        virtual_type=item.virtual_type or "NORMAL",
        country_code=c_code,
        city=city_val,
        address=addr_val,
        remark=item.remark,
        is_active=item.is_active if item.is_active is not None else 1
    )
    db.add(mapping)
    db.commit()
    db.refresh(mapping)
    return mapping

@router.put("/physical-warehouses/{mapping_id}")
def update_physical_warehouse_mapping(mapping_id: int, item: PhysicalWarehouseMappingUpdate, db: Session = Depends(get_db)):
    """修改物理仓映射信息"""
    m = db.query(PhysicalWarehouseMapping).filter(PhysicalWarehouseMapping.id == mapping_id).first()
    if not m:
        raise HTTPException(status_code=404, detail="物理仓映射记录不存在")
    
    update_data = item.model_dump(exclude_unset=True)
    for k, v in update_data.items():
        if v is not None:
            setattr(m, k, v)
    
    db.commit()
    db.refresh(m)
    return m

@router.delete("/physical-warehouses/{mapping_id}")
def delete_physical_warehouse_mapping(mapping_id: int, db: Session = Depends(get_db)):
    """删除物理仓映射记录"""
    m = db.query(PhysicalWarehouseMapping).filter(PhysicalWarehouseMapping.id == mapping_id).first()
    if not m:
        raise HTTPException(status_code=404, detail="物理仓映射记录不存在")
    db.delete(m)
    db.commit()
    return {"message": "物理仓映射删除成功"}

# ==================== SKU 映射 CRUD ====================
@router.get("/skus")
def list_sku_mappings(
    supplier_code: Optional[str] = None, 
    sku: Optional[str] = None, 
    target_system: Optional[str] = None,
    warehouse_code: Optional[str] = None,
    page: int = 1, 
    page_size: int = 50, 
    db: Session = Depends(get_db)
):
    q = db.query(SkuMapping)
    if supplier_code:
        q = q.filter(SkuMapping.supplier_code == supplier_code)
    if target_system:
        q = q.filter(SkuMapping.target_system == target_system)
    if warehouse_code:
        wc = warehouse_code.strip()
        q = q.filter((SkuMapping.target_warehouse_code == wc) | (SkuMapping.mabang_warehouse_id == wc))
    if sku:
        q = q.filter((SkuMapping.mabang_sku.like(f"%{sku}%")) | (SkuMapping.target_sku.like(f"%{sku}%")) | (SkuMapping.sku_name.like(f"%{sku}%")))
    
    total = q.count()
    items = q.order_by(SkuMapping.id.desc()).offset((page - 1) * page_size).limit(page_size).all()
    return {"total": total, "page": page, "page_size": page_size, "items": items}

@router.post("/skus")
def add_sku_mapping(item: SkuMappingCreate, db: Session = Depends(get_db)):
    if item.ratio <= 0:
        raise HTTPException(status_code=400, detail="包装换算倍数(ratio)必须大于0")
    
    tg_wh = (item.target_warehouse_code or "").strip()
    mb_wh = (item.mabang_warehouse_id or "").strip()
    
    # 智能联动补全：如果填写了马帮仓库ID，尝试推断下游仓库编码
    if mb_wh and not tg_wh:
        # 先查是否为物理仓或子逻辑仓
        p_sub = db.query(PhysicalWarehouseMapping).filter(PhysicalWarehouseMapping.mabang_warehouse_id == mb_wh).first()
        search_wh_id = p_sub.physical_warehouse_code if p_sub else mb_wh
        wh_map = db.query(WarehouseMapping).filter(
            WarehouseMapping.supplier_code == item.supplier_code,
            WarehouseMapping.mabang_warehouse_id == search_wh_id,
            WarehouseMapping.target_system == item.target_system
        ).first()
        if wh_map:
            tg_wh = wh_map.target_warehouse_code

    exist = db.query(SkuMapping).filter(
        SkuMapping.supplier_code == item.supplier_code,
        SkuMapping.target_system == item.target_system,
        SkuMapping.mabang_sku == item.mabang_sku.strip(),
        SkuMapping.target_sku == item.target_sku.strip(),
        SkuMapping.target_warehouse_code == tg_wh,
        SkuMapping.mabang_warehouse_id == mb_wh
    ).first()
    if exist:
        raise HTTPException(status_code=400, detail=f"该SKU在当前仓库/系统映射已存在 (ID: {exist.id})")
    
    payload = item.model_dump()
    payload["target_warehouse_code"] = tg_wh
    payload["mabang_warehouse_id"] = mb_wh
    payload["mabang_sku"] = item.mabang_sku.strip()
    payload["target_sku"] = item.target_sku.strip()
    
    sm = SkuMapping(**payload)
    db.add(sm)
    db.commit()
    db.refresh(sm)
    return sm

@router.put("/skus/{sku_id}")
def update_sku_mapping(sku_id: int, item: SkuMappingUpdate, db: Session = Depends(get_db)):
    sm = db.query(SkuMapping).filter(SkuMapping.id == sku_id).first()
    if not sm:
        raise HTTPException(status_code=404, detail="SKU映射未找到")
    
    update_data = item.model_dump(exclude_unset=True)
    if "ratio" in update_data and update_data["ratio"] is not None:
        if float(update_data["ratio"]) <= 0:
            raise HTTPException(status_code=400, detail="包装换算倍数(ratio)必须大于0")
    
    for k, v in update_data.items():
        if v is not None:
            if isinstance(v, str):
                v = v.strip()
            setattr(sm, k, v)
    
    db.commit()
    db.refresh(sm)
    return sm

@router.delete("/skus/{sku_id}")
def delete_sku_mapping(sku_id: int, db: Session = Depends(get_db)):
    sm = db.query(SkuMapping).filter(SkuMapping.id == sku_id).first()
    if not sm:
        raise HTTPException(status_code=404, detail="SKU映射未找到")
    db.delete(sm)
    db.commit()
    return {"message": "SKU映射删除成功"}

# ==================== 调度器 & 系统设置 ====================
@router.get("/scheduler-status")
def api_scheduler_status():
    return get_scheduler_status()

@router.post("/scheduler-config")
def update_scheduler_config(cfg: dict):
    global settings
    # 全局总开关
    if "enable_scheduler" in cfg:
        settings.scheduler.enable_scheduler = bool(cfg["enable_scheduler"])
    
    # 单个任务开关与 Cron 配置
    for key in ["sync_inventory", "sync_sku_master", "reconcile"]:
        if key in cfg and isinstance(cfg[key], dict):
            target_job = getattr(settings.scheduler, key)
            if "enabled" in cfg[key]:
                target_job.enabled = bool(cfg[key]["enabled"])
            if "cron" in cfg[key] and cfg[key]["cron"]:
                target_job.cron = str(cfg[key]["cron"]).strip()
        elif f"{key}_enabled" in cfg:
            getattr(settings.scheduler, key).enabled = bool(cfg[f"{key}_enabled"])
        elif f"{key}_cron" in cfg and cfg[f"{key}_cron"]:
            getattr(settings.scheduler, key).cron = str(cfg[f"{key}_cron"]).strip()

    # 兼容历史单字段配置
    if "sync_cron" in cfg:
        settings.scheduler.sync_inventory.cron = str(cfg["sync_cron"]).strip()
    if "reconcile_cron" in cfg:
        settings.scheduler.reconcile.cron = str(cfg["reconcile_cron"]).strip()
    
    save_config(settings)
    reload_scheduler_jobs()
    return {"message": "定时任务配置已更新并生效", "data": get_scheduler_status()}

@router.post("/scheduler-jobs/{job_id}/toggle")
def toggle_single_job(job_id: str, payload: dict):
    """单独开启或关闭某个定时任务"""
    global settings
    # 确保读取最新配置属性
    sched_cfg = settings.scheduler
    
    # 动态匹配任务对象
    target_job = None
    if hasattr(sched_cfg, job_id):
        target_job = getattr(sched_cfg, job_id)
    elif job_id.endswith("_job"):
        stripped_id = job_id[:-4]
        if hasattr(sched_cfg, stripped_id):
            target_job = getattr(sched_cfg, stripped_id)

    if target_job is None:
        # 兼容旧版别名映射
        mapping = {
            "inventory_sync_job": sched_cfg.sync_inventory,
            "sku_master_sync_job": sched_cfg.sync_sku_master,
            "target_product_sync_job": sched_cfg.sync_target_product,
            "warehouse_master_sync_job": sched_cfg.sync_warehouse_master,
            "inventory_orders_sync_job": getattr(sched_cfg, "sync_inventory_orders", None),
            "return_orders_sync_job": getattr(sched_cfg, "sync_return_orders", None),
            "yuancang_return_orders_sync_job": getattr(sched_cfg, "sync_yuancang_return_orders", None),
            "locad_return_orders_sync_job": sched_cfg.sync_locad_return_orders,
            "sync_yuancang_return_orders": getattr(sched_cfg, "sync_yuancang_return_orders", None),
            "zto_return_orders_import_job": getattr(sched_cfg, "sync_zto_return_orders", None),
            "sync_zto_return_orders": getattr(sched_cfg, "sync_zto_return_orders", None),
            "compensate_promo_return_orders": getattr(sched_cfg, "compensate_promo_return_orders", None),
            "compensate_promo_return_orders_job": getattr(sched_cfg, "compensate_promo_return_orders", None),
            "compensate_rules_return_orders_job": getattr(sched_cfg, "compensate_rules_return_orders", None),
            "compensate_rules_return_orders": getattr(sched_cfg, "compensate_rules_return_orders", None),
            "inspection_rules_return_orders": getattr(sched_cfg, "inspection_rules_return_orders", None),
            "inspection_rules_return_orders_job": getattr(sched_cfg, "inspection_rules_return_orders", None),
            "sync_mabang_orders": getattr(sched_cfg, "sync_mabang_orders", None),
            "mabang_orders_sync_job": getattr(sched_cfg, "sync_mabang_orders", None),
            "sync_mabang_fba_shipments": getattr(sched_cfg, "sync_mabang_fba_shipments", None),
            "mabang_fba_shipments_sync_job": getattr(sched_cfg, "sync_mabang_fba_shipments", None),
            "sync_mabang_storage_logs": getattr(sched_cfg, "sync_mabang_storage_logs", None),
            "mabang_storage_logs_sync_job": getattr(sched_cfg, "sync_mabang_storage_logs", None),
            "sync_yuancang_stock_logs": getattr(sched_cfg, "sync_yuancang_stock_logs", None),
            "yuancang_stock_logs_sync_job": getattr(sched_cfg, "sync_yuancang_stock_logs", None),
            "sync_mabang_fulfilled_shipments": getattr(sched_cfg, "sync_mabang_fulfilled_shipments", None),
            "mabang_fulfilled_shipments_sync_job": getattr(sched_cfg, "sync_mabang_fulfilled_shipments", None),
            "audit_return_inspection_storage": getattr(sched_cfg, "audit_return_inspection_storage", None),
            "return_inspection_storage_audit_job": getattr(sched_cfg, "audit_return_inspection_storage", None),
            "audit_mabang_return_storage": getattr(sched_cfg, "audit_mabang_return_storage", None),
            "mabang_return_storage_audit_job": getattr(sched_cfg, "audit_mabang_return_storage", None),
            "inventory_reconcile_job": sched_cfg.reconcile,
            "reconcile": sched_cfg.reconcile
        }
        target_job = mapping.get(job_id)

    if target_job is None:
        raise HTTPException(status_code=404, detail=f"未知任务 ID: {job_id}")
    
    enabled = bool(payload.get("enabled", True))
    target_job.enabled = enabled
    if "cron" in payload and payload["cron"]:
        target_job.cron = str(payload["cron"]).strip()
    if "is_sku_storage" in payload and payload["is_sku_storage"] is not None:
        target_job.is_sku_storage = int(payload["is_sku_storage"])
    if "is_clear_zero" in payload and payload["is_clear_zero"] is not None:
        target_job.is_clear_zero = int(payload["is_clear_zero"])
    if "source" in payload:
        target_job.source = str(payload["source"]) if payload["source"] else None
        
    save_config(settings)
    reload_scheduler_jobs()
    status_txt = "已开启" if enabled else "已停用"
    return {"message": f"任务 {job_id} {status_txt}", "data": get_scheduler_status()}

@router.post("/scheduler-jobs/{job_id}/trigger")
def trigger_single_job(job_id: str):
    """立即手动触发单次执行该任务"""
    from scheduler.manager import (
        scheduled_sync_job, scheduled_sku_master_job, 
        scheduled_target_product_job, scheduled_warehouse_master_job,
        scheduled_inventory_orders_job, scheduled_return_orders_sync_job,
        scheduled_yuancang_return_orders_sync_job, scheduled_zto_return_orders_import_job,
        scheduled_locad_return_orders_sync_job,
        scheduled_compensate_promo_return_orders_job,
        scheduled_compensate_rules_return_orders_job, scheduled_inspection_rules_return_orders_job,
        scheduled_mabang_orders_sync_job, scheduled_mabang_fba_shipments_sync_job,
        scheduled_mabang_storage_logs_sync_job, scheduled_yuancang_stock_logs_sync_job,
        scheduled_mabang_fulfilled_shipments_sync_job,
        scheduled_return_inspection_storage_audit_job,
        scheduled_mabang_return_storage_audit_job,
        scheduled_reconcile_job
    )
    import threading
    funcs = {
        "inventory_sync_job": ("库存同步", scheduled_sync_job),
        "sku_master_sync_job": ("SKU主档同步", scheduled_sku_master_job),
        "target_product_sync_job": ("海外仓商品主档同步", scheduled_target_product_job),
        "warehouse_master_sync_job": ("马帮仓库主档同步", scheduled_warehouse_master_job),
        "inventory_orders_sync_job": ("马帮库存盘点单同步", scheduled_inventory_orders_job),
        "return_orders_sync_job": ("马帮退货单同步", scheduled_return_orders_sync_job),
        "yuancang_return_orders_sync_job": ("元仓退货单同步", scheduled_yuancang_return_orders_sync_job),
        "locad_return_orders_sync_job": ("Locad退货单增量同步", scheduled_locad_return_orders_sync_job),
        "sync_locad_return_orders": ("Locad退货单增量同步", scheduled_locad_return_orders_sync_job),
        "zto_return_orders_import_job": ("中通亚太退货单Excel自动导入", scheduled_zto_return_orders_import_job),
        "compensate_promo_return_orders_job": ("推广赠品退货补偿马帮", scheduled_compensate_promo_return_orders_job),
        "compensate_rules_return_orders_job": ("退货补偿规则引擎巡检", scheduled_compensate_rules_return_orders_job),
        "inspection_rules_return_orders_job": ("退货验货确认入库规则巡检", scheduled_inspection_rules_return_orders_job),
        "mabang_orders_sync_job": ("马帮销售订单同步", scheduled_mabang_orders_sync_job),
        "mabang_fba_shipments_sync_job": ("马帮FBA货件同步", scheduled_mabang_fba_shipments_sync_job),
        "mabang_storage_logs_sync_job": ("马帮商品出入库流水同步", scheduled_mabang_storage_logs_sync_job),
        "yuancang_stock_logs_sync_job": ("元仓库存动态记录同步", scheduled_yuancang_stock_logs_sync_job),
        "mabang_fulfilled_shipments_sync_job": ("马帮亚马逊配送货件报告同步", scheduled_mabang_fulfilled_shipments_sync_job),
        "return_inspection_storage_audit_job": ("退货验货与流水差异排查", scheduled_return_inspection_storage_audit_job),
        "mabang_return_storage_audit_job": ("退货单与流水对账(良次仓)", scheduled_mabang_return_storage_audit_job),
        "inventory_reconcile_job": ("差异核对", scheduled_reconcile_job),
        "sync_inventory": ("库存同步", scheduled_sync_job),
        "sync_sku_master": ("SKU主档同步", scheduled_sku_master_job),
        "sync_target_product": ("海外仓商品主档同步", scheduled_target_product_job),
        "sync_warehouse_master": ("马帮仓库主档同步", scheduled_warehouse_master_job),
        "sync_inventory_orders": ("马帮库存盘点单同步", scheduled_inventory_orders_job),
        "sync_return_orders": ("马帮退货单同步", scheduled_return_orders_sync_job),
        "sync_yuancang_return_orders": ("元仓退货单同步", scheduled_yuancang_return_orders_sync_job),
        "sync_zto_return_orders": ("中通亚太退货单Excel自动导入", scheduled_zto_return_orders_import_job),
        "compensate_promo_return_orders": ("推广赠品退货补偿马帮", scheduled_compensate_promo_return_orders_job),
        "compensate_rules_return_orders": ("退货补偿规则引擎巡检", scheduled_compensate_rules_return_orders_job),
        "inspection_rules_return_orders": ("退货验货确认入库规则巡检", scheduled_inspection_rules_return_orders_job),
        "sync_mabang_orders": ("马帮销售订单同步", scheduled_mabang_orders_sync_job),
        "sync_mabang_fba_shipments": ("马帮FBA货件同步", scheduled_mabang_fba_shipments_sync_job),
        "sync_mabang_storage_logs": ("马帮商品出入库流水同步", scheduled_mabang_storage_logs_sync_job),
        "sync_yuancang_stock_logs": ("元仓库存动态记录同步", scheduled_yuancang_stock_logs_sync_job),
        "sync_mabang_fulfilled_shipments": ("马帮亚马逊配送货件报告同步", scheduled_mabang_fulfilled_shipments_sync_job),
        "audit_return_inspection_storage": ("退货验货与流水差异排查", scheduled_return_inspection_storage_audit_job),
        "audit_mabang_return_storage": ("退货单与流水对账(良次仓)", scheduled_mabang_return_storage_audit_job),
        "reconcile": ("差异核对", scheduled_reconcile_job)
    }
    if job_id not in funcs:
        raise HTTPException(status_code=404, detail=f"未知任务 ID: {job_id}")
    
    name, fn = funcs[job_id]
    # 异步在后台线程触发，避免前端请求超时阻塞
    thread = threading.Thread(target=fn, daemon=True)
    thread.start()
    return {"message": f"已在后台触发任务【{name}】执行", "job_id": job_id}

@router.get("/system-settings")
def get_system_settings():
    return settings.model_dump()

@router.post("/system-settings")
def update_system_settings(new_cfg: dict):
    global settings
    updated = AppConfig(**new_cfg)
    settings = updated
    save_config(updated)
    reload_scheduler_jobs()
    return {"message": "系统配置更新成功", "data": updated}

# ==================== 马帮销售订单增量同步水位线与基准时间管理 ====================
class MabangOrdersWatermarkUpdate(BaseModel):
    initial_base_time: Optional[str] = None  # 起始基准时间 YYYY-MM-DD HH:MM:SS
    current_watermark: Optional[str] = None  # 当前水位线时间 YYYY-MM-DD HH:MM:SS
    safety_buffer_minutes: Optional[int] = 10 # 防漏单安全重叠缓冲(分钟)

@router.get("/mabang-orders/watermark")
def get_mabang_orders_watermark(db: Session = Depends(get_db)):
    """获取马帮销售订单增量同步的起始基准时间、当前高水位线及防漏单重叠缓冲配置"""
    base_row = db.query(SystemConfig).filter(SystemConfig.config_key == "mabang_orders_initial_base_time").first()
    watermark_row = db.query(SystemConfig).filter(SystemConfig.config_key == "mabang_orders_sync_watermark").first()
    from services.sync_service import SyncService
    buffer_seconds, chunk_hours = order_sync_options(SyncService(db).get_system_config_value)
    progress_row = db.query(SystemConfig).filter(SystemConfig.config_key == PROGRESS_KEY).first()
    try:
        progress = json.loads(progress_row.config_value) if progress_row else {}
        if not isinstance(progress, dict):
            progress = {}
    except (TypeError, ValueError):
        progress = {}
    running = None
    if db.get_bind().dialect.name == "mysql":
        running = db.execute(text("SELECT IS_USED_LOCK(:name)"), {"name": LOCK_NAME}).scalar() is not None
    
    initial_base_time = base_row.config_value if base_row else ""
    current_watermark = watermark_row.config_value if watermark_row else ""
    lag_seconds = None
    if current_watermark:
        try:
            lag_seconds = max(0, int((now_local() - datetime.strptime(current_watermark[:19], "%Y-%m-%d %H:%M:%S")).total_seconds()))
        except ValueError:
            pass

    return {
        "initial_base_time": initial_base_time,
        "current_watermark": current_watermark,
        "effective_start_time": current_watermark or initial_base_time or f"未设置(默认当前时间前{chunk_hours:g}小时)",
        "safety_buffer_minutes": buffer_seconds // 60,
        "safety_buffer_seconds": buffer_seconds,
        "max_chunk_hours": chunk_hours,
        "lag_seconds": lag_seconds,
        "sync_running": running,
        "progress": progress,
        "base_time_updated_at": base_row.updated_at.strftime("%Y-%m-%d %H:%M:%S") if (base_row and base_row.updated_at) else None,
        "watermark_updated_at": watermark_row.updated_at.strftime("%Y-%m-%d %H:%M:%S") if (watermark_row and watermark_row.updated_at) else None
    }

@router.post("/mabang-orders/watermark")
def update_mabang_orders_watermark(payload: MabangOrdersWatermarkUpdate, db: Session = Depends(get_db)):
    """更新或重置马帮销售订单增量同步的水位线与基准时间"""
    from services.sync_service import SyncService
    service = SyncService(db)

    try:
        with sales_order_sync_lock(db):
            if payload.initial_base_time is not None:
                service.set_system_config_value("mabang_orders_initial_base_time", payload.initial_base_time.strip(), "马帮销售订单增量同步起始基准时间")
            if payload.current_watermark is not None:
                service.set_system_config_value("mabang_orders_sync_watermark", payload.current_watermark.strip(), "马帮销售订单增量同步当前高水位线")
            if payload.safety_buffer_minutes is not None:
                value = str(max(0, payload.safety_buffer_minutes * 60))
                for key in ("mabang_orders_sync_safety_buffer_seconds", "mabang_orders_safety_buffer_seconds"):
                    service.set_system_config_value(key, value, "马帮销售订单增量同步防漏单安全重叠缓冲(秒)")
    except MabangOrderSyncBusy as exc:
        raise HTTPException(409, str(exc)) from None

    return {"message": "马帮销售订单增量水位线与基准配置更新成功", "data": get_mabang_orders_watermark(db)}

@router.post("/mabang-orders/watermark/reset")
def reset_mabang_orders_watermark(to_base_time: bool = True, db: Session = Depends(get_db)):
    """重置当前水位线（若 to_base_time 为 True 则重置为起始基准时间，否则直接清空水位线）"""
    from services.sync_service import SyncService
    service = SyncService(db)

    try:
        with sales_order_sync_lock(db):
            base_val = service.get_system_config_value("mabang_orders_initial_base_time") if to_base_time else None
            if base_val:
                service.set_system_config_value("mabang_orders_sync_watermark", base_val.strip(), "重置为起始基准时间")
            else:
                db.query(SystemConfig).filter(SystemConfig.config_key == "mabang_orders_sync_watermark").delete()
                db.commit()
    except MabangOrderSyncBusy as exc:
        raise HTTPException(409, str(exc)) from None

    return {"message": "水位线重置成功", "data": get_mabang_orders_watermark(db)}


# ==================== 元仓退货单增量同步水位线与基准时间管理 ====================
class YuancangReturnOrdersWatermarkUpdate(BaseModel):
    initial_base_time: Optional[str] = None  # 起始基准时间 YYYY-MM-DD HH:MM:SS
    current_watermark: Optional[str] = None  # 当前水位线时间 YYYY-MM-DD HH:MM:SS
    safety_buffer_minutes: Optional[int] = 10 # 防漏单安全重叠缓冲(分钟)

@router.get("/yuancang-return-orders/watermark")
def get_yuancang_return_orders_watermark(db: Session = Depends(get_db)):
    """获取元仓退货单增量同步的起始基准时间、当前高水位线及防漏单重叠缓冲配置"""
    base_row = db.query(SystemConfig).filter(SystemConfig.config_key == "yuancang_return_orders_initial_base_time").first()
    watermark_row = db.query(SystemConfig).filter(SystemConfig.config_key == "yuancang_return_orders_sync_watermark").first()
    buffer_row = db.query(SystemConfig).filter(SystemConfig.config_key == "yuancang_return_orders_safety_buffer_seconds").first()
    
    initial_base_time = base_row.config_value if base_row else ""
    current_watermark = watermark_row.config_value if watermark_row else ""
    safety_buffer_seconds = int(buffer_row.config_value) if (buffer_row and buffer_row.config_value.isdigit()) else 600

    return {
        "initial_base_time": initial_base_time,
        "current_watermark": current_watermark,
        "effective_start_time": current_watermark or initial_base_time or "未设置(默认当前时间前7天)",
        "safety_buffer_minutes": safety_buffer_seconds // 60,
        "base_time_updated_at": base_row.updated_at.strftime("%Y-%m-%d %H:%M:%S") if (base_row and base_row.updated_at) else None,
        "watermark_updated_at": watermark_row.updated_at.strftime("%Y-%m-%d %H:%M:%S") if (watermark_row and watermark_row.updated_at) else None
    }

@router.post("/yuancang-return-orders/watermark")
def update_yuancang_return_orders_watermark(payload: YuancangReturnOrdersWatermarkUpdate, db: Session = Depends(get_db)):
    """更新或重置元仓退货单增量同步的水位线与基准时间"""
    from services.sync_service import SyncService
    service = SyncService(db)

    if payload.initial_base_time is not None:
        service.set_system_config_value(
            key="yuancang_return_orders_initial_base_time",
            value=payload.initial_base_time.strip(),
            description="元仓退货单增量同步起始基准时间"
        )

    if payload.current_watermark is not None:
        service.set_system_config_value(
            key="yuancang_return_orders_sync_watermark",
            value=payload.current_watermark.strip(),
            description="元仓退货单增量同步当前高水位线(下次执行起点)"
        )

    if payload.safety_buffer_minutes is not None:
        service.set_system_config_value(
            key="yuancang_return_orders_safety_buffer_seconds",
            value=str(max(0, payload.safety_buffer_minutes * 60)),
            description="元仓退货单增量同步防漏单安全重叠缓冲(秒)"
        )

    return {"message": "元仓退货单增量水位线与基准配置更新成功", "data": get_yuancang_return_orders_watermark(db)}

@router.post("/yuancang-return-orders/watermark/reset")
def reset_yuancang_return_orders_watermark(to_base_time: bool = True, db: Session = Depends(get_db)):
    """重置当前元仓退货单水位线（若 to_base_time 为 True 则重置为起始基准时间，否则直接清空水位线）"""
    from services.sync_service import SyncService
    service = SyncService(db)

    if to_base_time:
        base_val = service.get_system_config_value("yuancang_return_orders_initial_base_time")
        if base_val:
            service.set_system_config_value("yuancang_return_orders_sync_watermark", base_val.strip(), "重置为起始基准时间")
        else:
            # 若无基准时间则清空
            db.query(SystemConfig).filter(SystemConfig.config_key == "yuancang_return_orders_sync_watermark").delete()
            db.commit()
    else:
        db.query(SystemConfig).filter(SystemConfig.config_key == "yuancang_return_orders_sync_watermark").delete()
        db.commit()

    return {"message": "元仓退货单水位线重置成功", "data": get_yuancang_return_orders_watermark(db)}


# ==================== 马帮退货订单增量同步水位线与基准时间管理 ====================
class MabangReturnOrdersWatermarkUpdate(BaseModel):
    initial_base_time: Optional[str] = None  # 起始基准时间 YYYY-MM-DD HH:MM:SS
    current_watermark: Optional[str] = None  # 当前水位线时间 YYYY-MM-DD HH:MM:SS
    safety_buffer_minutes: Optional[int] = 10 # 防漏单安全重叠缓冲(分钟)

@router.get("/mabang-return-orders/watermark")
def get_mabang_return_orders_watermark(db: Session = Depends(get_db)):
    """获取马帮退货订单增量同步的起始基准时间、当前高水位线及防漏单重叠缓冲配置"""
    base_row = db.query(SystemConfig).filter(SystemConfig.config_key == "mabang_return_orders_initial_base_time").first()
    watermark_row = db.query(SystemConfig).filter(SystemConfig.config_key == "mabang_return_orders_sync_watermark").first()
    buffer_row = db.query(SystemConfig).filter(SystemConfig.config_key == "mabang_return_orders_safety_buffer_seconds").first()
    
    initial_base_time = base_row.config_value if base_row else ""
    current_watermark = watermark_row.config_value if watermark_row else ""
    safety_buffer_seconds = int(buffer_row.config_value) if (buffer_row and buffer_row.config_value.isdigit()) else 600

    return {
        "initial_base_time": initial_base_time,
        "current_watermark": current_watermark,
        "effective_start_time": current_watermark or initial_base_time or "未设置(默认当前时间前24小时)",
        "safety_buffer_minutes": safety_buffer_seconds // 60,
        "base_time_updated_at": base_row.updated_at.strftime("%Y-%m-%d %H:%M:%S") if (base_row and base_row.updated_at) else None,
        "watermark_updated_at": watermark_row.updated_at.strftime("%Y-%m-%d %H:%M:%S") if (watermark_row and watermark_row.updated_at) else None
    }

@router.post("/mabang-return-orders/watermark")
def update_mabang_return_orders_watermark(payload: MabangReturnOrdersWatermarkUpdate, db: Session = Depends(get_db)):
    """更新或重置马帮退货订单增量同步的水位线与基准时间"""
    from services.sync_service import SyncService
    service = SyncService(db)

    if payload.initial_base_time is not None:
        service.set_system_config_value(
            key="mabang_return_orders_initial_base_time",
            value=payload.initial_base_time.strip(),
            description="马帮退货订单增量同步起始基准时间"
        )

    if payload.current_watermark is not None:
        service.set_system_config_value(
            key="mabang_return_orders_sync_watermark",
            value=payload.current_watermark.strip(),
            description="马帮退货订单增量同步当前高水位线(下次执行起点)"
        )

    if payload.safety_buffer_minutes is not None:
        service.set_system_config_value(
            key="mabang_return_orders_safety_buffer_seconds",
            value=str(max(0, payload.safety_buffer_minutes * 60)),
            description="马帮退货订单增量同步防漏单安全重叠缓冲(秒)"
        )

    return {"message": "马帮退货订单增量水位线与基准配置更新成功", "data": get_mabang_return_orders_watermark(db)}

@router.post("/mabang-return-orders/watermark/reset")
def reset_mabang_return_orders_watermark(to_base_time: bool = True, db: Session = Depends(get_db)):
    """重置当前马帮退货订单水位线（若 to_base_time 为 True 则重置为起始基准时间，否则直接清空水位线）"""
    from services.sync_service import SyncService
    service = SyncService(db)

    if to_base_time:
        base_val = service.get_system_config_value("mabang_return_orders_initial_base_time")
        if base_val:
            service.set_system_config_value("mabang_return_orders_sync_watermark", base_val.strip(), "重置为起始基准时间")
        else:
            # 若无基准时间则清空
            db.query(SystemConfig).filter(SystemConfig.config_key == "mabang_return_orders_sync_watermark").delete()
            db.commit()
    else:
        db.query(SystemConfig).filter(SystemConfig.config_key == "mabang_return_orders_sync_watermark").delete()
        db.commit()

    return {"message": "马帮退货订单水位线重置成功", "data": get_mabang_return_orders_watermark(db)}


class MabangStorageLogsWatermarkUpdate(BaseModel):
    initial_base_time: Optional[str] = None  # 起始基准时间 YYYY-MM-DD HH:MM:SS
    current_watermark: Optional[str] = None  # 当前水位线时间 YYYY-MM-DD HH:MM:SS
    safety_buffer_minutes: Optional[int] = 30 # 防漏单安全重叠缓冲(分钟)

@router.get("/mabang-storage-logs/watermark")
def get_mabang_storage_logs_watermark(db: Session = Depends(get_db)):
    """获取马帮商品出入库流水增量同步的起始基准时间、当前高水位线及防漏单重叠缓冲配置"""
    base_row = db.query(SystemConfig).filter(SystemConfig.config_key == "mabang_storage_logs_initial_base_time").first()
    watermark_row = db.query(SystemConfig).filter(SystemConfig.config_key == "mabang_storage_logs_sync_watermark").first()
    buffer_row = db.query(SystemConfig).filter(SystemConfig.config_key == "mabang_storage_logs_safety_buffer_seconds").first()
    
    initial_base_time = base_row.config_value if base_row else ""
    current_watermark = watermark_row.config_value if watermark_row else ""
    safety_buffer_seconds = int(buffer_row.config_value) if (buffer_row and buffer_row.config_value.isdigit()) else 1800

    return {
        "initial_base_time": initial_base_time,
        "current_watermark": current_watermark,
        "effective_start_time": current_watermark or initial_base_time or "未设置(自动识别数据库最新时间或当前前5天)",
        "safety_buffer_minutes": safety_buffer_seconds // 60,
        "base_time_updated_at": base_row.updated_at.strftime("%Y-%m-%d %H:%M:%S") if (base_row and base_row.updated_at) else None,
        "watermark_updated_at": watermark_row.updated_at.strftime("%Y-%m-%d %H:%M:%S") if (watermark_row and watermark_row.updated_at) else None
    }

@router.post("/mabang-storage-logs/watermark")
def update_mabang_storage_logs_watermark(payload: MabangStorageLogsWatermarkUpdate, db: Session = Depends(get_db)):
    """更新或设定马帮商品出入库流水增量同步的水位线与基准时间"""
    from services.sync_service import SyncService
    service = SyncService(db)

    if payload.initial_base_time is not None:
        service.set_system_config_value(
            key="mabang_storage_logs_initial_base_time",
            value=payload.initial_base_time.strip(),
            description="马帮商品出入库流水增量同步起始基准时间"
        )

    if payload.current_watermark is not None:
        service.set_system_config_value(
            key="mabang_storage_logs_sync_watermark",
            value=payload.current_watermark.strip(),
            description="马帮商品出入库流水增量同步当前高水位线(下次执行起点)"
        )

    if payload.safety_buffer_minutes is not None:
        service.set_system_config_value(
            key="mabang_storage_logs_safety_buffer_seconds",
            value=str(max(0, payload.safety_buffer_minutes * 60)),
            description="马帮商品出入库流水增量同步防漏单安全重叠缓冲(秒)"
        )

    return {"message": "马帮出入库流水增量水位线与基准配置更新成功", "data": get_mabang_storage_logs_watermark(db)}

@router.post("/mabang-storage-logs/watermark/reset")
def reset_mabang_storage_logs_watermark(to_base_time: bool = True, db: Session = Depends(get_db)):
    """重置当前马帮商品出入库流水水位线（若 to_base_time 为 True 则重置为起始基准时间，否则直接清空水位线）"""
    from services.sync_service import SyncService
    service = SyncService(db)

    if to_base_time:
        base_val = service.get_system_config_value("mabang_storage_logs_initial_base_time")
        if base_val:
            service.set_system_config_value("mabang_storage_logs_sync_watermark", base_val.strip(), "重置为起始基准时间")
        else:
            db.query(SystemConfig).filter(SystemConfig.config_key == "mabang_storage_logs_sync_watermark").delete()
            db.commit()
    else:
        db.query(SystemConfig).filter(SystemConfig.config_key == "mabang_storage_logs_sync_watermark").delete()
        db.commit()

    return {"message": "马帮出入库流水水位线重置成功", "data": get_mabang_storage_logs_watermark(db)}


# ==================== 元仓海外仓库存动态记录增量同步水位线与基准时间管理 ====================
class YuancangStockLogsWatermarkUpdate(BaseModel):
    initial_base_time: Optional[str] = None  # 起始基准时间 YYYY-MM-DD HH:MM:SS
    current_watermark: Optional[str] = None  # 当前水位线时间 YYYY-MM-DD HH:MM:SS
    safety_buffer_minutes: Optional[int] = 30 # 防漏单安全重叠缓冲(分钟)

@router.get("/yuancang-stock-logs/watermark")
def get_yuancang_stock_logs_watermark(db: Session = Depends(get_db)):
    """获取元仓库存动态记录增量同步的起始基准时间、当前高水位线及防漏单重叠缓冲配置"""
    base_row = db.query(SystemConfig).filter(SystemConfig.config_key == "yuancang_stock_logs_initial_base_time").first()
    watermark_row = db.query(SystemConfig).filter(SystemConfig.config_key == "yuancang_stock_logs_sync_watermark").first()
    buffer_row = db.query(SystemConfig).filter(SystemConfig.config_key == "yuancang_stock_logs_safety_buffer_seconds").first()
    
    initial_base_time = base_row.config_value if base_row else ""
    current_watermark = watermark_row.config_value if watermark_row else ""
    safety_buffer_seconds = int(buffer_row.config_value) if (buffer_row and buffer_row.config_value.isdigit()) else 1800

    return {
        "initial_base_time": initial_base_time,
        "current_watermark": current_watermark,
        "effective_start_time": current_watermark or initial_base_time or "未设置(自动识别数据库最新时间或当前前7天)",
        "safety_buffer_minutes": safety_buffer_seconds // 60,
        "base_time_updated_at": base_row.updated_at.strftime("%Y-%m-%d %H:%M:%S") if (base_row and base_row.updated_at) else None,
        "watermark_updated_at": watermark_row.updated_at.strftime("%Y-%m-%d %H:%M:%S") if (watermark_row and watermark_row.updated_at) else None
    }

@router.post("/yuancang-stock-logs/watermark")
def update_yuancang_stock_logs_watermark(payload: YuancangStockLogsWatermarkUpdate, db: Session = Depends(get_db)):
    """更新或设定元仓库存动态记录增量同步的水位线与基准时间"""
    from services.sync_service import SyncService
    service = SyncService(db)

    if payload.initial_base_time is not None:
        service.set_system_config_value(
            key="yuancang_stock_logs_initial_base_time",
            value=payload.initial_base_time.strip(),
            description="元仓库存动态记录增量同步起始基准时间"
        )

    if payload.current_watermark is not None:
        service.set_system_config_value(
            key="yuancang_stock_logs_sync_watermark",
            value=payload.current_watermark.strip(),
            description="元仓库存动态记录增量同步当前高水位线(下次执行起点)"
        )

    if payload.safety_buffer_minutes is not None:
        service.set_system_config_value(
            key="yuancang_stock_logs_safety_buffer_seconds",
            value=str(max(0, payload.safety_buffer_minutes * 60)),
            description="元仓库存动态记录增量同步防漏单安全重叠缓冲(秒)"
        )

    return {"message": "元仓库存动态记录增量水位线与基准配置更新成功", "data": get_yuancang_stock_logs_watermark(db)}

@router.post("/yuancang-stock-logs/watermark/reset")
def reset_yuancang_stock_logs_watermark(to_base_time: bool = True, db: Session = Depends(get_db)):
    """重置当前元仓库存动态记录水位线（若 to_base_time 为 True 则重置为起始基准时间，否则直接清空水位线）"""
    from services.sync_service import SyncService
    service = SyncService(db)

    if to_base_time:
        base_val = service.get_system_config_value("yuancang_stock_logs_initial_base_time")
        if base_val:
            service.set_system_config_value("yuancang_stock_logs_sync_watermark", base_val.strip(), "重置为起始基准时间")
        else:
            db.query(SystemConfig).filter(SystemConfig.config_key == "yuancang_stock_logs_sync_watermark").delete()
            db.commit()
    else:
        db.query(SystemConfig).filter(SystemConfig.config_key == "yuancang_stock_logs_sync_watermark").delete()
        db.commit()

    return {"message": "元仓库存动态记录水位线重置成功", "data": get_yuancang_stock_logs_watermark(db)}


# ==================== 马帮亚马逊配送货件报告增量同步水位线与基准时间管理 ====================
class MabangFulfilledShipmentsWatermarkUpdate(BaseModel):
    initial_base_time: Optional[str] = None  # 起始基准时间 YYYY-MM-DD HH:MM:SS
    current_watermark: Optional[str] = None  # 当前水位线时间 YYYY-MM-DD HH:MM:SS
    safety_buffer_minutes: Optional[int] = 10 # 防漏单安全重叠缓冲(分钟)

@router.get("/mabang-fulfilled-shipments/watermark")
def get_mabang_fulfilled_shipments_watermark(db: Session = Depends(get_db)):
    """获取马帮配送货件报告增量同步的起始基准时间、当前高水位线及防漏单重叠缓冲配置"""
    base_row = db.query(SystemConfig).filter(SystemConfig.config_key == "mabang_fulfilled_shipments_initial_base_time").first()
    watermark_row = db.query(SystemConfig).filter(SystemConfig.config_key == "mabang_fulfilled_shipments_sync_watermark").first()
    buffer_row = db.query(SystemConfig).filter(SystemConfig.config_key == "mabang_fulfilled_shipments_safety_buffer_seconds").first()
    
    initial_base_time = base_row.config_value if base_row else ""
    current_watermark = watermark_row.config_value if watermark_row else ""
    safety_buffer_seconds = int(buffer_row.config_value) if (buffer_row and buffer_row.config_value.isdigit()) else 600

    return {
        "initial_base_time": initial_base_time,
        "current_watermark": current_watermark,
        "effective_start_time": current_watermark or initial_base_time or "未设置(自动识别数据库最新时间或当前前24小时)",
        "safety_buffer_minutes": safety_buffer_seconds // 60,
        "base_time_updated_at": base_row.updated_at.strftime("%Y-%m-%d %H:%M:%S") if (base_row and base_row.updated_at) else None,
        "watermark_updated_at": watermark_row.updated_at.strftime("%Y-%m-%d %H:%M:%S") if (watermark_row and watermark_row.updated_at) else None
    }

@router.post("/mabang-fulfilled-shipments/watermark")
def update_mabang_fulfilled_shipments_watermark(payload: MabangFulfilledShipmentsWatermarkUpdate, db: Session = Depends(get_db)):
    """更新或设定马帮配送货件报告增量同步的水位线与基准时间"""
    from services.sync_service import SyncService
    service = SyncService(db)

    if payload.initial_base_time is not None:
        service.set_system_config_value(
            key="mabang_fulfilled_shipments_initial_base_time",
            value=payload.initial_base_time.strip(),
            description="马帮配送货件报告增量同步起始基准时间"
        )

    if payload.current_watermark is not None:
        service.set_system_config_value(
            key="mabang_fulfilled_shipments_sync_watermark",
            value=payload.current_watermark.strip(),
            description="马帮配送货件报告增量同步当前高水位线(下次执行起点)"
        )

    if payload.safety_buffer_minutes is not None:
        service.set_system_config_value(
            key="mabang_fulfilled_shipments_safety_buffer_seconds",
            value=str(max(0, payload.safety_buffer_minutes * 60)),
            description="马帮配送货件报告增量同步防漏单安全重叠缓冲(秒)"
        )

    return {"message": "马帮配送货件报告增量水位线与基准配置更新成功", "data": get_mabang_fulfilled_shipments_watermark(db)}

@router.post("/mabang-fulfilled-shipments/watermark/reset")
def reset_mabang_fulfilled_shipments_watermark(to_base_time: bool = True, db: Session = Depends(get_db)):
    """重置当前马帮配送货件报告水位线（若 to_base_time 为 True 则重置为起始基准时间，否则直接清空水位线）"""
    from services.sync_service import SyncService
    service = SyncService(db)

    if to_base_time:
        base_val = service.get_system_config_value("mabang_fulfilled_shipments_initial_base_time")
        if base_val:
            service.set_system_config_value("mabang_fulfilled_shipments_sync_watermark", base_val.strip(), "重置为起始基准时间")
        else:
            db.query(SystemConfig).filter(SystemConfig.config_key == "mabang_fulfilled_shipments_sync_watermark").delete()
            db.commit()
    else:
        db.query(SystemConfig).filter(SystemConfig.config_key == "mabang_fulfilled_shipments_sync_watermark").delete()
        db.commit()

    return {"message": "马帮配送货件报告水位线重置成功", "data": get_mabang_fulfilled_shipments_watermark(db)}




