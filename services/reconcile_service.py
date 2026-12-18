import uuid
import logging
from datetime import datetime
from decimal import Decimal
from typing import List, Dict, Any, Optional
from sqlalchemy.orm import Session
from sqlalchemy import or_

from core.database import SessionLocal
from models.entities import (
    Supplier, WarehouseMapping, SkuMapping,
    MabangInventory, TargetInventory, PhysicalWarehouseMapping,
    ReconciliationBatch, ReconciliationDetail
)

logger = logging.getLogger("ReconcileService")

class ReconcileService:
    """SKU级多维度差异核对引擎"""

    def __init__(self, db: Optional[Session] = None):
        self.db = db or SessionLocal()

    def generate_batch_no(self) -> str:
        now_str = datetime.now().strftime("%Y%m%d%H%M%S")
        short_id = uuid.uuid4().hex[:6].upper()
        return f"REC_{now_str}_{short_id}"

    def calculate_rate(self, diff_qty: int, val1: int, val2: int) -> Decimal:
        """
        计算差异率：|差异量| / Max(|val1|, |val2|)
        若两边均为0，则差异率为0.0000
        """
        denom = max(abs(val1), abs(val2))
        if denom == 0:
            return Decimal("0.0000")
        rate = abs(Decimal(diff_qty)) / Decimal(denom)
        return round(rate, 4)

    def execute_reconciliation(self, trigger_type: str = "MANUAL", supplier_code: Optional[str] = None, mabang_warehouse_id: Optional[str] = None) -> ReconciliationBatch:
        """
        执行差异核对主逻辑
        """
        batch_no = self.generate_batch_no()
        batch = ReconciliationBatch(
            batch_no=batch_no,
            trigger_type=trigger_type,
            status="RUNNING",
            start_time=datetime.now()
        )
        self.db.add(batch)
        self.db.commit()

        try:
            # 1. 查找启用的仓库映射
            wh_query = self.db.query(WarehouseMapping).filter(WarehouseMapping.is_active == 1)
            if supplier_code:
                wh_query = wh_query.filter(WarehouseMapping.supplier_code == supplier_code)
            if mabang_warehouse_id:
                wh_query = wh_query.filter(WarehouseMapping.mabang_warehouse_id == mabang_warehouse_id)
            
            wh_mappings = wh_query.all()
            if not wh_mappings:
                batch.status = "COMPLETED"
                batch.remark = "No active warehouse mappings found."
                batch.end_time = datetime.now()
                self.db.commit()
                return batch

            total_sku_count = 0
            diff_sku_count = 0
            match_sku_count = 0
            details_to_insert: List[ReconciliationDetail] = []

            # 遍历每一个仓库映射（马帮仓 / 物理仓 <-> 下游海外仓 + 供应商）
            for wh in wh_mappings:
                is_physical = (getattr(wh, "mapping_type", "LOGICAL") == "PHYSICAL")
                current_tg_wh = (wh.target_warehouse_code or "").strip()
                current_mb_wh = (wh.mabang_warehouse_id or "").strip()
                mapped_wh_ids = []

                # 3. 查马帮库存镜像 (支持物理实体仓同SKU多逻辑仓聚合求和，并支持排除特定虚拟仓类型)
                mb_dict = {}

                if is_physical:
                    # 查找该物理实体仓下绑定的所有启用的马帮逻辑仓
                    phys_code = wh.source_warehouse_code or wh.mabang_warehouse_id
                    phys_query = self.db.query(PhysicalWarehouseMapping).filter(
                        PhysicalWarehouseMapping.physical_warehouse_code == phys_code,
                        PhysicalWarehouseMapping.is_active == 1
                    )
                    # 处理排除的虚拟仓类型 (如 "REJECTS,TRANSIT")
                    exclude_types = []
                    if wh.exclude_virtual_types:
                        exclude_types = [t.strip().upper() for t in wh.exclude_virtual_types.split(",") if t.strip()]
                    if exclude_types:
                        phys_query = phys_query.filter(~PhysicalWarehouseMapping.virtual_type.in_(exclude_types))

                    mapped_sub_warehouses = phys_query.all()
                    mapped_wh_ids = [m.mabang_warehouse_id for m in mapped_sub_warehouses]

                    if mapped_wh_ids:
                        mb_invs = self.db.query(MabangInventory).filter(
                            MabangInventory.warehouse_id.in_(mapped_wh_ids),
                            or_(
                                MabangInventory.supplier_code == wh.supplier_code,
                                MabangInventory.supplier_code == "SUP_MABANG"
                            )
                        ).all()
                        # 按 SKU 进行库存聚合求和
                        for inv in mb_invs:
                            sku = inv.sku
                            if sku not in mb_dict:
                                mb_dict[sku] = {
                                    "sku": sku,
                                    "sku_name": inv.sku_name or "",
                                    "stock_quantity": inv.stock_quantity or 0,
                                    "available_quantity": inv.available_quantity or 0,
                                    "waiting_quantity": inv.waiting_quantity or 0,
                                    "transit_quantity": inv.transit_quantity or 0,
                                }
                            else:
                                if inv.sku_name and not mb_dict[sku]["sku_name"]:
                                    mb_dict[sku]["sku_name"] = inv.sku_name
                                mb_dict[sku]["stock_quantity"] += (inv.stock_quantity or 0)
                                mb_dict[sku]["available_quantity"] += (inv.available_quantity or 0)
                                mb_dict[sku]["waiting_quantity"] += (inv.waiting_quantity or 0)
                                mb_dict[sku]["transit_quantity"] += (inv.transit_quantity or 0)
                else:
                    # 原有逻辑仓单仓比对 (同时兼容供应商为 wh.supplier_code 或 SUP_MABANG 的源库存快照)
                    mb_invs = self.db.query(MabangInventory).filter(
                        MabangInventory.warehouse_id == wh.mabang_warehouse_id,
                        or_(
                            MabangInventory.supplier_code == wh.supplier_code,
                            MabangInventory.supplier_code == "SUP_MABANG"
                        )
                    ).all()
                    for inv in mb_invs:
                        mb_dict[inv.sku] = {
                            "sku": inv.sku,
                            "sku_name": inv.sku_name or "",
                            "stock_quantity": inv.stock_quantity or 0,
                            "available_quantity": inv.available_quantity or 0,
                            "waiting_quantity": inv.waiting_quantity or 0,
                            "transit_quantity": inv.transit_quantity or 0,
                        }

                # 2. 查询该供应商和系统下的启用SKU映射并按仓库专属优先级匹配
                sku_maps = self.db.query(SkuMapping).filter(
                    SkuMapping.supplier_code == wh.supplier_code,
                    SkuMapping.target_system == wh.target_system,
                    SkuMapping.is_active == 1
                ).all()

                def get_map_priority(sm: SkuMapping) -> int:
                    tg_wh = (sm.target_warehouse_code or "").strip()
                    mb_wh = (sm.mabang_warehouse_id or "").strip()

                    # 如果限定了下游仓库但与当前下游仓库不一致，则不匹配
                    if tg_wh and tg_wh != current_tg_wh:
                        return -1
                    # 如果限定了马帮仓库ID，但既不是当前主仓库，也不属于当前物理仓的子逻辑仓，则不匹配
                    if mb_wh:
                        match_mb = (mb_wh == current_mb_wh)
                        if not match_mb and is_physical and mapped_wh_ids:
                            match_mb = (mb_wh in mapped_wh_ids)
                        if not match_mb:
                            return -1

                    # 计算优先级权重：特定仓细化配置权重高于全局通用配置
                    score = 0
                    if tg_wh:
                        score += 10
                    if mb_wh:
                        score += 10
                    return score

                applicable_maps = []
                for sm in sku_maps:
                    p = get_map_priority(sm)
                    if p >= 0:
                        applicable_maps.append((p, sm))

                # 按优先级升序排序，使专属细化配置在字典生成时精准覆盖全局配置
                applicable_maps.sort(key=lambda x: x[0])
                mabang_to_target_sku = {sm.mabang_sku: sm for p, sm in applicable_maps}
                target_to_mabang_sku = {sm.target_sku: sm for p, sm in applicable_maps}

                # 4. 查下游三方仓该仓、该供应商的库存镜像
                tg_invs = self.db.query(TargetInventory).filter(
                    TargetInventory.system_code == wh.target_system,
                    TargetInventory.warehouse_code == wh.target_warehouse_code,
                    TargetInventory.supplier_code == wh.supplier_code
                ).all()
                tg_dict = {inv.target_sku: inv for inv in tg_invs}

                # 5. 聚合所有涉及的马帮SKU集合
                all_mabang_skus = set(mb_dict.keys()).union(set(mabang_to_target_sku.keys()))
                processed_target_skus = set()

                for mb_sku in all_mabang_skus:
                    total_sku_count += 1
                    mb_item = mb_dict.get(mb_sku)
                    sku_map = mabang_to_target_sku.get(mb_sku)
                    ratio = float(sku_map.ratio) if (sku_map and sku_map.ratio and float(sku_map.ratio) > 0) else 1.0
                    
                    target_sku = sku_map.target_sku if sku_map else mb_sku
                    processed_target_skus.add(target_sku)
                    tg_item = tg_dict.get(target_sku)

                    mb_stock = mb_item["stock_quantity"] if mb_item else 0
                    mb_avail = mb_item["available_quantity"] if mb_item else 0
                    mb_waiting = mb_item["waiting_quantity"] if mb_item else 0
                    sku_name = (mb_item["sku_name"] if mb_item else None) or (tg_item.sku_name if tg_item else None) or (sku_map.sku_name if sku_map else "")

                    # 原始下游库存
                    raw_tg_stock = int(tg_item.in_warehouse if (tg_item and tg_item.in_warehouse is not None) else (tg_item.inventory if tg_item else 0))
                    raw_tg_avail = int(tg_item.available if (tg_item and tg_item.available is not None) else 0)
                    raw_tg_occupy = int(tg_item.occupy if (tg_item and tg_item.occupy is not None) else 0)

                    # 根据 ratio 换算后的下游库存 (四舍五入对齐件数单位)
                    tg_stock = int(round(raw_tg_stock * ratio))
                    tg_avail = int(round(raw_tg_avail * ratio))
                    tg_occupy = int(round(raw_tg_occupy * ratio))

                    diff_stock = mb_stock - tg_stock
                    diff_avail = mb_avail - tg_avail
                    stock_rate = self.calculate_rate(diff_stock, mb_stock, tg_stock)
                    avail_rate = self.calculate_rate(diff_avail, mb_avail, tg_avail)

                    # 判断差异状态
                    # 1. 若两边库存均为 0 (在库=0 且 可用=0)，两端实物均无库存，实际完全一致，判定为 MATCHED
                    if mb_stock == 0 and tg_stock == 0 and mb_avail == 0 and tg_avail == 0:
                        status = "MATCHED"
                        is_abnormal = 0
                        match_sku_count += 1
                    elif mb_item and not tg_item:
                        status = "ONLY_MABANG"
                        is_abnormal = 1
                        diff_sku_count += 1
                    elif not mb_item and tg_item:
                        status = "ONLY_TARGET"
                        is_abnormal = 1
                        diff_sku_count += 1
                    elif diff_stock != 0 or diff_avail != 0:
                        status = "DIFF"
                        is_abnormal = 1
                        diff_sku_count += 1
                    else:
                        status = "MATCHED"
                        is_abnormal = 0
                        match_sku_count += 1

                    detail = ReconciliationDetail(
                        batch_no=batch_no,
                        supplier_code=wh.supplier_code,
                        mabang_warehouse_id=wh.mabang_warehouse_id,
                        mabang_warehouse_name=wh.mabang_warehouse_name,
                        target_system=wh.target_system,
                        target_warehouse_code=wh.target_warehouse_code,
                        mabang_sku=mb_sku,
                        target_sku=target_sku,
                        sku_name=sku_name,
                        ratio=Decimal(str(ratio)),
                        mabang_stock_qty=mb_stock,
                        mabang_available_qty=mb_avail,
                        mabang_waiting_qty=mb_waiting,
                        target_inventory_qty=tg_stock,
                        target_available_qty=tg_avail,
                        target_occupy_qty=tg_occupy,
                        raw_target_inventory_qty=raw_tg_stock,
                        raw_target_available_qty=raw_tg_avail,
                        raw_target_occupy_qty=raw_tg_occupy,
                        diff_stock_qty=diff_stock,
                        diff_available_qty=diff_avail,
                        diff_stock_rate=stock_rate,
                        diff_available_rate=avail_rate,
                        diff_status=status,
                        is_abnormal=is_abnormal,
                        created_at=datetime.now()
                    )
                    details_to_insert.append(detail)

                # 6. 检查下游存在但马帮未关联的未处理SKU
                for tg_sku, tg_item in tg_dict.items():
                    if tg_sku in processed_target_skus:
                        continue
                    
                    total_sku_count += 1
                    sku_map = target_to_mabang_sku.get(tg_sku)
                    ratio = float(sku_map.ratio) if (sku_map and sku_map.ratio and float(sku_map.ratio) > 0) else 1.0
                    mb_sku = sku_map.mabang_sku if sku_map else tg_sku
                    
                    raw_tg_stock = int((tg_item.in_warehouse if tg_item.in_warehouse is not None else tg_item.inventory) or 0)
                    raw_tg_avail = int(tg_item.available or 0)
                    raw_tg_occupy = int(tg_item.occupy or 0)

                    tg_stock = int(round(raw_tg_stock * ratio))
                    tg_avail = int(round(raw_tg_avail * ratio))
                    tg_occupy = int(round(raw_tg_occupy * ratio))

                    diff_stock = 0 - tg_stock
                    diff_avail = 0 - tg_avail
                    stock_rate = self.calculate_rate(diff_stock, 0, tg_stock)
                    avail_rate = self.calculate_rate(diff_avail, 0, tg_avail)

                    # 若海外仓有记录但其在库与可用也均为 0，实际上也是两边库存为 0 且一致
                    if tg_stock == 0 and tg_avail == 0:
                        status = "MATCHED"
                        is_abnormal = 0
                        match_sku_count += 1
                    else:
                        status = "ONLY_TARGET"
                        is_abnormal = 1
                        diff_sku_count += 1

                    detail = ReconciliationDetail(
                        batch_no=batch_no,
                        supplier_code=wh.supplier_code,
                        mabang_warehouse_id=wh.mabang_warehouse_id,
                        mabang_warehouse_name=wh.mabang_warehouse_name,
                        target_system=wh.target_system,
                        target_warehouse_code=wh.target_warehouse_code,
                        mabang_sku=mb_sku,
                        target_sku=tg_sku,
                        sku_name=tg_item.sku_name or (sku_map.sku_name if sku_map else ""),
                        ratio=Decimal(str(ratio)),
                        mabang_stock_qty=0,
                        mabang_available_qty=0,
                        mabang_waiting_qty=0,
                        target_inventory_qty=tg_stock,
                        target_available_qty=tg_avail,
                        target_occupy_qty=tg_occupy,
                        raw_target_inventory_qty=raw_tg_stock,
                        raw_target_available_qty=raw_tg_avail,
                        raw_target_occupy_qty=raw_tg_occupy,
                        diff_stock_qty=diff_stock,
                        diff_available_qty=diff_avail,
                        diff_stock_rate=stock_rate,
                        diff_available_rate=avail_rate,
                        diff_status=status,
                        is_abnormal=is_abnormal,
                        created_at=datetime.now()
                    )
                    details_to_insert.append(detail)

            # 7. 批量入库明细并更新批次状态
            if details_to_insert:
                self.db.bulk_save_objects(details_to_insert)

            batch.total_sku_count = total_sku_count
            batch.diff_sku_count = diff_sku_count
            batch.match_sku_count = match_sku_count
            batch.status = "COMPLETED"
            batch.end_time = datetime.now()
            self.db.commit()

            return batch

        except Exception as e:
            self.db.rollback()
            batch.status = "FAILED"
            batch.remark = f"Error: {str(e)}"
            batch.end_time = datetime.now()
            self.db.commit()
            logger.error(f"Reconciliation batch {batch_no} failed: {e}")
            raise
