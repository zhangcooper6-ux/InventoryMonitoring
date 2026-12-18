import json
import time
import random
import logging
from datetime import datetime, timedelta
from typing import List, Dict, Any, Optional, Union, Tuple
from sqlalchemy.orm import Session
from sqlalchemy.dialects.mysql import insert
from sqlalchemy import func

from core.database import SessionLocal
from core.warehouse_sources import warehouse_sources, resolve_target_supplier
from models.entities import (
    Supplier, WarehouseMapping, SkuMapping, SystemConfig,
    MabangInventory, TargetInventory, MabangSkuMaster, TargetProduct, MabangWarehouseMaster,
    MabangInventoryOrder, MabangInventoryOrderItem,
    MabangReturnOrder, MabangReturnOrderItem,
    YuancangReturnOrder, YuancangReturnOrderDetail, YuancangReturnOrderCheckDetail,
    ZtoReturnOrder, ZtoReturnOrderItem, ZtoReturnImportLog,
    MabangStorageLog, YuancangStockLog, MabangFulfilledShipment
)
from adapters.factory import AdapterFactory
from adapters.base_adapter import StandardInventoryItem, StandardProductItem, StandardWarehouseItem
from services.mabang_virtual_sku_service import parse_virtual_skus, update_virtual_skus
from services.mabang_order_sync import (
    MabangOrderSyncBusy, OrderSyncProgress, advance_watermark,
    now_local, order_sync_options, sales_order_sync_lock,
)

logger = logging.getLogger("SyncService")

class SyncService:
    """库存数据同步引擎服务"""

    def __init__(self, db: Optional[Session] = None):
        self.db = db or SessionLocal()

    def sync_mabang_inventory(self, warehouse_id: str, supplier_code: str, skus: Optional[List[str]] = None) -> int:
        """
        同步指定仓库和供应商维度的马帮库存（支持按指定 SKU 列表拉取以突破 updateTime 仅返回当天变动商品的限制）
        """
        adapter = AdapterFactory.get_adapter("MABANG")
        items: List[StandardInventoryItem] = adapter.fetch_inventory(
            warehouse_code=warehouse_id,
            supplier_code=supplier_code,
            skus=skus
        )
        if not items:
            logger.info(f"No items fetched for Mabang WH={warehouse_id}, Supplier={supplier_code}, skus_count={len(skus) if skus else 0}")
            return 0

        count = self.save_mabang_items(items)
        return count

    def sync_mabang_inventory_by_skus(
        self,
        skus: List[str],
        warehouse_id: str = "",
        supplier_code: str = "SUP_MABANG",
        batch_size: int = 50
    ) -> int:
        """
        按 stockSkus 分批拉取马帮实时库存（马帮接口填写 stockSkus 时忽略 updateTime 限制，可拉取长期无出入库变动的静态库存商品）
        """
        clean_skus = sorted({str(s).strip() for s in (skus or []) if s and str(s).strip()})
        if not clean_skus:
            return 0

        total_saved = 0
        for i in range(0, len(clean_skus), batch_size):
            chunk = clean_skus[i:i + batch_size]
            try:
                saved = self.sync_mabang_inventory(
                    warehouse_id=warehouse_id,
                    supplier_code=supplier_code,
                    skus=chunk
                )
                total_saved += saved
            except Exception as e:
                logger.error(f"Failed batch syncing Mabang inventory for SKUs chunk [{i}:{i+len(chunk)}]: {e}")
        return total_saved

    def save_mabang_items(self, items: List[StandardInventoryItem]) -> int:
        """批量更新/插入马帮库存数据 (UPSERT机制)"""
        if not items:
            return 0
            
        now = datetime.now()
        # 收集本次同步的所有 SKU，查询主档中已有的商品名称
        unique_skus = list({it.sku for it in items if it.sku})
        sku_name_map = {}
        if unique_skus:
            master_rows = self.db.query(MabangSkuMaster.stock_sku, MabangSkuMaster.name_cn).filter(
                MabangSkuMaster.stock_sku.in_(unique_skus)
            ).all()
            for stock_sku, name_cn in master_rows:
                if name_cn:
                    sku_name_map[stock_sku] = name_cn

        for item in items:
            raw_str = json.dumps(item.raw_data, ensure_ascii=False) if item.raw_data else None
            # 优先使用 SKU 主档关联到的品名
            resolved_sku_name = sku_name_map.get(item.sku) or item.sku_name
            stmt = insert(MabangInventory).values(
                supplier_code=item.supplier_code,
                warehouse_id=item.warehouse_code,
                warehouse_name=item.warehouse_name,
                sku=item.sku,
                sku_name=resolved_sku_name,
                stock_quantity=item.stock_quantity,
                waiting_quantity=item.occupy_quantity,
                available_quantity=item.available_quantity,
                transit_quantity=item.transit_quantity,
                raw_data=raw_str,
                sync_time=now
            )
            on_duplicate_stmt = stmt.on_duplicate_key_update(
                warehouse_name=stmt.inserted.warehouse_name,
                sku_name=stmt.inserted.sku_name,
                stock_quantity=stmt.inserted.stock_quantity,
                waiting_quantity=stmt.inserted.waiting_quantity,
                available_quantity=stmt.inserted.available_quantity,
                transit_quantity=stmt.inserted.transit_quantity,
                raw_data=stmt.inserted.raw_data,
                sync_time=now
            )
            self.db.execute(on_duplicate_stmt)
            
        self.db.commit()
        return len(items)

    def sync_target_inventory(self, target_system: str, target_warehouse_code: str, supplier_code: str) -> int:
        """
        同步下游三方仓库存数据
        """
        sys_upper = (target_system or "YUANCANG").strip().upper()
        resolved_supplier = resolve_target_supplier(sys_upper, supplier_code)

        adapter = AdapterFactory.get_adapter(sys_upper)
        items: List[StandardInventoryItem] = adapter.fetch_inventory(
            warehouse_code=target_warehouse_code,
            supplier_code=resolved_supplier
        )
        if sys_upper == "LOCAD":
            self._ensure_locad_supplier()
        if not items:
            logger.info(f"No items fetched for {sys_upper} WH={target_warehouse_code}, Supplier={resolved_supplier}")
            return 0

        return self.save_target_items(sys_upper, items)

    def save_target_items(self, target_system: str, items: List[StandardInventoryItem]) -> int:
        """批量更新/插入下游海外仓库存数据 (UPSERT机制，并自动关联海外仓商品主档补全商品名称)"""
        if not items:
            return 0

        sys_upper = (target_system or "YUANCANG").strip().upper()
        now = datetime.now()

        # 收集无商品名称的 SKU，自动从当前海外仓系统的 TargetProduct 主档（及马帮 SKU 主档兜底）补全品名
        missing_name_skus = list({it.sku for it in items if it.sku and not it.sku_name})
        tp_name_map: Dict[Tuple[str, str], str] = {}
        mb_name_map: Dict[str, str] = {}
        if missing_name_skus:
            from sqlalchemy import or_
            tp_rows = self.db.query(
                TargetProduct.supplier_code,
                TargetProduct.customer_sku,
                TargetProduct.product_sku,
                TargetProduct.product_cn_name,
                TargetProduct.product_name
            ).filter(
                TargetProduct.system_code == sys_upper,
                or_(
                    TargetProduct.customer_sku.in_(missing_name_skus),
                    TargetProduct.product_sku.in_(missing_name_skus)
                )
            ).all()
            for supplier, c_sku, p_sku, cn_name, en_name in tp_rows:
                best_name = (cn_name or en_name or "").strip()
                if best_name:
                    if c_sku:
                        tp_name_map[(supplier, c_sku)] = best_name
                    if p_sku:
                        tp_name_map[(supplier, p_sku)] = best_name

            still_missing = list({it.sku for it in items if not it.sku_name and (resolve_target_supplier(sys_upper, it.supplier_code), it.sku) not in tp_name_map})
            if still_missing:
                mb_rows = self.db.query(
                    MabangSkuMaster.stock_sku,
                    MabangSkuMaster.name_cn
                ).filter(
                    MabangSkuMaster.stock_sku.in_(still_missing)
                ).all()
                for s_sku, name_cn in mb_rows:
                    if s_sku and name_cn:
                        mb_name_map[s_sku] = name_cn.strip()

        for item in items:
            raw_str = json.dumps(item.raw_data, ensure_ascii=False) if item.raw_data else None
            resolved_supplier = resolve_target_supplier(sys_upper, item.supplier_code)
            resolved_sku_name = item.sku_name or tp_name_map.get((resolved_supplier, item.sku)) or mb_name_map.get(item.sku) or ""

            stmt = insert(TargetInventory).values(
                supplier_code=resolved_supplier,
                system_code=sys_upper,
                warehouse_code=item.warehouse_code,
                warehouse_name=item.warehouse_name,
                country=item.country,
                target_sku=item.sku,
                sku_name=resolved_sku_name,
                in_warehouse=item.in_warehouse_quantity,
                inventory=item.stock_quantity,
                available=item.available_quantity,
                occupy=item.occupy_quantity,
                unshipped=item.unshipped_quantity,
                prepare=item.transit_quantity,
                wait_shelf=item.wait_shelf_quantity,
                is_locked=item.is_locked,
                raw_data=raw_str,
                sync_time=now
            )
            on_duplicate_stmt = stmt.on_duplicate_key_update(
                warehouse_name=stmt.inserted.warehouse_name,
                country=stmt.inserted.country,
                sku_name=stmt.inserted.sku_name,
                in_warehouse=stmt.inserted.in_warehouse,
                inventory=stmt.inserted.inventory,
                available=stmt.inserted.available,
                occupy=stmt.inserted.occupy,
                unshipped=stmt.inserted.unshipped,
                prepare=stmt.inserted.prepare,
                wait_shelf=stmt.inserted.wait_shelf,
                is_locked=stmt.inserted.is_locked,
                raw_data=stmt.inserted.raw_data,
                sync_time=now
            )
            self.db.execute(on_duplicate_stmt)

        self.db.commit()
        return len(items)

    def sync_target_system_all_warehouses(self, target_system: str, supplier_code: Optional[str] = None) -> Dict[str, Any]:
        """
        同步指定海外仓系统下客户已开通的所有海外仓库存
        - YUANCANG 默认供应商 SUP_USMILE_01
        - ZTO_AP 默认供应商 SUP_ZTO_AP_01
        """
        sys_upper = (target_system or "YUANCANG").strip().upper()
        resolved_supplier = resolve_target_supplier(sys_upper, supplier_code)

        adapter = AdapterFactory.get_adapter(sys_upper)
        warehouses = adapter.get_customer_warehouses() if hasattr(adapter, "get_customer_warehouses") else []
        total = 0
        details = []
        errors = []
        for w in warehouses:
            wh_code = w.get("code")
            if not wh_code:
                continue
            try:
                cnt = self.sync_target_inventory(sys_upper, wh_code, resolved_supplier)
                total += cnt
                details.append({
                    "system_code": sys_upper,
                    "supplier_code": resolved_supplier,
                    "warehouse_code": wh_code,
                    "warehouse_name": w.get("name"),
                    "count": cnt
                })
            except Exception as e:
                err_msg = f"Failed syncing {sys_upper} WH {wh_code} ({resolved_supplier}): {str(e)}"
                logger.error(err_msg)
                errors.append(err_msg)

        return {
            "system_code": sys_upper,
            "supplier_code": resolved_supplier,
            "total_synced": total,
            "details": details,
            "errors": errors
        }

    def sync_all_active_warehouses(self) -> Dict[str, Any]:
        """
        全量执行定时同步：
        1. 增量/全量同步马帮 ERP 最新源库存并入库 (供应商 SUP_MABANG)
        2. 遍历 active 的仓库映射表，同步对应下游海外仓库存
        3. 自动补齐同步元仓 (YUANCANG / SUP_USMILE_01) 与中通亚太 (ZTO_AP / SUP_ZTO_AP_01) 所有已开通仓库源库存，互不干扰
        """
        results = {
            "mabang_synced": 0,
            "mabang_daily_synced": 0,
            "mabang_backfill_synced": 0,
            "mabang_backfill_sku_count": 0,
            "target_synced": 0,
            "yuancang_synced": 0,
            "zto_ap_synced": 0,
            "locad_synced": 0,
            "mapping_count": 0,
            "errors": []
        }

        # 1. 首先全量同步马帮 ERP 当天最新库存数据
        try:
            daily_count = self.sync_mabang_inventory("", "SUP_MABANG")
            results["mabang_daily_synced"] = daily_count
            results["mabang_synced"] = daily_count
            logger.info(f"Mabang full inventory synced: {results['mabang_synced']} items")
        except Exception as e:
            err_msg = f"Failed full syncing Mabang: {str(e)}"
            logger.error(err_msg)
            results["errors"].append(err_msg)

        synced_wh_set = set()

        # 2. 遍历映射表同步下游各海外仓
        mappings = self.db.query(WarehouseMapping).filter(WarehouseMapping.is_active == 1).all()
        results["mapping_count"] = len(mappings)
        for m in mappings:
            sys_code = (m.target_system or "YUANCANG").strip().upper()
            wh_code = (m.target_warehouse_code or "").strip()
            sup_code = m.supplier_code
            try:
                sup_code = resolve_target_supplier(sys_code, sup_code)
                c2 = self.sync_target_inventory(sys_code, wh_code, sup_code)
                results["target_synced"] += c2
                if sys_code == "YUANCANG":
                    results["yuancang_synced"] += c2
                elif sys_code == "ZTO_AP":
                    results["zto_ap_synced"] += c2
                elif sys_code == "LOCAD":
                    results["locad_synced"] += c2
                synced_wh_set.add((sys_code, wh_code.upper(), sup_code))
            except Exception as e:
                err_msg = f"Failed syncing {sys_code} WH {wh_code} Supplier {sup_code}: {str(e)}"
                logger.error(err_msg)
                results["errors"].append(err_msg)

        # 3. 遍历 YUANCANG 与 ZTO_AP 的全部已开通仓库，同步尚未在映射表中覆盖的海外仓源库存
        for source in warehouse_sources():
            if not source["enabled"]:
                continue
            sys_code, sup_code = source["system_code"], source["supplier_code"]
            try:
                adapter = AdapterFactory.get_adapter(sys_code)
                warehouses = adapter.get_customer_warehouses() if hasattr(adapter, "get_customer_warehouses") else []
                for w in warehouses:
                    wh_code = str(w.get("code") or "").strip()
                    if not wh_code:
                        continue
                    key = (sys_code, wh_code.upper(), sup_code)
                    if key in synced_wh_set:
                        continue
                    try:
                        c_extra = self.sync_target_inventory(sys_code, wh_code, sup_code)
                        results["target_synced"] += c_extra
                        if sys_code == "YUANCANG":
                            results["yuancang_synced"] += c_extra
                        elif sys_code == "ZTO_AP":
                            results["zto_ap_synced"] += c_extra
                        elif sys_code == "LOCAD":
                            results["locad_synced"] += c_extra
                        synced_wh_set.add(key)
                    except Exception as wh_err:
                        err_msg = f"Failed syncing {sys_code} WH {wh_code} Supplier {sup_code}: {str(wh_err)}"
                        logger.error(err_msg)
                        results["errors"].append(err_msg)
            except Exception as sys_err:
                err_msg = f"Failed discovering warehouses for {sys_code}: {str(sys_err)}"
                logger.error(err_msg)
                results["errors"].append(err_msg)

        # 4. 针对下游海外仓在库 SKU 与映射表 SKU，按 stockSkus 分批补齐马帮源库存
        # （解决马帮 stock-get-stock-quantity 按当天 updateTime 仅返回当日有出入库变动商品、导致历史静态库存 SKU 漏同步的问题）
        try:
            tg_skus = {r[0] for r in self.db.query(TargetInventory.target_sku).distinct().all() if r[0]}
            sku_maps = self.db.query(SkuMapping).filter(SkuMapping.is_active == 1).all()
            mapped_mb_skus = {m.mabang_sku for m in sku_maps if m.mabang_sku}
            tp_cust_skus = {r[0] for r in self.db.query(TargetProduct.customer_sku).distinct().all() if r[0]}
            tp_prod_skus = {r[0] for r in self.db.query(TargetProduct.product_sku).distinct().all() if r[0]}
            existing_mb_skus = {r[0] for r in self.db.query(MabangInventory.sku).distinct().all() if r[0]}

            # 所有海外仓活跃库存 SKU + 映射表马帮 SKU + 尚未同步进马帮库存表的海外仓商品主档 SKU
            backfill_skus = sorted((tg_skus | mapped_mb_skus) | ((tp_cust_skus | tp_prod_skus) - existing_mb_skus))
            results["mabang_backfill_sku_count"] = len(backfill_skus)
            if backfill_skus:
                extra_mb_count = self.sync_mabang_inventory_by_skus(
                    skus=backfill_skus,
                    warehouse_id="",
                    supplier_code="SUP_MABANG",
                    batch_size=50
                )
                results["mabang_backfill_synced"] = extra_mb_count
                results["mabang_synced"] += extra_mb_count
                logger.info(
                    f"Mabang SKU backfill synced: {extra_mb_count} warehouse-sku records for {len(backfill_skus)} target/mapped SKUs"
                )
        except Exception as bf_err:
            err_msg = f"Failed backfilling Mabang inventory by target SKUs: {str(bf_err)}"
            logger.error(err_msg)
            results["errors"].append(err_msg)

        return results

    def sync_mabang_sku_master(
        self,
        sales_sku: Optional[str] = None,
        stock_sku: Optional[str] = None,
        stock_sku_list: Optional[Union[List[str], str]] = None,
        days_back: int = 30,
        start_time: Optional[str] = None,
        end_time: Optional[str] = None,
        time_field: str = "updateTime",
        api_type: str = "stock-do-search-sku-list-new"
    ) -> Dict[str, Any]:
        """
        同步马帮 SKU 主档数据
        默认直接调用已开通权限的 stock-do-search-sku-list-new 接口
        支持按单个 stockSku、多个 stockSkuList，或时间范围查询
        如果时间跨度超过30天（例如从2021年开始回溯），系统自动按每28天切片循环分段同步
        UPSERT 到 mabang_sku_master 表
        """
        adapter = AdapterFactory.get_adapter("MABANG")
        now = datetime.now()

        # 整理 SKU 传参
        query_sku = stock_sku or sales_sku
        query_sku_list = stock_sku_list

        # 如果 query_sku 中包含换行或逗号，自动升级为 query_sku_list
        if query_sku and ("," in query_sku or "\n" in query_sku or "\r" in query_sku or " " in query_sku):
            tokens = [t.strip() for t in query_sku.replace("\r\n", ",").replace("\n", ",").replace(" ", ",").split(",") if t.strip()]
            if len(tokens) > 1:
                query_sku_list = tokens
                query_sku = None
            elif len(tokens) == 1:
                query_sku = tokens[0]

        total_saved = 0
        total_fetched = 0
        used_api = api_type

        # 如果指定了特定 SKU，直接单次查，不需要时间参数
        if query_sku or query_sku_list:
            cursor = None
            page = 1
            rows_per_page = 50
            while True:
                res = adapter.query_sales_sku(
                    sales_sku=query_sku,
                    stock_sku_list=query_sku_list,
                    page=page,
                    rows_per_page=rows_per_page,
                    cursor=cursor,
                    api_type=api_type
                )
                if not res or (res.get("code") != 200 and res.get("code") != "200"):
                    logger.warning(f"Failed to query Mabang SKU master: {res}")
                    return {
                        "status": "error",
                        "message": f"马帮接口返回异常: {res.get('message') if res else '无响应'}",
                        "total_fetched": total_fetched,
                        "total_saved": total_saved
                    }
                data_obj = res.get("data")
                items = []
                if isinstance(data_obj, dict):
                    items = data_obj.get("data") or []
                elif isinstance(data_obj, list):
                    items = data_obj

                if not items:
                    break

                for item in items:
                    self._save_single_sku_master(item)
                    total_saved += 1
                total_fetched += len(items)

                next_cursor = data_obj.get("nextCursor") if isinstance(data_obj, dict) else None
                if not next_cursor or next_cursor == cursor:
                    break
                cursor = next_cursor

            # 同步完成后，自动关联刷新 mabang_inventory 中对应 stock_sku 的品名
            try:
                from sqlalchemy import text
                self.db.execute(text("""
                    UPDATE mabang_inventory mi
                    JOIN mabang_sku_master msm ON mi.sku = msm.stock_sku
                    SET mi.sku_name = msm.name_cn
                    WHERE msm.name_cn IS NOT NULL AND msm.name_cn != ''
                """))
                self.db.commit()
            except Exception as e:
                logger.warning(f"Failed to auto-update mabang_inventory sku_name from sku_master: {e}")

            return {
                "status": "success",
                "total_fetched": total_fetched,
                "total_saved": total_saved,
                "api_used": api_type,
                "fallback_used": False
            }

        # 针对时间范围同步：计算起止时间
        if start_time:
            # 格式化起始时间
            if len(start_time) == 10:
                dt_start = datetime.strptime(start_time, "%Y-%m-%d")
            else:
                dt_start = datetime.strptime(start_time[:19], "%Y-%m-%d %H:%M:%S")
        else:
            safe_days = min(days_back, 28)
            dt_start = now - timedelta(days=safe_days)

        if end_time:
            if len(end_time) == 10:
                dt_end = datetime.strptime(end_time + " 23:59:59", "%Y-%m-%d %H:%M:%S")
            else:
                dt_end = datetime.strptime(end_time[:19], "%Y-%m-%d %H:%M:%S")
        else:
            dt_end = now

        # 按 28 天切片生成时间区间
        intervals = []
        cur_start = dt_start
        while cur_start < dt_end:
            cur_end = cur_start + timedelta(days=28)
            if cur_end > dt_end:
                cur_end = dt_end
            intervals.append((
                cur_start.strftime("%Y-%m-%d 00:00:00"),
                cur_end.strftime("%Y-%m-%d 23:59:59")
            ))
            cur_start = cur_end + timedelta(seconds=1)

        logger.info(f"Mabang SKU sync time intervals count: {len(intervals)}, from {dt_start} to {dt_end}")

        for s_str, e_str in intervals:
            cursor = None
            while True:
                # 根据 time_field 区分按修改时间还是创建时间
                t_mod_start = s_str if time_field == "updateTime" else None
                t_mod_end = e_str if time_field == "updateTime" else None
                t_crt_start = s_str if time_field == "createTime" else None
                t_crt_end = e_str if time_field == "createTime" else None

                res = adapter.query_sales_sku(
                    time_modify_start=t_mod_start,
                    time_modify_end=t_mod_end,
                    time_created_start=t_crt_start,
                    time_created_end=t_crt_end,
                    cursor=cursor,
                    api_type=api_type
                )
                if not res or (res.get("code") != 200 and res.get("code") != "200"):
                    logger.warning(f"Failed to query Mabang SKU master in [{s_str} - {e_str}]: {res}")
                    break

                data_obj = res.get("data")
                items = []
                if isinstance(data_obj, dict):
                    items = data_obj.get("data") or []
                elif isinstance(data_obj, list):
                    items = data_obj

                if not items:
                    break

                for item in items:
                    self._save_single_sku_master(item)
                    total_saved += 1
                total_fetched += len(items)

                next_cursor = data_obj.get("nextCursor") if isinstance(data_obj, dict) else None
                if not next_cursor or next_cursor == cursor:
                    break
                cursor = next_cursor

        # 切片同步完成后，自动关联刷新 mabang_inventory 中对应 stock_sku 的品名
        try:
            from sqlalchemy import text
            self.db.execute(text("""
                UPDATE mabang_inventory mi
                JOIN mabang_sku_master msm ON mi.sku = msm.stock_sku
                SET mi.sku_name = msm.name_cn
                WHERE msm.name_cn IS NOT NULL AND msm.name_cn != ''
            """))
            self.db.commit()
        except Exception as e:
            logger.warning(f"Failed to auto-update mabang_inventory sku_name from sku_master: {e}")

        return {
            "status": "success",
            "total_fetched": total_fetched,
            "total_saved": total_saved,
            "intervals_count": len(intervals),
            "api_used": api_type,
            "fallback_used": False
        }

    def _save_single_sku_master(self, item: Dict[str, Any]):
        """保存单条马帮主档到数据库 (UPSERT)"""
        stock_sku = str(item.get("stockSku") or item.get("salesSku") or "").strip()
        if not stock_sku:
            return

        virtual_skus = parse_virtual_skus(item)

        name_cn = item.get("nameCN") or item.get("name")
        name_en = item.get("nameEN")
        parent_cat = item.get("parentCategoryName")
        cat_name = item.get("categoryName")
        category_name = parent_cat if (parent_cat and parent_cat != "/") else cat_name

        def safe_float(val, default=0.0):
            try:
                return float(val) if val is not None and str(val).strip() != "" else default
            except (ValueError, TypeError):
                return default

        default_cost = safe_float(item.get("defaultCost"))
        sale_price = safe_float(item.get("salePrice"))
        weight = safe_float(item.get("weight"))
        length = safe_float(item.get("length"))
        width = safe_float(item.get("width"))
        height = safe_float(item.get("height"))
        status = str(item.get("status") or "")
        has_battery = str(item.get("hasBattery") or "")

        def parse_dt(dt_str):
            if not dt_str:
                return None
            try:
                return datetime.strptime(str(dt_str).strip()[:19], "%Y-%m-%d %H:%M:%S")
            except Exception:
                return None

        time_created = parse_dt(item.get("timeCreated"))
        time_modify = parse_dt(item.get("timeModify") or item.get("lastTime"))

        # 图片地址与属性
        stock_picture = item.get("stockPicture") or item.get("salePicture")
        original_sku = item.get("originalSku")
        brand_name = item.get("brandName") or item.get("parentBrandName")
        charged_property = item.get("chargedproperty")
        is_tort = item.get("isTort")
        is_new_type = item.get("isNewType")

        raw_str = json.dumps(item, ensure_ascii=False)

        existing = self.db.query(MabangSkuMaster).filter(MabangSkuMaster.stock_sku == stock_sku).populate_existing().with_for_update().first()
        if existing:
            existing.sales_sku = item.get("salesSku") or existing.sales_sku
            existing.name_cn = name_cn or existing.name_cn
            existing.name_en = name_en or existing.name_en
            existing.category_name = category_name or existing.category_name
            existing.brand_name = brand_name or existing.brand_name
            existing.original_sku = original_sku or existing.original_sku
            existing.default_cost = default_cost
            existing.sale_price = sale_price
            existing.weight = weight
            existing.length = length
            existing.width = width
            existing.height = height
            if has_battery:
                try:
                    existing.has_battery = int(has_battery) if str(has_battery).isdigit() else existing.has_battery
                except Exception:
                    pass
            if is_tort:
                try:
                    existing.is_tort = int(is_tort) if str(is_tort).isdigit() else existing.is_tort
                except Exception:
                    pass
            try:
                existing.status = int(status) if status.isdigit() else 1
            except Exception:
                existing.status = 1
            existing.picture_url = stock_picture or existing.picture_url
            if time_created:
                existing.time_created = time_created
            if time_modify:
                existing.time_modify = time_modify
            existing.raw_data = raw_str
            existing.sync_time = datetime.now()
        else:
            sku_obj = MabangSkuMaster(
                stock_sku=stock_sku,
                sales_sku=item.get("salesSku"),
                name_cn=name_cn,
                name_en=name_en,
                category_name=category_name,
                brand_name=brand_name,
                original_sku=original_sku,
                default_cost=default_cost,
                sale_price=sale_price,
                weight=weight,
                length=length,
                width=width,
                height=height,
                status=int(status) if status.isdigit() else 1,
                has_battery=int(has_battery) if str(has_battery).isdigit() else 2,
                is_tort=int(is_tort) if str(is_tort).isdigit() else 2,
                picture_url=stock_picture,
                time_created=time_created,
                time_modify=time_modify,
                raw_data=raw_str,
                sync_time=datetime.now()
            )
            self.db.add(sku_obj)
            existing = sku_obj
        try:
            self.db.flush()
            update_virtual_skus(self.db, existing.id, virtual_skus)
            self.db.commit()
        except Exception:
            self.db.rollback()
            raise

    def _ensure_locad_supplier(self):
        from config.settings import settings
        stmt = insert(Supplier).values(supplier_code=settings.locad.supplier_code, supplier_name=settings.locad.supplier_name, status=1)
        self.db.execute(stmt.on_duplicate_key_update(supplier_code=stmt.inserted.supplier_code))
        self.db.commit()

    def sync_target_products(self, target_system: str = "YUANCANG", supplier_code: Optional[str] = None, customer_sku: Optional[str] = None, warehouse_code: Optional[str] = None, update_time_from: Optional[str] = None) -> Dict[str, Any]:
        """
        同步下游海外仓商品主档 (支持多供应商、多海外仓系统扩展)
        """
        target_system = target_system.strip().upper()
        supplier_code = resolve_target_supplier(target_system, supplier_code)
        adapter = AdapterFactory.get_adapter(target_system)
        if not hasattr(adapter, "fetch_products"):
            raise NotImplementedError(f"Adapter {target_system} does not implement fetch_products")

        items: List[StandardProductItem] = adapter.fetch_products(
            supplier_code=supplier_code,
            customer_sku=customer_sku,
            warehouse_code=warehouse_code,
            update_time_from=update_time_from
        )
        if target_system == "LOCAD":
            self._ensure_locad_supplier()
        if not items:
            return {"status": "success", "total_fetched": 0, "total_saved": 0}

        saved_count = self.save_target_products(items)
        return {
            "status": "success",
            "total_fetched": len(items),
            "total_saved": saved_count
        }

    def save_target_products(self, items: List[StandardProductItem]) -> int:
        """批量保存海外仓商品主档 (UPSERT)"""
        if not items:
            return 0

        now = datetime.now()
        count = 0

        for item in items:
            raw_str = json.dumps(item.raw_data, ensure_ascii=False) if item.raw_data else None

            def parse_dt(val):
                if not val:
                    return None
                try:
                    return datetime.strptime(str(val).strip()[:19], "%Y-%m-%d %H:%M:%S")
                except Exception:
                    return None

            c_time = parse_dt(item.create_time)
            u_time = parse_dt(item.update_time)

            stmt = insert(TargetProduct).values(
                supplier_code=item.supplier_code,
                system_code=item.system_code.upper(),
                product_id=item.product_id,
                customer_sku=item.customer_sku,
                product_sku=item.product_sku,
                product_name=item.product_name,
                product_cn_name=item.product_cn_name,
                category_id=item.category_id,
                category_name=item.category_name,
                brand_name=item.brand_name,
                product_model=item.product_model,
                product_attr=item.product_attr,
                product_type=item.product_type,
                unit=item.unit,
                status=item.status,
                status_description=item.status_description,
                main_warehouse_code=item.main_warehouse_code,
                main_warehouse_name=item.main_warehouse_name,
                ref_cost_price=item.ref_cost_price,
                ean=item.ean,
                length=item.length,
                width=item.width,
                height=item.height,
                weight=item.weight,
                package_length=item.package_length,
                package_width=item.package_width,
                package_height=item.package_height,
                package_weight=item.package_weight,
                create_time=c_time,
                update_time=u_time,
                raw_data=raw_str,
                sync_time=now
            )

            on_duplicate_stmt = stmt.on_duplicate_key_update(
                product_id=stmt.inserted.product_id,
                product_sku=stmt.inserted.product_sku,
                product_name=stmt.inserted.product_name,
                product_cn_name=stmt.inserted.product_cn_name,
                category_id=stmt.inserted.category_id,
                category_name=stmt.inserted.category_name,
                brand_name=stmt.inserted.brand_name,
                product_model=stmt.inserted.product_model,
                product_attr=stmt.inserted.product_attr,
                product_type=stmt.inserted.product_type,
                unit=stmt.inserted.unit,
                status=stmt.inserted.status,
                status_description=stmt.inserted.status_description,
                main_warehouse_code=stmt.inserted.main_warehouse_code,
                main_warehouse_name=stmt.inserted.main_warehouse_name,
                ref_cost_price=stmt.inserted.ref_cost_price,
                ean=stmt.inserted.ean,
                length=stmt.inserted.length,
                width=stmt.inserted.width,
                height=stmt.inserted.height,
                weight=stmt.inserted.weight,
                package_length=stmt.inserted.package_length,
                package_width=stmt.inserted.package_width,
                package_height=stmt.inserted.package_height,
                package_weight=stmt.inserted.package_weight,
                create_time=stmt.inserted.create_time,
                update_time=stmt.inserted.update_time,
                raw_data=stmt.inserted.raw_data,
                sync_time=stmt.inserted.sync_time
            )

            self.db.execute(on_duplicate_stmt)
            count += 1

        self.db.commit()
        return count

    def save_mabang_fulfilled_shipments_batch(self, raw_items: List[Dict[str, Any]], batch_size: int = 200) -> int:
        """
        高性能批量保存/更新马帮亚马逊配送货件报告 (Batch Upsert)
        采用单次批量 MySQL ON DUPLICATE KEY UPDATE，大幅减少数据库往返与事务耗时
        :param raw_items: 接口返回的原始数据字典列表
        :param batch_size: 批量写入批次大小
        :return: 成功保存/更新的记录数
        """
        if not raw_items:
            return 0

        now = datetime.now()

        def _parse_dt(val: Any) -> Optional[datetime]:
            if not val or str(val).strip() in ("", "None", "null", "0000-00-00 00:00:00"):
                return None
            s = str(val).strip()
            if "T" in s:
                try:
                    clean_s = s.replace("Z", "+00:00")
                    dt = datetime.fromisoformat(clean_s)
                    if dt.tzinfo:
                        dt = dt.astimezone()
                        dt = dt.replace(tzinfo=None)
                    return dt
                except Exception:
                    pass
            for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
                try:
                    return datetime.strptime(s, fmt)
                except ValueError:
                    pass
            return None

        def _safe_str(val: Any, max_len: Optional[int] = None) -> Optional[str]:
            if val is None:
                return None
            s = str(val).strip()
            if not s:
                return None
            if max_len and len(s) > max_len:
                return s[:max_len]
            return s

        def _safe_num(val: Any, default: float = 0.0) -> float:
            if val is None:
                return default
            try:
                return float(val)
            except (ValueError, TypeError):
                return default

        def _safe_int(val: Any, default: int = 0) -> int:
            if val is None:
                return default
            try:
                return int(val)
            except (ValueError, TypeError):
                return default

        rows_to_insert = []
        seen_keys = set()

        for item in raw_items:
            ship_item_id = _safe_str(item.get("shipment_item_id"), 128)
            amz_order_id = _safe_str(item.get("amazon_order_id"), 128)
            ship_id = _safe_str(item.get("shipment_id"), 128)
            sku_val = _safe_str(item.get("sku"), 128)

            # 唯一主键兜底处理
            if not ship_item_id:
                if amz_order_id and ship_id:
                    ship_item_id = f"{amz_order_id}_{ship_id}_{sku_val or 'item'}"
                else:
                    continue

            # 去重防止同一批次内存在相同 shipment_item_id 导致 MySQL 批处理报 Cardinality 异常
            if ship_item_id in seen_keys:
                continue
            seen_keys.add(ship_item_id)

            purchase_dt = _parse_dt(item.get("purchase_date_2")) or _parse_dt(item.get("purchase_date"))
            payments_dt = _parse_dt(item.get("payments_date_2")) or _parse_dt(item.get("payments_date"))
            shipment_dt = _parse_dt(item.get("shipment_date_2")) or _parse_dt(item.get("shipment_date"))
            reporting_dt = _parse_dt(item.get("reporting_date_2")) or _parse_dt(item.get("reporting_date"))
            estimated_arrival_dt = _parse_dt(item.get("estimated_arrival_date_2")) or _parse_dt(item.get("estimated_arrival_date"))
            create_dt = _parse_dt(item.get("create_time"))
            site_shipment_dt = _parse_dt(item.get("site_shipment_date"))

            shop_id_val = _safe_str(item.get("shopId") or item.get("fba_warehouse_id") or item.get("fbawarehouseid"), 64)

            try:
                raw_json = json.dumps(item, ensure_ascii=False)
            except Exception:
                raw_json = None

            row = {
                "shipment_item_id": ship_item_id,
                "shipment_id": ship_id,
                "amazon_order_id": amz_order_id or "",
                "merchant_order_id": _safe_str(item.get("merchant_order_id"), 128),
                "amazon_order_item_id": _safe_str(item.get("amazon_order_item_id"), 128),
                "merchant_order_item_id": _safe_str(item.get("merchant_order_item_id"), 128),
                "sku": sku_val,
                "local_sku": _safe_str(item.get("localSku") or item.get("local_sku"), 128),
                "product_name": _safe_str(item.get("product_name")),
                "title": _safe_str(item.get("title"), 500),
                "quantity_shipped": _safe_int(item.get("quantity_shipped"), 0),
                "currency": _safe_str(item.get("currency"), 32),
                "item_price": _safe_num(item.get("item_price"), 0.0),
                "item_tax": _safe_num(item.get("item_tax"), 0.0),
                "shipping_price": _safe_num(item.get("shipping_price"), 0.0),
                "shipping_tax": _safe_num(item.get("shipping_tax"), 0.0),
                "gift_wrap_price": _safe_num(item.get("gift_wrap_price"), 0.0),
                "gift_wrap_tax": _safe_num(item.get("gift_wrap_tax"), 0.0),
                "item_promotion_discount": _safe_num(item.get("item_promotion_discount"), 0.0),
                "ship_promotion_discount": _safe_num(item.get("ship_promotion_discount"), 0.0),
                "carrier": _safe_str(item.get("carrier"), 128),
                "tracking_number": _safe_str(item.get("tracking_number"), 128),
                "ship_service_level": _safe_str(item.get("ship_service_level"), 64),
                "fulfillment_center_id": _safe_str(item.get("fulfillment_center_id"), 64),
                "fulfillment_channel": _safe_str(item.get("fulfillment_channel"), 64),
                "sales_channel": _safe_str(item.get("sales_channel"), 64),
                "fbawarehouseid": _safe_str(item.get("fbawarehouseid") or item.get("fba_warehouse_id"), 64),
                "shop_id": shop_id_val,
                "shop_name": _safe_str(item.get("shop_name"), 128),
                "amazonsite": _safe_str(item.get("amazonsite"), 32),
                "merchantid": _safe_str(item.get("merchantid"), 64),
                "is_shop_error": _safe_int(item.get("is_shop_error"), 0),
                "buyer_email": _safe_str(item.get("buyer_email"), 255),
                "buyer_name": _safe_str(item.get("buyer_name"), 255),
                "buyer_phone_number": _safe_str(item.get("buyer_phone_number"), 64),
                "recipient_name": _safe_str(item.get("recipient_name"), 255),
                "ship_address_1": _safe_str(item.get("ship_address_1"), 255),
                "ship_address_2": _safe_str(item.get("ship_address_2"), 255),
                "ship_address_3": _safe_str(item.get("ship_address_3"), 255),
                "ship_city": _safe_str(item.get("ship_city"), 128),
                "ship_state": _safe_str(item.get("ship_state"), 128),
                "ship_postal_code": _safe_str(item.get("ship_postal_code"), 64),
                "ship_country": _safe_str(item.get("ship_country"), 32),
                "ship_phone_number": _safe_str(item.get("ship_phone_number"), 64),
                "purchase_date": purchase_dt,
                "payments_date": payments_dt,
                "shipment_date": shipment_dt,
                "reporting_date": reporting_dt,
                "estimated_arrival_date": estimated_arrival_dt,
                "site_shipment_date": site_shipment_dt,
                "create_time": create_dt,
                "raw_data": raw_json,
                "sync_time": now
            }
            rows_to_insert.append(row)

        total_saved = 0
        # 分批写入
        for i in range(0, len(rows_to_insert), batch_size):
            chunk = rows_to_insert[i:i + batch_size]
            stmt = insert(MabangFulfilledShipment).values(chunk)
            update_dict = {
                c.name: stmt.inserted[c.name]
                for c in MabangFulfilledShipment.__table__.columns
                if c.name not in ("id", "shipment_item_id")
            }
            on_duplicate_stmt = stmt.on_duplicate_key_update(**update_dict)
            self.db.execute(on_duplicate_stmt)
            total_saved += len(chunk)

        self.db.commit()
        return total_saved

    def sync_mabang_fulfilled_shipments_window(
        self,
        start_shipment_date2: Optional[str] = None,
        end_shipment_date2: Optional[str] = None,
        start_payments_date2: Optional[str] = None,
        end_payments_date2: Optional[str] = None,
        shop_id: Optional[Union[int, str]] = None,
        max_pages: int = 1000,
        pre_page: int = 500,
        update_watermark: bool = False
    ) -> Dict[str, Any]:
        """
        在指定时间窗口内拉取并入库马帮亚马逊配送货件报告
        """
        adapter = AdapterFactory.get_adapter("MABANG")
        if not hasattr(adapter, "query_fulfilled_shipments_report_list"):
            return {"success": False, "message": "马帮适配器未实现 query_fulfilled_shipments_report_list 方法"}

        page = 1
        total_fetched = 0
        total_saved = 0
        total_count = None

        try:
            while page <= max_pages:
                res = adapter.query_fulfilled_shipments_report_list(
                    start_shipment_date2=start_shipment_date2,
                    end_shipment_date2=end_shipment_date2,
                    start_payments_date2=start_payments_date2,
                    end_payments_date2=end_payments_date2,
                    shop_id=shop_id,
                    page=page,
                    pre_page=pre_page
                )
                if not res or res.get("code") != 200:
                    err_msg = res.get("message") if res else "无响应"
                    logger.error(f"拉取配送货件报告第 {page} 页失败: {err_msg}")
                    return {
                        "success": False,
                        "message": f"第 {page} 页拉取失败: {err_msg}",
                        "total_fetched": total_fetched,
                        "total_saved": total_saved
                    }

                data_obj = res.get("data") or {}
                if total_count is None and "count" in data_obj:
                    try:
                        total_count = int(data_obj["count"])
                    except Exception:
                        pass

                raw_items = data_obj.get("list") or []
                if not raw_items:
                    break

                total_fetched += len(raw_items)
                saved_cnt = self.save_mabang_fulfilled_shipments_batch(raw_items)
                total_saved += saved_cnt

                logger.info(f"马帮配送货件窗口同步 [页码: {page}, 本页: {len(raw_items)}, 累计拉取: {total_fetched}, 远端总计: {total_count}]")

                if total_count is not None and page * pre_page >= total_count:
                    break

                page += 1
                time.sleep(0.05)

            watermark_advanced = None
            if update_watermark and end_shipment_date2 and str(end_shipment_date2).strip():
                watermark_advanced = str(end_shipment_date2).strip()
                self.set_system_config_value("mabang_fulfilled_shipments_sync_watermark", watermark_advanced)
                logger.info(f"指定时间窗口同步完成，已更新同步高水位线至: {watermark_advanced}")

            return {
                "success": True,
                "total_fetched": total_fetched,
                "total_saved": total_saved,
                "total_count": total_count,
                "pages_processed": page,
                "watermark_advanced_to": watermark_advanced
            }
        except Exception as e:
            logger.error(f"马帮配送货件窗口同步发生异常: {e}", exc_info=True)
            return {
                "success": False,
                "message": f"同步异常: {str(e)}",
                "total_fetched": total_fetched,
                "total_saved": total_saved
            }

    def sync_mabang_fulfilled_shipments_incremental_watermark(
        self,
        safety_buffer_seconds: int = 600,
        max_chunk_hours: int = 12,
        force_start_time: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        基于高水位线（Watermark）推进与防漏单安全缓冲机制的马帮亚马逊配送货件报告增量同步
        1. 寻找同步起始点：优先使用 force_start_time，否则读取数据库配置 'mabang_fulfilled_shipments_sync_watermark'，
           若未设定则读取起始基准时间 'mabang_fulfilled_shipments_initial_base_time'，若均未设定则默认回退到当前时刻前 24 小时。
        2. 防漏单安全重叠缓冲 (Safety Overlap Window)：
           查询起点 = 水位线时间 - safety_buffer_seconds (默认回退 10 分钟)，防止临界延迟导致的漏单（入库为幂等 upsert）。
        3. 平滑切片推进：
           若起始点距离当前时间跨度 > max_chunk_hours，系统自动分段连续切片滚动拉取并推进水位线，直到追齐最新时间。
        4. 持久化水位线：
           每个切片窗口同步成功后，实时将该切片对应的结束时间推进持久化至数据库 system_configs。
        """
        now = datetime.now()
        watermark_key = "mabang_fulfilled_shipments_sync_watermark"
        base_time_key = "mabang_fulfilled_shipments_initial_base_time"

        # 1. 确定起始时间点
        watermark_val = None
        if force_start_time and force_start_time.strip():
            watermark_val = force_start_time.strip()
        else:
            watermark_val = self.get_system_config_value(watermark_key)
            if not watermark_val or not watermark_val.strip():
                watermark_val = self.get_system_config_value(base_time_key)

        # 默认回退 24 小时
        if not watermark_val or not watermark_val.strip():
            default_start = now - timedelta(hours=24)
            watermark_val = default_start.strftime("%Y-%m-%d %H:%M:%S")
            logger.info(f"未找到马帮配送货件历史水位线与基准时间，采用默认起始点: {watermark_val}")

        try:
            cur_start_dt = datetime.strptime(watermark_val[:19], "%Y-%m-%d %H:%M:%S")
        except Exception:
            try:
                cur_start_dt = datetime.strptime(watermark_val[:10], "%Y-%m-%d")
            except Exception:
                cur_start_dt = now - timedelta(hours=24)

        target_end_dt = now
        if cur_start_dt >= target_end_dt:
            logger.info(f"当前配送货件水位线 {cur_start_dt} 已处于最新时刻，无需推进")
            return {
                "success": True,
                "message": "当前配送货件水位线已为最新，无需同步",
                "watermark_start": watermark_val,
                "watermark_end": watermark_val,
                "total_fetched": 0,
                "total_saved": 0,
                "slices_executed": 0
            }

        total_fetched = 0
        total_saved = 0
        slice_logs = []
        slices_cnt = 0

        chunk_start_dt = cur_start_dt
        while chunk_start_dt < target_end_dt:
            slices_cnt += 1
            chunk_end_dt = chunk_start_dt + timedelta(hours=max_chunk_hours)
            if chunk_end_dt > target_end_dt:
                chunk_end_dt = target_end_dt

            # 应用防漏单安全重叠缓冲
            actual_query_start_dt = chunk_start_dt - timedelta(seconds=safety_buffer_seconds)
            actual_start_str = actual_query_start_dt.strftime("%Y-%m-%d %H:%M:%S")
            actual_end_str = chunk_end_dt.strftime("%Y-%m-%d %H:%M:%S")

            logger.info(f"执行马帮配送货件增量切片 #{slices_cnt}: [Watermark {chunk_start_dt.strftime('%Y-%m-%d %H:%M:%S')} -> {chunk_end_dt.strftime('%Y-%m-%d %H:%M:%S')}] (实际查询范围: startShipmentDate2={actual_start_str}, endShipmentDate2={actual_end_str})")

            res = self.sync_mabang_fulfilled_shipments_window(
                start_shipment_date2=actual_start_str,
                end_shipment_date2=actual_end_str,
                pre_page=500,
                max_pages=1000
            )

            if not res.get("success"):
                err_msg = res.get("message", "同步窗口失败")
                logger.error(f"切片 #{slices_cnt} 配送货件同步失败: {err_msg}")
                return {
                    "success": False,
                    "message": f"在切片 {actual_start_str} ~ {actual_end_str} 增量拉取失败: {err_msg}",
                    "last_successful_watermark": chunk_start_dt.strftime("%Y-%m-%d %H:%M:%S"),
                    "total_fetched": total_fetched,
                    "total_saved": total_saved,
                    "slice_logs": slice_logs
                }

            f_cnt = res.get("total_fetched", 0)
            s_cnt = res.get("total_saved", 0)
            total_fetched += f_cnt
            total_saved += s_cnt

            # 推进持久化水位线
            adv_watermark_str = chunk_end_dt.strftime("%Y-%m-%d %H:%M:%S")
            self.set_system_config_value(watermark_key, adv_watermark_str)

            slice_log_entry = {
                "slice": slices_cnt,
                "window": f"{chunk_start_dt.strftime('%Y-%m-%d %H:%M:%S')} ~ {adv_watermark_str}",
                "fetched": f_cnt,
                "saved": s_cnt
            }
            slice_logs.append(slice_log_entry)
            logger.info(f"切片 #{slices_cnt} 同步成功，水位线已成功推进至: {adv_watermark_str} (本段拉取: {f_cnt}, 入库: {s_cnt})")

            chunk_start_dt = chunk_end_dt
            time.sleep(0.05)

        return {
            "success": True,
            "message": f"增量水位线同步成功推进完成，共执行 {slices_cnt} 个时间切片",
            "watermark_start": watermark_val,
            "watermark_end": chunk_start_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "total_fetched": total_fetched,
            "total_saved": total_saved,
            "slices_executed": slices_cnt,
            "slice_logs": slice_logs
        }


    def save_yuancang_stock_logs_batch(self, raw_logs: List[Dict[str, Any]]) -> int:
        """
        批量保存/更新元仓库存动态记录 (Batch Upsert)
        采用单次批量 MySQL ON DUPLICATE KEY UPDATE 保持幂等
        :param raw_logs: 接口返回的库存动态流水列表
        :return: 保存/更新成功的记录数量
        """
        if not raw_logs:
            return 0

        now = datetime.now()

        def _parse_dt(dt_val):
            if not dt_val or str(dt_val).strip() in ("", "None", "null", "0000-00-00 00:00:00"):
                return None
            s = str(dt_val).strip()
            for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
                try:
                    return datetime.strptime(s, fmt)
                except ValueError:
                    pass
            return None

        def _safe_str(val, max_len=None):
            if val is None:
                return None
            s = str(val).strip()
            if s in ("None", "null"):
                return None
            if max_len and len(s) > max_len:
                return s[:max_len]
            return s if s != "" else None

        def _safe_decimal(val):
            if val is None or str(val).strip() in ("", "None", "null"):
                return None
            try:
                return float(str(val).strip())
            except Exception:
                return None

        log_rows_map: Dict[str, Dict[str, Any]] = {}

        for it in raw_logs:
            log_id = _safe_str(it.get("id"), 64)
            if not log_id:
                continue

            try:
                raw_json_str = json.dumps(it, ensure_ascii=False)
            except Exception:
                raw_json_str = str(it)

            product_imgs = it.get("productImages")
            if isinstance(product_imgs, (list, dict)):
                product_imgs_str = json.dumps(product_imgs, ensure_ascii=False)
            elif product_imgs:
                product_imgs_str = str(product_imgs)
            else:
                product_imgs_str = None

            log_rows_map[log_id] = {
                "log_id": log_id,
                "warehouse_code": _safe_str(it.get("warehouseCode"), 64) or "",
                "warehouse_name": _safe_str(it.get("warehouseName"), 128),
                "custom_code": _safe_str(it.get("customCode"), 64),
                "customer_code": _safe_str(it.get("customerCode"), 64),
                "customer_name": _safe_str(it.get("customerName"), 128),
                "sku": _safe_str(it.get("sku"), 128),
                "customer_sku": _safe_str(it.get("customerSku"), 128) or "",
                "sku_name": _safe_str(it.get("skuName"), 255),
                "quantity": _safe_decimal(it.get("quantity")) or 0.0,
                "operate_type": _safe_str(it.get("operateType"), 64),
                "operate_type_code": _safe_str(it.get("operateTypeCode"), 32),
                "operate_sn": _safe_str(it.get("operateSn"), 128),
                "origin_order_sn": _safe_str(it.get("originOrderSn"), 128),
                "operator": _safe_str(it.get("operator"), 64),
                "remark": _safe_str(it.get("remark")),
                "product_link": _safe_str(it.get("productLink"), 500),
                "product_images": product_imgs_str,
                "operate_time": _parse_dt(it.get("operateTime")),
                "raw_data": raw_json_str,
                "sync_time": now
            }

        log_rows = list(log_rows_map.values())
        if not log_rows:
            return 0

        BATCH_CHUNK = 500
        saved_count = 0
        for i in range(0, len(log_rows), BATCH_CHUNK):
            chunk = log_rows[i:i + BATCH_CHUNK]
            insert_stmt = insert(YuancangStockLog).values(chunk)
            on_dup_stmt = insert_stmt.on_duplicate_key_update(
                warehouse_code=insert_stmt.inserted.warehouse_code,
                warehouse_name=insert_stmt.inserted.warehouse_name,
                custom_code=insert_stmt.inserted.custom_code,
                customer_code=insert_stmt.inserted.customer_code,
                customer_name=insert_stmt.inserted.customer_name,
                sku=insert_stmt.inserted.sku,
                customer_sku=insert_stmt.inserted.customer_sku,
                sku_name=insert_stmt.inserted.sku_name,
                quantity=insert_stmt.inserted.quantity,
                operate_type=insert_stmt.inserted.operate_type,
                operate_type_code=insert_stmt.inserted.operate_type_code,
                operate_sn=insert_stmt.inserted.operate_sn,
                origin_order_sn=insert_stmt.inserted.origin_order_sn,
                operator=insert_stmt.inserted.operator,
                remark=insert_stmt.inserted.remark,
                product_link=insert_stmt.inserted.product_link,
                product_images=insert_stmt.inserted.product_images,
                operate_time=insert_stmt.inserted.operate_time,
                raw_data=insert_stmt.inserted.raw_data,
                sync_time=now
            )
            self.db.execute(on_dup_stmt)
            saved_count += len(chunk)

        self.db.commit()
        return saved_count

    def get_yuancang_warehouse_codes(
        self,
        warehouse_code: Optional[str] = None,
        warehouse_codes: Optional[List[str]] = None
    ) -> List[str]:
        """
        获取元仓可用仓库列表：
        若指定了单个或列表则使用指定；若为空则自动通过元仓API、映射表及现有日志表汇总获取全量可用仓库编码。
        """
        if warehouse_code and str(warehouse_code).strip():
            return [str(warehouse_code).strip()]

        if warehouse_codes:
            cleaned = [str(w).strip() for w in warehouse_codes if str(w).strip()]
            if cleaned:
                return cleaned

        target_warehouses: List[str] = []
        try:
            adapter = AdapterFactory.get_adapter("YUANCANG")
            wh_list = adapter.get_customer_warehouses()
            for w in wh_list:
                c = w.get("code") or w.get("warehouseCode")
                if c:
                    target_warehouses.append(str(c).strip())
        except Exception as e:
            logger.warning(f"获取元仓仓库列表异常: {e}")

        if not target_warehouses:
            from models.entities import WarehouseMapping
            mappings = self.db.query(WarehouseMapping).filter(WarehouseMapping.system_code == "YUANCANG").all()
            target_warehouses = list(set([m.target_warehouse_code.strip() for m in mappings if m.target_warehouse_code and str(m.target_warehouse_code).strip()]))

        if not target_warehouses:
            try:
                from models.entities import YuancangStockLog
                from sqlalchemy import distinct
                existing_codes = self.db.query(distinct(YuancangStockLog.warehouse_code)).filter(YuancangStockLog.warehouse_code.isnot(None)).all()
                for (ec,) in existing_codes:
                    if ec and str(ec).strip():
                        target_warehouses.append(str(ec).strip())
            except Exception:
                pass

        seen = set()
        result = []
        for w in target_warehouses:
            if w not in seen:
                seen.add(w)
                result.append(w)
        return result

    def _sync_single_yuancang_stock_logs_window(
        self,
        warehouse_code: str,
        operate_time_from: str,
        operate_time_to: str,
        customer_skus: Optional[List[str]] = None,
        operate_type_codes: Optional[List[str]] = None,
        page_size: int = 100,
        max_pages: int = 2000
    ) -> Dict[str, Any]:
        """抓取单个元仓仓库指定窗口内的流水数据"""
        adapter = AdapterFactory.get_adapter("YUANCANG")
        if not hasattr(adapter, "query_stock_logs"):
            raise NotImplementedError("Yuancang adapter does not implement query_stock_logs")

        page = 1
        total_fetched = 0
        total_saved = 0

        while page <= max_pages:
            logger.info(f"拉取元仓库存动态记录: 仓库={warehouse_code}, 窗口 [{operate_time_from} -> {operate_time_to}], 页码={page}, 每页={page_size}")
            res = adapter.query_stock_logs(
                warehouse_code=warehouse_code,
                operate_time_from=operate_time_from,
                operate_time_to=operate_time_to,
                customer_skus=customer_skus,
                operate_type_codes=operate_type_codes,
                page=page,
                page_size=page_size
            )

            state = res.get("state")
            if state not in ("SUCCESS", "000001", "200", 200) and not res.get("data"):
                err_msg = res.get("msg") or res.get("message") or f"未知状态: {state}"
                logger.error(f"调用元仓库存动态记录接口失败 (仓库 {warehouse_code}): {err_msg}")
                return {
                    "success": False,
                    "message": f"元仓接口调用失败: {err_msg}",
                    "total_fetched": total_fetched,
                    "total_saved": total_saved
                }

            data_obj = res.get("data") or {}
            items = []
            actual_pre_page = page_size
            total_page = 1
            total_count = 0

            if isinstance(data_obj, dict):
                items = data_obj.get("list") or data_obj.get("data") or []
                total_count = int(data_obj.get("total") or 0)
                actual_pre_page = int(data_obj.get("prePage") or page_size or 100)
                if total_count > 0 and actual_pre_page > 0:
                    total_page = (total_count + actual_pre_page - 1) // actual_pre_page
                else:
                    total_page = int(data_obj.get("totalPage") or data_obj.get("total_page") or 1)
            elif isinstance(data_obj, list):
                items = data_obj
                total_count = len(items)
                total_page = 1
                actual_pre_page = page_size

            cur_len = len(items)
            total_fetched += cur_len

            saved = 0
            if cur_len > 0:
                saved = self.save_yuancang_stock_logs_batch(items)
                total_saved += saved

            logger.info(f"元仓仓库[{warehouse_code}] 第 {page}/{total_page} 页库存动态记录入库完成: 本页拉取 {cur_len} 条, 保存 {saved} 条 (总数据量: {total_count})")

            if page >= total_page or cur_len == 0 or cur_len < actual_pre_page:
                break
            page += 1
            time.sleep(0.05)

        return {
            "success": True,
            "total_fetched": total_fetched,
            "total_saved": total_saved,
            "pages_fetched": page,
            "warehouse_code": warehouse_code
        }

    def sync_yuancang_stock_logs_window(
        self,
        warehouse_code: Optional[str] = None,
        warehouse_codes: Optional[List[str]] = None,
        operate_time_from: str = "",
        operate_time_to: str = "",
        customer_skus: Optional[List[str]] = None,
        operate_type_codes: Optional[List[str]] = None,
        page_size: int = 100,
        max_pages: int = 2000,
        update_watermark: bool = False
    ) -> Dict[str, Any]:
        """
        同步指定时间窗口内的元仓库存动态记录 (支持单仓或自动遍历全量海外仓)
        注意：元仓 API 限制单次 operateTimeFrom 与 operateTimeTo 跨度不超过 10 天，且单仓查询时 warehouseCode 必填。
        当未指定 warehouse_code 时，系统会自动获取客户所有可用元仓海外仓并依次遍历拉取汇总。
        """
        target_warehouses = self.get_yuancang_warehouse_codes(
            warehouse_code=warehouse_code,
            warehouse_codes=warehouse_codes
        )

        if not target_warehouses:
            return {
                "success": False,
                "message": "未能获取到任何可用的元仓仓库编码(warehouseCode)，请先在系统维护仓库映射或确认元仓海外仓授权",
                "total_fetched": 0,
                "total_saved": 0
            }

        total_fetched = 0
        total_saved = 0
        total_pages = 0
        failed_warehouses = []

        for wh in target_warehouses:
            wh_res = self._sync_single_yuancang_stock_logs_window(
                warehouse_code=wh,
                operate_time_from=operate_time_from,
                operate_time_to=operate_time_to,
                customer_skus=customer_skus,
                operate_type_codes=operate_type_codes,
                page_size=page_size,
                max_pages=max_pages
            )
            if not wh_res.get("success"):
                failed_warehouses.append(f"{wh}({wh_res.get('message')})")
            total_fetched += wh_res.get("total_fetched", 0)
            total_saved += wh_res.get("total_saved", 0)
            total_pages += wh_res.get("pages_fetched", 0)

        # 若请求要求更新水位线且有结束时间，更新系统配置
        if update_watermark and operate_time_to and operate_time_to.strip():
            self.set_system_config_value(
                key="yuancang_stock_logs_sync_watermark",
                value=operate_time_to.strip(),
                description="元仓库存动态记录增量同步当前时间高水位线(下次执行起点)"
            )

        res_data = {
            "success": True if not failed_warehouses or total_fetched > 0 else False,
            "status": "success" if not failed_warehouses or total_fetched > 0 else "error",
            "total_fetched": total_fetched,
            "total_saved": total_saved,
            "pages_fetched": total_pages,
            "warehouse_code": warehouse_code or (",".join(target_warehouses) if len(target_warehouses) <= 3 else f"{len(target_warehouses)}个仓库"),
            "warehouses": target_warehouses,
            "operate_time_from": operate_time_from,
            "operate_time_to": operate_time_to
        }
        if failed_warehouses:
            res_data["warning"] = f"部分仓库同步异常: {'; '.join(failed_warehouses)}"
        return res_data

    def sync_yuancang_stock_logs_incremental_watermark(
        self,
        warehouse_codes: Optional[List[str]] = None,
        safety_buffer_seconds: int = 1800,
        max_chunk_days: int = 7,
        force_start_time: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        基于高水位线（Watermark）推进与防漏单安全缓冲机制的元仓库存动态记录增量同步：
        1. 寻找同步起始点：
           - 优先使用 force_start_time；
           - 否则读取数据库系统配置 'yuancang_stock_logs_sync_watermark'；
           - 若未设定则读取起始基准时间 'yuancang_stock_logs_initial_base_time'；
           - 若均未设定则默认回退到当前时刻前 7 天。
        2. 防漏单安全重叠缓冲 (Safety Overlap Window)：
           查询起点 = 水位线时间 - safety_buffer_seconds (默认回退 30 分钟 / 1800 秒)，
           防止元仓海外仓因时区结算、单据更新或事务提交造成的微小时间差导致临界漏单（单据入库基于 log_id 执行 MySQL ON DUPLICATE KEY UPDATE 幂等保存）。
        3. 突破元仓 API 单次时间跨度不超过 10 天限制（元仓硬性限制 operateTimeTo 必须早于起点后10天）：
           若起始点距离当前时间跨度 > max_chunk_days (默认 7 天)，系统自动切片滚动推进，直到追齐最新时间。
        4. 仓库维度全覆盖：
           元仓库存动态 API warehouseCode 为必填项，若未指定 warehouse_codes，则自动通过 get_customer_warehouses() 获取当前启用的全部仓库多仓同步。
        5. 持久化水位线：
           每个切片窗口下所有仓库同步成功后，实时将该切片结束时间推进持久化至数据库配置 yuancang_stock_logs_sync_watermark。
        """
        if max_chunk_days > 9:
            max_chunk_days = 9
        if max_chunk_days < 1:
            max_chunk_days = 1
        adapter = AdapterFactory.get_adapter("YUANCANG")
        now = datetime.now()

        # 1. 确定需要同步的元仓仓库列表
        target_warehouses = self.get_yuancang_warehouse_codes(warehouse_codes=warehouse_codes)

        if not target_warehouses:
            return {
                "success": False,
                "message": "未能获取到任何可用的元仓仓库编码(warehouseCode)，无法执行库存动态同步"
            }

        # 2. 确定同步起始点
        watermark_val = None
        if force_start_time and force_start_time.strip():
            watermark_val = force_start_time.strip()
        else:
            watermark_val = self.get_system_config_value("yuancang_stock_logs_sync_watermark")
            if not watermark_val or not watermark_val.strip():
                watermark_val = self.get_system_config_value("yuancang_stock_logs_initial_base_time")

        if not watermark_val or not watermark_val.strip():
            default_start = now - timedelta(days=7)
            watermark_val = default_start.strftime("%Y-%m-%d %H:%M:%S")
            logger.info(f"未找到元仓库存动态同步历史水位线与基准时间，采用默认起始点: {watermark_val}")

        try:
            cur_start_dt = datetime.strptime(watermark_val[:19], "%Y-%m-%d %H:%M:%S")
        except Exception:
            try:
                cur_start_dt = datetime.strptime(watermark_val[:10], "%Y-%m-%d")
            except Exception:
                cur_start_dt = now - timedelta(days=7)

        target_end_dt = now
        if cur_start_dt >= target_end_dt:
            logger.info(f"元仓库存动态当前水位线 {cur_start_dt} 已处于最新时刻，无需推进")
            return {
                "success": True,
                "message": "当前水位线已为最新，无需同步",
                "watermark_start": watermark_val,
                "watermark_end": watermark_val,
                "total_fetched": 0,
                "total_saved": 0,
                "slices_executed": 0,
                "warehouses": target_warehouses
            }

        total_fetched = 0
        total_saved = 0
        slice_logs = []
        slices_cnt = 0

        chunk_start_dt = cur_start_dt
        while chunk_start_dt < target_end_dt:
            slices_cnt += 1
            chunk_end_dt = chunk_start_dt + timedelta(days=max_chunk_days)
            if chunk_end_dt > target_end_dt:
                chunk_end_dt = target_end_dt

            # 应用防漏单安全重叠缓冲
            actual_query_start_dt = chunk_start_dt - timedelta(seconds=safety_buffer_seconds)
            actual_start_str = actual_query_start_dt.strftime("%Y-%m-%d %H:%M:%S")
            actual_end_str = chunk_end_dt.strftime("%Y-%m-%d %H:%M:%S")

            logger.info(f"执行元仓库存动态增量切片 #{slices_cnt}: [Watermark {chunk_start_dt.strftime('%Y-%m-%d %H:%M:%S')} -> {chunk_end_dt.strftime('%Y-%m-%d %H:%M:%S')}], 跨度查询: [{actual_start_str} -> {actual_end_str}], 覆盖仓库: {target_warehouses}")

            slice_fetched = 0
            slice_saved = 0
            failed_wh = []

            for wh_code in target_warehouses:
                res = self.sync_yuancang_stock_logs_window(
                    warehouse_code=wh_code,
                    operate_time_from=actual_start_str,
                    operate_time_to=actual_end_str
                )
                if not res.get("success"):
                    logger.warning(f"仓库[{wh_code}] 在切片 [{actual_start_str} -> {actual_end_str}] 同步异常: {res.get('message')}")
                    failed_wh.append(f"{wh_code}({res.get('message')})")
                else:
                    slice_fetched += res.get("total_fetched", 0)
                    slice_saved += res.get("total_saved", 0)

            total_fetched += slice_fetched
            total_saved += slice_saved
            log_desc = f"{actual_start_str[:10]}~{actual_end_str[:10]}: 拉取{slice_fetched}条/入库{slice_saved}条 (仓库数:{len(target_warehouses)})"
            if failed_wh:
                log_desc += f", 部分异常: {','.join(failed_wh[:2])}"
            slice_logs.append(log_desc)

            # 持久化高水位线到 chunk_end_dt
            new_watermark_str = chunk_end_dt.strftime("%Y-%m-%d %H:%M:%S")
            self.set_system_config_value(
                key="yuancang_stock_logs_sync_watermark",
                value=new_watermark_str,
                description="元仓库存动态记录增量同步当前时间高水位线(下次执行起点)"
            )

            chunk_start_dt = chunk_end_dt
            if chunk_start_dt < target_end_dt:
                time.sleep(0.3)

        return {
            "success": True,
            "watermark_start": watermark_val,
            "watermark_end": target_end_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "total_fetched": total_fetched,
            "total_saved": total_saved,
            "slices_executed": slices_cnt,
            "slice_logs": slice_logs,
            "warehouses": target_warehouses
        }

    def sync_yuancang_stock_logs_historical_sliced(
        self,
        start_date: str,
        end_date: Optional[str] = None,
        warehouse_codes: Optional[List[str]] = None,
        chunk_days: int = 7,
        customer_skus: Optional[List[str]] = None,
        operate_type_codes: Optional[List[str]] = None
    ) -> Dict[str, Any]:
        """
        补齐历史元仓库存动态流水（按 chunk_days <= 7 天滚动分段切片抓取）
        :param start_date: 历史起始日期，如 "2024-01-01"
        :param end_date: 历史结束日期，如为空则默认到当前时间
        :param chunk_days: 单次切片天数，必须 <= 9 天（规避元仓接口10天上限）
        """
        if chunk_days > 9:
            chunk_days = 9
        if chunk_days < 1:
            chunk_days = 1

        now = datetime.now()
        start_dt = datetime.strptime(start_date.strip()[:10], "%Y-%m-%d")
        if end_date and str(end_date).strip():
            end_dt = datetime.strptime(str(end_date).strip()[:10], "%Y-%m-%d")
            end_dt = end_dt.replace(hour=23, minute=59, second=59)
        else:
            end_dt = now

        if start_dt > end_dt:
            return {"success": False, "message": "开始时间不能晚于结束时间"}

        adapter = AdapterFactory.get_adapter("YUANCANG")
        target_warehouses = self.get_yuancang_warehouse_codes(warehouse_codes=warehouse_codes)

        grand_fetched = 0
        grand_saved = 0
        slice_logs = []
        slices_cnt = 0

        curr_start = start_dt
        while curr_start < end_dt:
            slices_cnt += 1
            curr_end = curr_start + timedelta(days=chunk_days)
            if curr_end > end_dt:
                curr_end = end_dt

            t_start = curr_start.strftime("%Y-%m-%d %H:%M:%S")
            t_end = curr_end.strftime("%Y-%m-%d %H:%M:%S")

            logger.info(f"历史元仓库存动态切片 #{slices_cnt}: [{t_start} -> {t_end}]")

            slice_fetched = 0
            slice_saved = 0
            for wh_code in target_warehouses:
                res = self.sync_yuancang_stock_logs_window(
                    warehouse_code=wh_code,
                    operate_time_from=t_start,
                    operate_time_to=t_end,
                    customer_skus=customer_skus,
                    operate_type_codes=operate_type_codes
                )
                if res.get("success"):
                    slice_fetched += res.get("total_fetched", 0)
                    slice_saved += res.get("total_saved", 0)

            grand_fetched += slice_fetched
            grand_saved += slice_saved
            slice_logs.append(f"{t_start[:10]}~{t_end[:10]}: 拉取{slice_fetched}条/入库{slice_saved}条")

            # 推进历史水位线记录
            self.set_system_config_value(
                "yuancang_stock_logs_sync_watermark",
                t_end,
                "元仓库存动态记录同步高水位线(operateTime)"
            )

            curr_start = curr_end
            time.sleep(0.2)

        return {
            "success": True,
            "total_fetched": grand_fetched,
            "total_saved": grand_saved,
            "slices_executed": slices_cnt,
            "slice_logs": slice_logs,
            "warehouses": target_warehouses
        }


    def save_mabang_storage_logs_batch(self, raw_logs: List[Dict[str, Any]]) -> int:
        """
        高性能批量保存/更新马帮商品出入库流水 (Batch Upsert)
        :param raw_logs: warehouse-get-storage-log-data 返回的 data.data 数组
        :return: saved_count
        """
        if not raw_logs:
            return 0

        now = datetime.now()

        def _parse_dt(dt_val):
            if not dt_val or str(dt_val).strip() in ("", "None", "null", "0000-00-00 00:00:00", "0"):
                return None
            s = str(dt_val).strip()
            for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
                try:
                    return datetime.strptime(s, fmt)
                except ValueError:
                    pass
            return None

        def _safe_str(val, max_len=None):
            if val is None:
                return None
            s = str(val).strip()
            if s in ("None", "null"):
                return None
            if max_len and len(s) > max_len:
                return s[:max_len]
            return s if s != "" else None

        def _safe_decimal(val):
            if val is None or str(val).strip() in ("", "None", "null"):
                return None
            try:
                return float(str(val).strip())
            except Exception:
                return None

        log_rows_map: Dict[str, Dict[str, Any]] = {}

        for it in raw_logs:
            storage_id = _safe_str(it.get("storageId"), 64)
            if not storage_id:
                continue

            try:
                raw_json_str = json.dumps(it, ensure_ascii=False)
            except Exception:
                raw_json_str = str(it)

            log_rows_map[storage_id] = {
                "storage_id": storage_id,
                "stock_id": _safe_str(it.get("stockId"), 64),
                "stock_sku": _safe_str(it.get("stockSku"), 64),
                "stock_name": _safe_str(it.get("stockName"), 255),
                "code": _safe_str(it.get("code"), 128),
                "order_bill_no": _safe_str(it.get("orderbillno"), 128),
                "warehouse_id": _safe_str(it.get("wearhouseId"), 64),
                "warehouse_code": _safe_str(it.get("wearhouseCode"), 64),
                "warehouse_name": _safe_str(it.get("warehouseName"), 128),
                "grid_code": _safe_str(it.get("gridCode"), 64),
                "ctype": _safe_str(it.get("ctype"), 32),
                "ptype": _safe_str(it.get("ptype"), 32),
                "quantity": _safe_decimal(it.get("quantity")) or 0.0,
                "quantity_before": _safe_decimal(it.get("quantityBefore")),
                "inventory": _safe_decimal(it.get("Inventory")),
                "price": _safe_decimal(it.get("price")),
                "sales_price": _safe_decimal(it.get("salesPrice")),
                "price_sum": _safe_decimal(it.get("pricesum")),
                "unit_freight": _safe_decimal(it.get("unitFreight")),
                "unit_tax": _safe_decimal(it.get("unitTax")),
                "unit_discount": _safe_decimal(it.get("unitDiscount")),
                "shop_id": _safe_str(it.get("shopid"), 64),
                "provider_id": _safe_str(it.get("providerId"), 64),
                "label_id": _safe_str(it.get("labelId"), 64),
                "oper_name": _safe_str(it.get("operName"), 64),
                "remark": _safe_str(it.get("remark")),
                "time_created": _parse_dt(it.get("timeCreated")),
                "raw_data": raw_json_str,
                "sync_time": now
            }

        log_rows = list(log_rows_map.values())
        if not log_rows:
            return 0

        BATCH_CHUNK = 500
        saved_count = 0
        for i in range(0, len(log_rows), BATCH_CHUNK):
            chunk = log_rows[i:i + BATCH_CHUNK]
            insert_stmt = insert(MabangStorageLog).values(chunk)
            on_dup_stmt = insert_stmt.on_duplicate_key_update(
                stock_id=insert_stmt.inserted.stock_id,
                stock_sku=insert_stmt.inserted.stock_sku,
                stock_name=insert_stmt.inserted.stock_name,
                code=insert_stmt.inserted.code,
                order_bill_no=insert_stmt.inserted.order_bill_no,
                warehouse_id=insert_stmt.inserted.warehouse_id,
                warehouse_code=insert_stmt.inserted.warehouse_code,
                warehouse_name=insert_stmt.inserted.warehouse_name,
                grid_code=insert_stmt.inserted.grid_code,
                ctype=insert_stmt.inserted.ctype,
                ptype=insert_stmt.inserted.ptype,
                quantity=insert_stmt.inserted.quantity,
                quantity_before=insert_stmt.inserted.quantity_before,
                inventory=insert_stmt.inserted.inventory,
                price=insert_stmt.inserted.price,
                sales_price=insert_stmt.inserted.sales_price,
                price_sum=insert_stmt.inserted.price_sum,
                unit_freight=insert_stmt.inserted.unit_freight,
                unit_tax=insert_stmt.inserted.unit_tax,
                unit_discount=insert_stmt.inserted.unit_discount,
                shop_id=insert_stmt.inserted.shop_id,
                provider_id=insert_stmt.inserted.provider_id,
                label_id=insert_stmt.inserted.label_id,
                oper_name=insert_stmt.inserted.oper_name,
                remark=insert_stmt.inserted.remark,
                time_created=insert_stmt.inserted.time_created,
                raw_data=insert_stmt.inserted.raw_data,
                sync_time=now
            )
            self.db.execute(on_dup_stmt)
            saved_count += len(chunk)

        self.db.commit()
        return saved_count

    def sync_mabang_storage_logs_window(
        self,
        update_time_start: str,
        update_time_end: str,
        code: Optional[str] = None,
        warehouse_id: Optional[str] = None,
        stock_sku: Optional[str] = None,
        ctype: Optional[str] = None,
        ptype: Optional[str] = None,
        page_size: int = 500,
        max_pages: int = 500,
        update_watermark: bool = False
    ) -> Dict[str, Any]:
        """
        同步指定时间窗口内的马帮商品出入库流水 (自动分页遍历)
        注意：马帮 API 限制单次 updateTimeStart 与 updateTimeEnd 间隔不超过 7 天
        """
        adapter = AdapterFactory.get_adapter("MABANG")
        page = 1
        total_fetched = 0
        total_saved = 0

        while page <= max_pages:
            logger.info(f"拉取马帮商品出入库流水: 窗口 [{update_time_start} -> {update_time_end}], 页码={page}, 每页={page_size}")
            res = adapter.query_storage_log_data(
                update_time_start=update_time_start,
                update_time_end=update_time_end,
                code=code,
                page=page,
                page_size=page_size,
                warehouse_id=warehouse_id,
                stock_sku=stock_sku,
                ctype=ctype,
                ptype=ptype
            )

            if not res or res.get("code") != 200:
                err_msg = res.get("message") if res else "无响应或接口异常"
                logger.error(f"调用马帮商品出入库流水接口失败: {err_msg}")
                return {
                    "success": False,
                    "message": f"马帮接口调用失败: {err_msg}",
                    "total_fetched": total_fetched,
                    "total_saved": total_saved
                }

            data_obj = res.get("data") or {}
            items = data_obj.get("data") or []
            page_count = data_obj.get("pageCount", 1)
            data_count = data_obj.get("dataCount", 0)

            cur_len = len(items)
            total_fetched += cur_len

            if cur_len > 0:
                saved = self.save_mabang_storage_logs_batch(items)
                total_saved += saved

            logger.info(f"第 {page}/{page_count} 页出入库流水入库完成: 本页拉取 {cur_len} 条, 本页保存 {saved if cur_len > 0 else 0} 条 (总数据量: {data_count})")

            if page >= page_count or cur_len == 0:
                break
            page += 1
            time.sleep(0.1)

        if update_watermark and update_time_end:
            try:
                self.set_system_config_value(
                    "mabang_storage_logs_sync_watermark",
                    update_time_end,
                    "马帮商品出入库流水同步高水位线(updateTime)"
                )
            except Exception as e:
                logger.warning(f"推进水位线异常: {e}")

        return {
            "success": True,
            "total_fetched": total_fetched,
            "total_saved": total_saved,
            "pages_fetched": page,
            "update_time_start": update_time_start,
            "update_time_end": update_time_end
        }

    def sync_mabang_storage_logs_historical_sliced(
        self,
        start_date: str,
        end_date: Optional[str] = None,
        chunk_days: int = 5,
        warehouse_id: Optional[str] = None,
        stock_sku: Optional[str] = None,
        code: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        补齐历史所有的商品出入库流水（按 chunk_days<=6 天滚动分段切片抓取）
        :param start_date: 历史起始日期，如 "2024-01-01"
        :param end_date: 历史结束日期，如为空则默认到当前时间
        :param chunk_days: 单次切片天数，必须 <= 6 天（规避马帮7天上限）
        """
        if chunk_days > 6:
            chunk_days = 6
        if chunk_days < 1:
            chunk_days = 1

        now = datetime.now()
        start_dt = datetime.strptime(start_date.strip()[:10], "%Y-%m-%d")
        if end_date and str(end_date).strip():
            end_dt = datetime.strptime(str(end_date).strip()[:10], "%Y-%m-%d")
            end_dt = end_dt.replace(hour=23, minute=59, second=59)
        else:
            end_dt = now

        if start_dt > end_dt:
            return {"success": False, "message": "开始时间不能晚于结束时间"}

        grand_fetched = 0
        grand_saved = 0
        slice_logs = []
        slices_cnt = 0

        curr_start = start_dt
        while curr_start < end_dt:
            slices_cnt += 1
            curr_end = curr_start + timedelta(days=chunk_days)
            if curr_end > end_dt:
                curr_end = end_dt

            t_start = curr_start.strftime("%Y-%m-%d %H:%M:%S")
            t_end = curr_end.strftime("%Y-%m-%d %H:%M:%S")

            logger.info(f"历史商品出入库流水切片 #{slices_cnt}: [{t_start} -> {t_end}]")
            res = self.sync_mabang_storage_logs_window(
                update_time_start=t_start,
                update_time_end=t_end,
                code=code,
                warehouse_id=warehouse_id,
                stock_sku=stock_sku,
                update_watermark=True
            )

            if not res.get("success"):
                return {
                    "success": False,
                    "message": f"在切片 [{t_start} -> {t_end}] 同步失败: {res.get('message')}",
                    "total_fetched": grand_fetched,
                    "total_saved": grand_saved,
                    "slice_logs": slice_logs
                }

            f_cnt = res.get("total_fetched", 0)
            s_cnt = res.get("total_saved", 0)
            grand_fetched += f_cnt
            grand_saved += s_cnt
            slice_logs.append(f"{t_start[:10]}~{t_end[:10]}: 拉取{f_cnt}条/入库{s_cnt}条")

            # 推进历史水位线记录
            self.set_system_config_value(
                "mabang_storage_logs_sync_watermark",
                t_end,
                "马帮商品出入库流水同步高水位线(updateTime)"
            )

            curr_start = curr_end
            time.sleep(0.2)

        return {
            "success": True,
            "total_fetched": grand_fetched,
            "total_saved": grand_saved,
            "slices_executed": slices_cnt,
            "slice_logs": slice_logs
        }

    def sync_mabang_storage_logs_incremental_watermark(
        self,
        safety_buffer_seconds: int = 1800,
        max_chunk_days: int = 5,
        force_start_time: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        基于高水位线（Watermark）推进与安全重叠缓冲的马帮商品出入库流水增量同步
        1. 自动读取 'mabang_storage_logs_sync_watermark'；若无则自动读取数据库已有流水中最大的 time_created；若均无则默认向前回溯 7 天。
        2. 安全重叠缓冲：实际查询起点 = 水位线时间 - safety_buffer_seconds (默认前退 30 分钟)，防止临界时间漏单。
        3. 规避马帮单次 <= 7 天限制：跨度大于 max_chunk_days 时按段滚动推进。
        4. 持久化水位线：每个窗口切片成功后立即落库推进 watermark。
        """
        now = datetime.now()

        # 0. 动态读取安全缓冲配置 (若未显式指定自定义值且配置表中有记录)
        buf_cfg = self.get_system_config_value("mabang_storage_logs_safety_buffer_seconds")
        if buf_cfg and buf_cfg.strip().isdigit():
            safety_buffer_seconds = int(buf_cfg.strip())

        # 1. 确定起始时间点
        watermark_val = None
        if force_start_time and force_start_time.strip():
            watermark_val = force_start_time.strip()
        else:
            watermark_val = self.get_system_config_value("mabang_storage_logs_sync_watermark")
            if not watermark_val or not watermark_val.strip():
                watermark_val = self.get_system_config_value("mabang_storage_logs_initial_base_time")

        if not watermark_val or not watermark_val.strip():
            max_dt = self.db.query(func.max(MabangStorageLog.time_created)).scalar()
            if max_dt:
                watermark_val = max_dt.strftime("%Y-%m-%d %H:%M:%S")
            else:
                default_start = now - timedelta(days=max_chunk_days)
                watermark_val = default_start.strftime("%Y-%m-%d %H:%M:%S")
            logger.info(f"未找到商品出入库流水历史水位线，采用初始起始点: {watermark_val}")

        try:
            cur_start_dt = datetime.strptime(watermark_val[:19], "%Y-%m-%d %H:%M:%S")
        except Exception:
            try:
                cur_start_dt = datetime.strptime(watermark_val[:10], "%Y-%m-%d")
            except Exception:
                cur_start_dt = now - timedelta(days=max_chunk_days)

        target_end_dt = now
        if cur_start_dt >= target_end_dt:
            logger.info(f"当前出入库流水水位线 {cur_start_dt} 已处于最新时刻，无需推进")
            return {
                "success": True,
                "message": "当前水位线已为最新，无需同步",
                "watermark_start": watermark_val,
                "watermark_end": watermark_val,
                "total_fetched": 0,
                "total_saved": 0,
                "slices_executed": 0
            }

        total_fetched = 0
        total_saved = 0
        slice_logs = []
        slices_cnt = 0

        chunk_start_dt = cur_start_dt
        while chunk_start_dt < target_end_dt:
            slices_cnt += 1
            chunk_end_dt = chunk_start_dt + timedelta(days=max_chunk_days)
            if chunk_end_dt > target_end_dt:
                chunk_end_dt = target_end_dt

            # 应用安全重叠缓冲：起始查询时间往前推 safety_buffer_seconds
            actual_query_start_dt = chunk_start_dt - timedelta(seconds=safety_buffer_seconds)
            actual_start_str = actual_query_start_dt.strftime("%Y-%m-%d %H:%M:%S")
            actual_end_str = chunk_end_dt.strftime("%Y-%m-%d %H:%M:%S")

            logger.info(f"执行马帮出入库流水增量切片 #{slices_cnt}: [Watermark {chunk_start_dt.strftime('%Y-%m-%d %H:%M:%S')} -> {chunk_end_dt.strftime('%Y-%m-%d %H:%M:%S')}] (实际查询参数: updateTimeStart={actual_start_str}, updateTimeEnd={actual_end_str})")

            res = self.sync_mabang_storage_logs_window(
                update_time_start=actual_start_str,
                update_time_end=actual_end_str
            )

            if not res.get("success"):
                err_msg = res.get("message", "切片同步失败")
                logger.error(f"增量切片 #{slices_cnt} 同步失败: {err_msg}")
                return {
                    "success": False,
                    "message": f"增量切片 #{slices_cnt} 同步失败: {err_msg}",
                    "watermark_start": watermark_val,
                    "watermark_last_success": chunk_start_dt.strftime("%Y-%m-%d %H:%M:%S"),
                    "total_fetched": total_fetched,
                    "total_saved": total_saved,
                    "slices_executed": slices_cnt,
                    "slice_logs": slice_logs
                }

            f_cnt = res.get("total_fetched", 0)
            s_cnt = res.get("total_saved", 0)
            total_fetched += f_cnt
            total_saved += s_cnt
            slice_logs.append(f"切片#{slices_cnt} [{actual_start_str} -> {actual_end_str}]: 拉取{f_cnt}条, 保存{s_cnt}条")

            # 推进持久化水位线
            self.set_system_config_value(
                "mabang_storage_logs_sync_watermark",
                chunk_end_dt.strftime("%Y-%m-%d %H:%M:%S"),
                "马帮商品出入库流水增量高水位线(updateTime)"
            )

            chunk_start_dt = chunk_end_dt
            time.sleep(0.1)

        final_watermark = target_end_dt.strftime("%Y-%m-%d %H:%M:%S")
        self.set_system_config_value(
            "mabang_storage_logs_sync_watermark",
            final_watermark,
            "马帮商品出入库流水增量高水位线(updateTime)"
        )

        return {
            "success": True,
            "watermark_start": watermark_val,
            "watermark_end": final_watermark,
            "total_fetched": total_fetched,
            "total_saved": total_saved,
            "slices_executed": slices_cnt,
            "slice_logs": slice_logs
        }


    # =========================================================================
    # 中通亚太海外仓 (ZTO_AP) 销售退仓单 Excel 导入覆盖更新与定时目录扫描
    # =========================================================================
    @staticmethod
    def _parse_zto_warehouse_str(wh_raw: str) -> Tuple[str, str]:
        """
        解析中通亚太目的仓字符串，例如 'MY01KL(马来西亚巴生仓)' -> ('MY01KL', 'MY01KL(马来西亚巴生仓)')
        """
        s = str(wh_raw or "").strip()
        if not s:
            return "", ""
        if "(" in s:
            code = s.split("(", 1)[0].strip()
            return code, s
        if "（" in s:
            code = s.split("（", 1)[0].strip()
            return code, s
        return s, s

    @staticmethod
    def _map_zto_return_type(type_desc: str) -> int:
        s = str(type_desc or "").strip()
        if "买家退货" in s:
            return 1
        if "拒收" in s or "RTS" in s.upper():
            return 2
        return 9 if s else 0

    @staticmethod
    def _map_zto_order_status(status_desc: str) -> int:
        s = str(status_desc or "").strip()
        if s == "待入库":
            return 10
        if s == "已入库":
            return 60
        if s in ("已取消", "取消", "作废"):
            return -1
        return 0

    @staticmethod
    def _parse_excel_int(val: Any) -> int:
        if val is None or str(val).strip() == "":
            return 0
        try:
            return int(round(float(str(val).strip())))
        except Exception:
            return 0

    @staticmethod
    def _parse_excel_dt(val: Any) -> Optional[datetime]:
        if val is None:
            return None
        if isinstance(val, datetime):
            return val
        s = str(val).strip()
        if not s or s in ("None", "null", "0000-00-00 00:00:00", "-"):
            return None
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d", "%Y/%m/%d %H:%M:%S", "%Y/%m/%d"):
            try:
                return datetime.strptime(s[:19], fmt)
            except Exception:
                pass
        return None

    def import_zto_return_orders_from_excel(
        self,
        file_path: Optional[str] = None,
        file_bytes: Optional[bytes] = None,
        file_name: Optional[str] = None,
        trigger_type: str = "MANUAL_UPLOAD",
        save_to_watch_dir: bool = False
    ) -> Dict[str, Any]:
        """
        从中通亚太导出的《销售退仓单》Excel 文件导入并覆盖更新退货订单与明细
        支持：
        1. 按退仓单号 (return_order_no) 幂等覆盖更新单头状态、实际入库数量、差异数量、实际入库时间等
        2. 按 (退仓单号, 外部商品编码) 覆盖更新明细行
        3. 自动关联海外仓商品主档/马帮SKU主档补齐商品名称
        4. 自动通过 原销售单号 关联本地马帮销售订单补齐 店铺名称、销售平台、站点
        5. 记录导入审计日志 (ZtoReturnImportLog)
        """
        import os
        import io
        import hashlib
        import openpyxl
        from config.settings import settings
        from models.entities import MabangOrder

        started_at = datetime.now()

        if file_bytes is None:
            if not file_path or not os.path.exists(file_path):
                return {"success": False, "message": f"Excel 文件不存在: {file_path}"}
            with open(file_path, "rb") as f:
                file_bytes = f.read()
            if not file_name:
                file_name = os.path.basename(file_path)
        else:
            if not file_name:
                file_name = "uploaded_zto_return_orders.xlsx"

        file_size = len(file_bytes)
        file_hash = hashlib.sha256(file_bytes).hexdigest()

        # 如需将手动上传的文件同步保存到定时监控目录
        saved_watch_path = file_path
        if save_to_watch_dir:
            try:
                from config.settings import resolve_zto_return_watch_dir
                watch_dir = resolve_zto_return_watch_dir()
                os.makedirs(watch_dir, exist_ok=True)
                target_path = os.path.join(watch_dir, file_name)
                with open(target_path, "wb") as wf:
                    wf.write(file_bytes)
                saved_watch_path = target_path
            except Exception as e:
                logger.warning(f"保存上传 Excel 到监控目录失败: {e}")

        try:
            wb = openpyxl.load_workbook(io.BytesIO(file_bytes), read_only=True, data_only=True)
            sheet = wb["销售退仓单"] if "销售退仓单" in wb.sheetnames else wb.active

            rows_iter = sheet.iter_rows(values_only=True)
            try:
                header_row = next(rows_iter)
            except StopIteration:
                wb.close()
                return {"success": False, "message": "Excel 文件内容为空"}

            headers = [str(h or "").strip() for h in header_row]
            col_idx = {name: i for i, name in enumerate(headers) if name}

            required_cols = ["退仓单号", "外部商品编码"]
            missing_cols = [c for c in required_cols if c not in col_idx]
            if missing_cols:
                wb.close()
                return {
                    "success": False,
                    "message": f"Excel 表头缺少必填列: {', '.join(missing_cols)}（当前表头: {', '.join(headers)}）"
                }

            def _get_col(row_tuple, col_name: str) -> Any:
                idx = col_idx.get(col_name)
                if idx is None or idx >= len(row_tuple):
                    return None
                return row_tuple[idx]

            # 1. 遍历解析全部行并按 退仓单号 聚合
            orders_map: Dict[str, Dict[str, Any]] = {}
            all_skus_set = set()
            all_sale_nos_set = set()
            total_rows_read = 0

            for row in rows_iter:
                if not row:
                    continue
                ret_no = str(_get_col(row, "退仓单号") or "").strip()
                if not ret_no:
                    continue
                total_rows_read += 1

                owner_name = str(_get_col(row, "货主") or "").strip()
                ext_ret_no = str(_get_col(row, "外部退仓单号") or "").strip()
                orig_sale_no = str(_get_col(row, "原销售单号") or "").strip()
                ret_type_desc = str(_get_col(row, "退仓类型") or "").strip()
                wh_raw = str(_get_col(row, "目的仓") or "").strip()
                sku = str(_get_col(row, "外部商品编码") or "").strip() or "UNKNOWN_SKU"
                plan_qty = self._parse_excel_int(_get_col(row, "计划退货数量"))
                actual_qty = self._parse_excel_int(_get_col(row, "实际入库数量"))
                diff_qty = self._parse_excel_int(_get_col(row, "差异数量"))
                status_desc = str(_get_col(row, "单据状态") or "").strip()
                created_dt = self._parse_excel_dt(_get_col(row, "创建时间"))
                inbound_dt = self._parse_excel_dt(_get_col(row, "实际入库时间"))

                wh_code, wh_name = self._parse_zto_warehouse_str(wh_raw)
                ret_type_code = self._map_zto_return_type(ret_type_desc)
                status_code = self._map_zto_order_status(status_desc)

                all_skus_set.add(sku)
                if orig_sale_no:
                    all_sale_nos_set.add(orig_sale_no)

                if ret_no not in orders_map:
                    orders_map[ret_no] = {
                        "return_order_no": ret_no,
                        "external_return_no": ext_ret_no or None,
                        "original_sale_order_no": orig_sale_no or None,
                        "owner_code": settings.zto_ap.owner_code or "CS260375",
                        "owner_name": owner_name or None,
                        "receive_warehouse_code": wh_code or None,
                        "receive_warehouse_name": wh_name or None,
                        "return_type": ret_type_code,
                        "return_type_desc": ret_type_desc or None,
                        "order_status": status_code,
                        "order_status_desc": status_desc or None,
                        "created_at": created_dt,
                        "inbound_time": inbound_dt,
                        "items_by_sku": {}
                    }
                else:
                    ord_entry = orders_map[ret_no]
                    if ext_ret_no and not ord_entry.get("external_return_no"):
                        ord_entry["external_return_no"] = ext_ret_no
                    if orig_sale_no and not ord_entry.get("original_sale_order_no"):
                        ord_entry["original_sale_order_no"] = orig_sale_no
                    if status_desc:
                        ord_entry["order_status"] = status_code
                        ord_entry["order_status_desc"] = status_desc
                    if inbound_dt and (not ord_entry.get("inbound_time") or inbound_dt > ord_entry["inbound_time"]):
                        ord_entry["inbound_time"] = inbound_dt

                items_dict = orders_map[ret_no]["items_by_sku"]
                if sku not in items_dict:
                    items_dict[sku] = {
                        "customer_sku": sku,
                        "plan_quantity": plan_qty,
                        "actual_quantity": actual_qty,
                        "diff_quantity": diff_qty,
                        "raw_row": {
                            "货主": owner_name,
                            "退仓单号": ret_no,
                            "外部退仓单号": ext_ret_no,
                            "原销售单号": orig_sale_no,
                            "退仓类型": ret_type_desc,
                            "目的仓": wh_raw,
                            "外部商品编码": sku,
                            "计划退货数量": plan_qty,
                            "实际入库数量": actual_qty,
                            "差异数量": diff_qty,
                            "单据状态": status_desc,
                            "创建时间": created_dt.strftime("%Y-%m-%d %H:%M:%S") if created_dt else None,
                            "实际入库时间": inbound_dt.strftime("%Y-%m-%d %H:%M:%S") if inbound_dt else None
                        }
                    }
                else:
                    # 若同一退仓单下出现重复 SKU 行，累加数量
                    items_dict[sku]["plan_quantity"] += plan_qty
                    items_dict[sku]["actual_quantity"] += actual_qty
                    items_dict[sku]["diff_quantity"] += diff_qty

            wb.close()

            if not orders_map:
                return {"success": False, "message": "未在 Excel 中解析到任何有效退仓单数据行"}

            # 2. 预加载商品名称字典 (优先 ZTO_AP TargetProduct -> 其次 MabangSkuMaster)
            sku_name_map: Dict[str, str] = {}
            sku_list = list(all_skus_set)
            for i in range(0, len(sku_list), 1000):
                chunk_skus = sku_list[i:i + 1000]
                tp_rows = self.db.query(
                    TargetProduct.customer_sku,
                    TargetProduct.product_cn_name,
                    TargetProduct.product_name
                ).filter(
                    TargetProduct.customer_sku.in_(chunk_skus)
                ).all()
                for s_code, cn_name, en_name in tp_rows:
                    p_name = cn_name or en_name
                    if s_code and p_name and s_code not in sku_name_map:
                        sku_name_map[s_code] = p_name

                mb_rows = self.db.query(MabangSkuMaster.stock_sku, MabangSkuMaster.name_cn).filter(
                    MabangSkuMaster.stock_sku.in_(chunk_skus)
                ).all()
                for s_code, p_name in mb_rows:
                    if s_code and p_name and s_code not in sku_name_map:
                        sku_name_map[s_code] = p_name

            # 3. 预加载已存在的 ZtoReturnOrder 单号与已富化店铺信息（用于统计新增 vs 覆盖更新，以及保留历史富化结果）
            existing_orders_map: Dict[str, Dict[str, Any]] = {}
            all_ret_nos = list(orders_map.keys())
            for i in range(0, len(all_ret_nos), 1500):
                chunk_nos = all_ret_nos[i:i + 1500]
                ex_rows = self.db.query(
                    ZtoReturnOrder.return_order_no,
                    ZtoReturnOrder.platform_order_id,
                    ZtoReturnOrder.platform_code,
                    ZtoReturnOrder.shop_name,
                    ZtoReturnOrder.site_code,
                    ZtoReturnOrder.order_enrich_status
                ).filter(ZtoReturnOrder.return_order_no.in_(chunk_nos)).all()
                for r in ex_rows:
                    existing_orders_map[r[0]] = {
                        "platform_order_id": r[1],
                        "platform_code": r[2],
                        "shop_name": r[3],
                        "site_code": r[4],
                        "order_enrich_status": r[5] or 0
                    }

            # 4. 批量通过 原销售单号 关联本地 MabangOrder 补齐店铺/平台/站点
            mabang_match_map: Dict[str, Dict[str, Any]] = {}
            sale_no_list = list(all_sale_nos_set)
            from sqlalchemy import or_
            for i in range(0, len(sale_no_list), 1000):
                chunk_sales = sale_no_list[i:i + 1000]
                mb_orders = self.db.query(
                    MabangOrder.platform_order_id,
                    MabangOrder.sales_record_number,
                    MabangOrder.platform_code,
                    MabangOrder.shop_name,
                    MabangOrder.country_code
                ).filter(
                    or_(
                        MabangOrder.platform_order_id.in_(chunk_sales),
                        MabangOrder.sales_record_number.in_(chunk_sales)
                    )
                ).all()
                for mo in mb_orders:
                    info = {
                        "platform_order_id": mo[0],
                        "platform_code": mo[2],
                        "shop_name": mo[3],
                        "site_code": mo[4]
                    }
                    if mo[0]:
                        mabang_match_map[str(mo[0]).strip()] = info
                    if mo[1]:
                        mabang_match_map[str(mo[1]).strip()] = info

            # 5. 组装主表与子表批量写入数据
            now = datetime.now()
            new_orders_count = 0
            updated_orders_count = 0
            order_rows_to_upsert = []
            item_rows_to_upsert = []

            for ret_no, ord_info in orders_map.items():
                if ret_no in existing_orders_map:
                    updated_orders_count += 1
                else:
                    new_orders_count += 1

                items_list = list(ord_info["items_by_sku"].values())
                total_sku_cnt = len(items_list)
                total_plan_qty = sum(it["plan_quantity"] for it in items_list)
                total_actual_qty = sum(it["actual_quantity"] for it in items_list)
                total_diff_qty = sum(it["diff_quantity"] for it in items_list)

                orig_sale_no = ord_info.get("original_sale_order_no") or ""
                matched_mb = mabang_match_map.get(orig_sale_no)
                ex_info = existing_orders_map.get(ret_no) or {}

                plat_order_id = (matched_mb.get("platform_order_id") if matched_mb else None) or ex_info.get("platform_order_id") or (orig_sale_no or None)
                plat_code = (matched_mb.get("platform_code") if matched_mb else None) or ex_info.get("platform_code")
                shop_name = (matched_mb.get("shop_name") if matched_mb else None) or ex_info.get("shop_name")
                site_code = (matched_mb.get("site_code") if matched_mb else None) or ex_info.get("site_code")
                enrich_status = 1 if (matched_mb or ex_info.get("order_enrich_status") == 1) else 0

                raw_snapshot = {
                    "return_order_no": ret_no,
                    "external_return_no": ord_info.get("external_return_no"),
                    "original_sale_order_no": ord_info.get("original_sale_order_no"),
                    "owner_name": ord_info.get("owner_name"),
                    "receive_warehouse_code": ord_info.get("receive_warehouse_code"),
                    "receive_warehouse_name": ord_info.get("receive_warehouse_name"),
                    "return_type_desc": ord_info.get("return_type_desc"),
                    "order_status_desc": ord_info.get("order_status_desc"),
                    "created_at": ord_info["created_at"].strftime("%Y-%m-%d %H:%M:%S") if ord_info.get("created_at") else None,
                    "inbound_time": ord_info["inbound_time"].strftime("%Y-%m-%d %H:%M:%S") if ord_info.get("inbound_time") else None,
                    "source_file_name": file_name,
                    "items": [it["raw_row"] for it in items_list]
                }

                order_rows_to_upsert.append({
                    "return_order_no": ret_no[:64],
                    "external_return_no": (ord_info.get("external_return_no") or "")[:64] or None,
                    "original_sale_order_no": (ord_info.get("original_sale_order_no") or "")[:64] or None,
                    "platform_order_id": (plat_order_id or "")[:64] or None,
                    "platform_code": (plat_code or "")[:64] or None,
                    "shop_name": (shop_name or "")[:128] or None,
                    "site_code": (site_code or "")[:64] or None,
                    "owner_code": (ord_info.get("owner_code") or "CS260375")[:64],
                    "owner_name": (ord_info.get("owner_name") or "")[:128] or None,
                    "receive_warehouse_code": (ord_info.get("receive_warehouse_code") or "")[:64] or None,
                    "receive_warehouse_name": (ord_info.get("receive_warehouse_name") or "")[:128] or None,
                    "return_type": ord_info.get("return_type"),
                    "return_type_desc": (ord_info.get("return_type_desc") or "")[:64] or None,
                    "order_status": ord_info.get("order_status"),
                    "order_status_desc": (ord_info.get("order_status_desc") or "")[:64] or None,
                    "total_sku_count": total_sku_cnt,
                    "total_plan_quantity": total_plan_qty,
                    "total_actual_quantity": total_actual_qty,
                    "total_diff_quantity": total_diff_qty,
                    "created_at": ord_info.get("created_at"),
                    "inbound_time": ord_info.get("inbound_time"),
                    "source_file_name": (file_name or "")[:255] or None,
                    "raw_data": json.dumps(raw_snapshot, ensure_ascii=False),
                    "sync_time": now,
                    "order_enrich_status": enrich_status
                })

                for it in items_list:
                    c_sku = it["customer_sku"][:64]
                    p_name = sku_name_map.get(c_sku)
                    item_rows_to_upsert.append({
                        "return_order_no": ret_no[:64],
                        "customer_sku": c_sku,
                        "product_name": (p_name or "")[:255] or None,
                        "plan_quantity": it["plan_quantity"],
                        "actual_quantity": it["actual_quantity"],
                        "diff_quantity": it["diff_quantity"],
                        "raw_data": json.dumps(it["raw_row"], ensure_ascii=False),
                        "sync_time": now
                    })

            # 6. 分块批量 Upsert 主表 zto_return_orders (ON DUPLICATE KEY UPDATE)
            chunk_size = 1000
            for i in range(0, len(order_rows_to_upsert), chunk_size):
                batch_orders = order_rows_to_upsert[i:i + chunk_size]
                stmt = insert(ZtoReturnOrder).values(batch_orders)
                on_dup = stmt.on_duplicate_key_update(
                    external_return_no=stmt.inserted.external_return_no,
                    original_sale_order_no=stmt.inserted.original_sale_order_no,
                    platform_order_id=stmt.inserted.platform_order_id,
                    platform_code=stmt.inserted.platform_code,
                    shop_name=stmt.inserted.shop_name,
                    site_code=stmt.inserted.site_code,
                    owner_code=stmt.inserted.owner_code,
                    owner_name=stmt.inserted.owner_name,
                    receive_warehouse_code=stmt.inserted.receive_warehouse_code,
                    receive_warehouse_name=stmt.inserted.receive_warehouse_name,
                    return_type=stmt.inserted.return_type,
                    return_type_desc=stmt.inserted.return_type_desc,
                    order_status=stmt.inserted.order_status,
                    order_status_desc=stmt.inserted.order_status_desc,
                    total_sku_count=stmt.inserted.total_sku_count,
                    total_plan_quantity=stmt.inserted.total_plan_quantity,
                    total_actual_quantity=stmt.inserted.total_actual_quantity,
                    total_diff_quantity=stmt.inserted.total_diff_quantity,
                    created_at=stmt.inserted.created_at,
                    inbound_time=stmt.inserted.inbound_time,
                    source_file_name=stmt.inserted.source_file_name,
                    raw_data=stmt.inserted.raw_data,
                    sync_time=stmt.inserted.sync_time,
                    order_enrich_status=stmt.inserted.order_enrich_status
                )
                self.db.execute(on_dup)
            self.db.commit()

            # 7. 分块批量 Upsert 明细表 zto_return_order_items (ON DUPLICATE KEY UPDATE)
            for i in range(0, len(item_rows_to_upsert), chunk_size):
                batch_items = item_rows_to_upsert[i:i + chunk_size]
                it_stmt = insert(ZtoReturnOrderItem).values(batch_items)
                it_on_dup = it_stmt.on_duplicate_key_update(
                    product_name=it_stmt.inserted.product_name,
                    plan_quantity=it_stmt.inserted.plan_quantity,
                    actual_quantity=it_stmt.inserted.actual_quantity,
                    diff_quantity=it_stmt.inserted.diff_quantity,
                    raw_data=it_stmt.inserted.raw_data,
                    sync_time=it_stmt.inserted.sync_time
                )
                self.db.execute(it_on_dup)
            self.db.commit()

            finished_at = datetime.now()
            elapsed_sec = round((finished_at - started_at).total_seconds(), 2)
            enriched_orders_count = sum(1 for row in order_rows_to_upsert if row.get("order_enrich_status") == 1)
            summary_msg = (
                f"成功导入 {file_name}: 读取 {total_rows_read} 行明细，涉及 {len(order_rows_to_upsert)} 单 "
                f"(新增 {new_orders_count} 单 / 覆盖更新 {updated_orders_count} 单 / 关联马帮店铺 {enriched_orders_count} 单)，"
                f"SKU明细 {len(item_rows_to_upsert)} 条，耗时 {elapsed_sec}s"
            )

            # 8. 记录导入日志
            log_entry = ZtoReturnImportLog(
                file_name=file_name[:255],
                file_path=(saved_watch_path or "")[:500] or None,
                file_hash=file_hash,
                file_size=file_size,
                trigger_type=trigger_type,
                total_rows=total_rows_read,
                order_count=len(order_rows_to_upsert),
                inserted_orders=new_orders_count,
                updated_orders=updated_orders_count,
                status="SUCCESS",
                message=summary_msg,
                import_time=finished_at
            )
            self.db.add(log_entry)
            self.db.commit()

            return {
                "success": True,
                "message": summary_msg,
                "file_name": file_name,
                "file_hash": file_hash,
                "total_rows": total_rows_read,
                "total_orders": len(order_rows_to_upsert),
                "order_count": len(order_rows_to_upsert),
                "new_orders": new_orders_count,
                "inserted_orders": new_orders_count,
                "updated_orders": updated_orders_count,
                "enriched_orders": enriched_orders_count,
                "total_items": len(item_rows_to_upsert),
                "elapsed_seconds": elapsed_sec
            }

        except Exception as e:
            self.db.rollback()
            logger.error(f"导入中通亚太退货单 Excel ({file_name}) 异常: {e}", exc_info=True)
            try:
                fail_log = ZtoReturnImportLog(
                    file_name=(file_name or "unknown.xlsx")[:255],
                    file_path=(saved_watch_path or "")[:500] or None,
                    file_hash=file_hash,
                    file_size=file_size,
                    trigger_type=trigger_type,
                    status="FAILED",
                    message=f"导入失败: {str(e)[:450]}",
                    import_time=datetime.now()
                )
                self.db.add(fail_log)
                self.db.commit()
            except Exception:
                self.db.rollback()
            return {"success": False, "message": f"解析或导入 Excel 失败: {str(e)}"}

    def scan_and_import_zto_return_excel_dir(
        self,
        watch_dir: Optional[str] = None,
        force_reimport: bool = False,
        trigger_type: str = "AUTO_SCAN"
    ) -> Dict[str, Any]:
        """
        扫描配置的本地监控目录，获取新增或有修改的中通亚太《销售退仓单》Excel 文件并自动执行覆盖导入。
        - 默认通过文件 SHA256 (file_hash) 对比 ZtoReturnImportLog：若同一内容已成功导入且未强制重导，则自动跳过。
        - 若目录下放入了新导出的 Excel 文件或原文件被更新覆盖，哈希变化后会自动触发导入并覆盖更新退货单数据。
        """
        import os
        import hashlib
        from config.settings import resolve_zto_return_watch_dir

        target_dir = resolve_zto_return_watch_dir(watch_dir)
        os.makedirs(target_dir, exist_ok=True)

        all_files = []
        for fname in os.listdir(target_dir):
            if fname.startswith("~$"):
                continue
            if fname.lower().endswith(".xlsx"):
                full_p = os.path.join(target_dir, fname)
                if os.path.isfile(full_p):
                    all_files.append((full_p, fname, os.path.getmtime(full_p)))

        # 按文件修改时间从旧到新排序，确保最新导出的文件后执行并覆盖旧状态
        all_files.sort(key=lambda x: x[2])

        if not all_files:
            return {
                "success": True,
                "watch_dir": target_dir,
                "scanned_files": 0,
                "imported_files": 0,
                "skipped_files": 0,
                "failed_files": 0,
                "total_orders_processed": 0,
                "new_orders": 0,
                "updated_orders": 0,
                "details": [],
                "message": f"监控目录 ({target_dir}) 下暂无 .xlsx 文件"
            }

        imported_files = 0
        skipped_files = 0
        failed_files = 0
        total_orders_processed = 0
        total_new_orders = 0
        total_updated_orders = 0
        details = []

        for full_p, fname, mtime in all_files:
            try:
                with open(full_p, "rb") as f:
                    f_bytes = f.read()
                f_hash = hashlib.sha256(f_bytes).hexdigest()

                if not force_reimport:
                    already_ok = self.db.query(ZtoReturnImportLog.id).filter(
                        ZtoReturnImportLog.file_hash == f_hash,
                        ZtoReturnImportLog.status == "SUCCESS"
                    ).first()
                    if already_ok:
                        skipped_files += 1
                        details.append({
                            "file_name": fname,
                            "status": "SKIPPED",
                            "message": "文件哈希未变化，已导入过，自动跳过"
                        })
                        continue

                res = self.import_zto_return_orders_from_excel(
                    file_path=full_p,
                    file_bytes=f_bytes,
                    file_name=fname,
                    trigger_type=trigger_type,
                    save_to_watch_dir=False
                )
                if res.get("success"):
                    imported_files += 1
                    total_orders_processed += int(res.get("total_orders") or 0)
                    total_new_orders += int(res.get("new_orders") or 0)
                    total_updated_orders += int(res.get("updated_orders") or 0)
                    details.append({
                        "file_name": fname,
                        "status": "IMPORTED",
                        "total_orders": res.get("total_orders"),
                        "new_orders": res.get("new_orders"),
                        "updated_orders": res.get("updated_orders"),
                        "total_items": res.get("total_items"),
                        "message": res.get("message")
                    })
                else:
                    failed_files += 1
                    details.append({
                        "file_name": fname,
                        "status": "FAILED",
                        "message": res.get("message")
                    })
            except Exception as e:
                failed_files += 1
                details.append({
                    "file_name": fname,
                    "status": "FAILED",
                    "message": str(e)
                })

        msg = (
            f"目录扫描完成 ({target_dir}): 共发现 {len(all_files)} 个 Excel 文件，"
            f"本次导入 {imported_files} 个 (新增 {total_new_orders} 单 / 覆盖更新 {total_updated_orders} 单)，"
            f"跳过未变更 {skipped_files} 个，失败 {failed_files} 个"
        )
        return {
            "success": failed_files == 0 or imported_files > 0,
            "watch_dir": target_dir,
            "scanned_files": len(all_files),
            "imported_files": imported_files,
            "skipped_files": skipped_files,
            "skipped_unchanged_files": skipped_files,
            "failed_files": failed_files,
            "total_orders_processed": total_orders_processed,
            "new_orders": total_new_orders,
            "inserted_orders": total_new_orders,
            "updated_orders": total_updated_orders,
            "details": details,
            "message": msg
        }

    def enrich_zto_return_orders_from_mabang(self, limit: int = 2000, force_all: bool = False) -> Dict[str, Any]:
        """
        将中通亚太退货单 (ZtoReturnOrder) 的 original_sale_order_no 与本地马帮销售订单 (MabangOrder)
        及马帮 API 进行匹配，补全 shop_name (店铺名称)、platform_code (销售平台)、site_code (站点)
        """
        from models.entities import MabangOrder
        from sqlalchemy import or_

        q = self.db.query(ZtoReturnOrder).filter(
            ZtoReturnOrder.original_sale_order_no.isnot(None),
            ZtoReturnOrder.original_sale_order_no != ""
        )
        if not force_all:
            q = q.filter(or_(
                ZtoReturnOrder.order_enrich_status == 0,
                ZtoReturnOrder.shop_name.is_(None),
                ZtoReturnOrder.shop_name == ""
            ))

        candidates = q.order_by(ZtoReturnOrder.created_at.desc(), ZtoReturnOrder.id.desc()).limit(limit).all()
        if not candidates:
            return {
                "success": True,
                "total_checked": 0,
                "scanned": 0,
                "enriched_count": 0,
                "enriched": 0,
                "unmatched_count": 0,
                "message": "没有待补全店铺信息的中通亚太退货单"
            }

        sale_nos = list({str(c.original_sale_order_no).strip() for c in candidates if c.original_sale_order_no})
        mb_map: Dict[str, Any] = {}
        for i in range(0, len(sale_nos), 1000):
            chunk = sale_nos[i:i + 1000]
            rows = self.db.query(MabangOrder).filter(
                or_(
                    MabangOrder.platform_order_id.in_(chunk),
                    MabangOrder.sales_record_number.in_(chunk)
                )
            ).all()
            for r in rows:
                if r.platform_order_id:
                    mb_map[str(r.platform_order_id).strip()] = r
                if r.sales_record_number:
                    mb_map[str(r.sales_record_number).strip()] = r

        enriched_count = 0
        unmatched_count = 0
        for ord_obj in candidates:
            s_no = str(ord_obj.original_sale_order_no or "").strip()
            matched = mb_map.get(s_no)
            if matched:
                ord_obj.platform_order_id = matched.platform_order_id or s_no
                ord_obj.platform_code = matched.platform_code or ord_obj.platform_code
                ord_obj.shop_name = matched.shop_name or ord_obj.shop_name
                ord_obj.site_code = matched.country_code or ord_obj.site_code
                ord_obj.order_enrich_status = 1
                enriched_count += 1
            else:
                ord_obj.order_enrich_status = 2
                unmatched_count += 1

        self.db.commit()
        return {
            "success": True,
            "total_checked": len(candidates),
            "scanned": len(candidates),
            "enriched_count": enriched_count,
            "enriched": enriched_count,
            "unmatched_count": unmatched_count,
            "message": f"已检查 {len(candidates)} 单，成功匹配马帮订单补全店铺 {enriched_count} 单，暂未匹配 {unmatched_count} 单"
        }

    def save_mabang_fba_shipments_batch(self, raw_shipments: List[Dict[str, Any]]) -> Tuple[int, int]:
        """
        高性能批量保存/更新马帮FBA货件/调拨发货列表及商品明细 (Batch Upsert)
        :param raw_shipments: hwc-shippbatch-get-shipment-list 返回的 data.lists 数组
        :return: (saved_shipments_count, saved_items_count)
        """
        if not raw_shipments:
            return 0, 0

        from models.entities import MabangFbaShipment, MabangFbaShipmentItem

        now = datetime.now()

        def _parse_dt(dt_val):
            if not dt_val or str(dt_val).strip() in ("", "None", "null", "0000-00-00 00:00:00", "0"):
                return None
            s = str(dt_val).strip()
            for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
                try:
                    return datetime.strptime(s, fmt)
                except ValueError:
                    pass
            return None

        def _safe_str(val, max_len=None):
            if val is None:
                return None
            s = str(val).strip()
            if s in ("None", "null"):
                return None
            if max_len and len(s) > max_len:
                return s[:max_len]
            return s if s != "" else None

        def _safe_int(val) -> int:
            if val is None or val == "":
                return 0
            try:
                return int(float(val))
            except Exception:
                return 0

        shipment_rows_map: Dict[str, Dict[str, Any]] = {}
        item_rows_by_shipment: Dict[str, List[Dict[str, Any]]] = {}

        for shp in raw_shipments:
            shipment_id = _safe_str(shp.get("shipmentId"), 128)
            if not shipment_id:
                continue

            mabang_id = _safe_str(shp.get("id"), 64)
            items_data = shp.get("itemList") or []
            if isinstance(items_data, dict):
                items_data = [items_data]
            elif not isinstance(items_data, list):
                items_data = []

            box_info = shp.get("boxInfo") or []
            if not isinstance(box_info, list):
                box_info = []

            heading_cost = shp.get("headingcostdetail") or []

            total_item_count = len(items_data)
            total_apply_qty = 0
            total_delivery_qty = 0
            total_received_qty = 0

            cur_items: List[Dict[str, Any]] = []
            for it in items_data:
                apply_q = _safe_int(it.get("applyQuantity"))
                deliv_q = _safe_int(it.get("deliveryQuantity"))
                recv_q = _safe_int(it.get("receivedQuantity"))
                total_apply_qty += apply_q
                total_delivery_qty += deliv_q
                total_received_qty += recv_q

                try:
                    it_raw = json.dumps(it, ensure_ascii=False)
                except Exception:
                    it_raw = str(it)

                local_info = it.get("localInfo")
                it_heading_cost = it.get("headingcostdetail")

                cur_items.append({
                    "shipment_id": shipment_id,
                    "mabang_shipment_id": mabang_id,
                    "fba_stock_id": _safe_str(it.get("fbaStockId"), 64),
                    "platform_sku": _safe_str(it.get("platformSku"), 128),
                    "stock_sku": _safe_str(it.get("stockSku"), 128),
                    "asin": _safe_str(it.get("asin"), 64),
                    "fnsku": _safe_str(it.get("FNSKU") or it.get("fnsku"), 64),
                    "stock_type": _safe_str(it.get("stockType"), 32),
                    "picture_url": _safe_str(it.get("pictureUrl"), 500),
                    "warehouse_id": _safe_str(it.get("warehouse_id") or it.get("warehouseId"), 64),
                    "warehouse_name": _safe_str(it.get("warehouseName"), 128),
                    "apply_quantity": apply_q,
                    "delivery_quantity": deliv_q,
                    "received_quantity": recv_q,
                    "local_info_json": json.dumps(local_info, ensure_ascii=False) if local_info is not None else None,
                    "heading_cost_json": json.dumps(it_heading_cost, ensure_ascii=False) if it_heading_cost is not None else None,
                    "raw_data": it_raw,
                    "sync_time": now
                })

            try:
                raw_json_str = json.dumps(shp, ensure_ascii=False)
            except Exception:
                raw_json_str = str(shp)

            shipment_rows_map[shipment_id] = {
                "shipment_id": shipment_id,
                "mabang_id": mabang_id,
                "batch_no": _safe_str(shp.get("batchNo"), 128),
                "shipp_name": _safe_str(shp.get("shippName"), 255),
                "shipment_status": _safe_str(shp.get("ShipmentStatus") or shp.get("shipmentStatus"), 64),
                "status": _safe_str(shp.get("status"), 32),
                "is_over": _safe_str(shp.get("isOver"), 16),
                "shop_id": _safe_str(shp.get("shop_id") or shp.get("shopId"), 64),
                "shop_name": _safe_str(shp.get("shopName"), 128),
                "warehouse_id": _safe_str(shp.get("warehouseId"), 64),
                "warehouse_name": _safe_str(shp.get("warehouseName"), 128),
                "warehouse_code": _safe_str(shp.get("warehouseCode"), 64),
                "fba_warehouse_id": _safe_str(shp.get("fbaWarehouseId"), 64),
                "city_code": _safe_str(shp.get("cityCode"), 64),
                "startport_code": _safe_str(shp.get("startportCode"), 64),
                "endport_code": _safe_str(shp.get("endportCode"), 64),
                "content": shp.get("content"),
                "total_item_count": total_item_count,
                "total_apply_qty": total_apply_qty,
                "total_delivery_qty": total_delivery_qty,
                "total_received_qty": total_received_qty,
                "total_box_count": len(box_info),
                "box_info_json": json.dumps(box_info, ensure_ascii=False) if box_info is not None else None,
                "heading_cost_json": json.dumps(heading_cost, ensure_ascii=False) if heading_cost is not None else None,
                "express_time": _parse_dt(shp.get("expressTime")),
                "create_time": _parse_dt(shp.get("createTime")),
                "time_last_modified": _parse_dt(shp.get("timeLastModified")),
                "over_time": _parse_dt(shp.get("overTime")),
                "raw_data": raw_json_str,
                "sync_time": now
            }
            item_rows_by_shipment[shipment_id] = cur_items

        shipment_rows = list(shipment_rows_map.values())
        if not shipment_rows:
            return 0, 0

        # 1. 批量插入/更新头表 (ON DUPLICATE KEY UPDATE)
        insert_stmt = insert(MabangFbaShipment).values(shipment_rows)
        on_dup_stmt = insert_stmt.on_duplicate_key_update(
            mabang_id=insert_stmt.inserted.mabang_id,
            batch_no=insert_stmt.inserted.batch_no,
            shipp_name=insert_stmt.inserted.shipp_name,
            shipment_status=insert_stmt.inserted.shipment_status,
            status=insert_stmt.inserted.status,
            is_over=insert_stmt.inserted.is_over,
            shop_id=insert_stmt.inserted.shop_id,
            shop_name=insert_stmt.inserted.shop_name,
            warehouse_id=insert_stmt.inserted.warehouse_id,
            warehouse_name=insert_stmt.inserted.warehouse_name,
            warehouse_code=insert_stmt.inserted.warehouse_code,
            fba_warehouse_id=insert_stmt.inserted.fba_warehouse_id,
            city_code=insert_stmt.inserted.city_code,
            startport_code=insert_stmt.inserted.startport_code,
            endport_code=insert_stmt.inserted.endport_code,
            content=insert_stmt.inserted.content,
            total_item_count=insert_stmt.inserted.total_item_count,
            total_apply_qty=insert_stmt.inserted.total_apply_qty,
            total_delivery_qty=insert_stmt.inserted.total_delivery_qty,
            total_received_qty=insert_stmt.inserted.total_received_qty,
            total_box_count=insert_stmt.inserted.total_box_count,
            box_info_json=insert_stmt.inserted.box_info_json,
            heading_cost_json=insert_stmt.inserted.heading_cost_json,
            express_time=insert_stmt.inserted.express_time,
            create_time=insert_stmt.inserted.create_time,
            time_last_modified=insert_stmt.inserted.time_last_modified,
            over_time=insert_stmt.inserted.over_time,
            raw_data=insert_stmt.inserted.raw_data,
            sync_time=now
        )
        self.db.execute(on_dup_stmt)

        # 2. 批量删除旧明细后批量写入新明细
        shipment_ids = list(shipment_rows_map.keys())
        if shipment_ids:
            self.db.query(MabangFbaShipmentItem).filter(
                MabangFbaShipmentItem.shipment_id.in_(shipment_ids)
            ).delete(synchronize_session=False)

        all_item_rows: List[Dict[str, Any]] = []
        for s_id in shipment_ids:
            all_item_rows.extend(item_rows_by_shipment.get(s_id, []))

        if all_item_rows:
            self.db.bulk_insert_mappings(MabangFbaShipmentItem, all_item_rows)

        self.db.commit()
        return len(shipment_rows), len(all_item_rows)

    def sync_mabang_fba_shipments(
        self,
        status: Optional[str] = "",
        shipment_ids: Optional[str] = None,
        batch_noes: Optional[str] = None,
        create_time_start: Optional[str] = None,
        create_time_end: Optional[str] = None,
        time_last_modified_start: Optional[str] = None,
        time_last_modified_end: Optional[str] = None,
        page_size: int = 100,
        max_pages: int = 200
    ) -> Dict[str, Any]:
        """
        同步马帮FBA货件/调拨发货列表 (hwc-shippbatch-get-shipment-list)
        支持全量分页拉取、按修改时间增量同步、按创建时间同步、按货件单号/批次号定向拉取。
        """
        adapter = AdapterFactory.get_adapter("MABANG")
        if not hasattr(adapter, "query_fba_shipment_list"):
            return {"success": False, "message": "马帮适配器未实现 query_fba_shipment_list 方法"}

        page = 1
        total_fetched = 0
        total_saved = 0
        total_items_saved = 0
        remote_total = 0

        while page <= max_pages:
            res = adapter.query_fba_shipment_list(
                page=page,
                page_size=page_size,
                status=status if status is not None else "",
                shipment_ids=shipment_ids,
                batch_noes=batch_noes,
                create_time_start=create_time_start,
                create_time_end=create_time_end,
                time_last_modified_start=time_last_modified_start,
                time_last_modified_end=time_last_modified_end
            )

            if not res or res.get("code") != 200:
                err_msg = res.get("message") if res else "接口无响应"
                logger.warning(f"拉取马帮FBA货件第 {page} 页返回异常: {err_msg}")
                if page == 1:
                    return {
                        "success": False,
                        "message": f"马帮FBA货件拉取失败: {err_msg}",
                        "total_shipments_fetched": total_fetched,
                        "total_shipments_saved": total_saved,
                        "total_items_saved": total_items_saved
                    }
                break

            data_obj = res.get("data") or {}
            if isinstance(data_obj, dict):
                try:
                    remote_total = int(data_obj.get("total") or 0)
                except Exception:
                    remote_total = 0
                raw_list = data_obj.get("lists") or data_obj.get("data") or data_obj.get("list") or []
            elif isinstance(data_obj, list):
                raw_list = data_obj
            else:
                raw_list = []

            if not raw_list:
                break

            total_fetched += len(raw_list)
            saved_s, saved_i = self.save_mabang_fba_shipments_batch(raw_list)
            total_saved += saved_s
            total_items_saved += saved_i

            if len(raw_list) < page_size:
                break
            if remote_total > 0 and total_fetched >= remote_total:
                break

            page += 1
            time.sleep(0.08)

        return {
            "success": True,
            "remote_total": remote_total,
            "pages_fetched": page,
            "total_shipments_fetched": total_fetched,
            "total_shipments_saved": total_saved,
            "total_items_saved": total_items_saved
        }


    def save_single_yuancang_return_order(self, raw_data: Dict[str, Any]) -> Tuple[bool, int, int]:
        """
        保存/更新单条元仓退货单（单头 + 申请明细 returnDetails + 验货明细 returnCheckDetails）
        :return: (是否成功, 申请明细保存数, 验货明细保存数)
        """
        if not isinstance(raw_data, dict):
            return False, 0, 0

        return_order_sn = raw_data.get("returnOrderSn")
        if not return_order_sn:
            return False, 0, 0

        now = datetime.now()

        def _parse_time(t_val):
            if not t_val:
                return None
            try:
                return datetime.strptime(str(t_val)[:19], "%Y-%m-%d %H:%M:%S")
            except Exception:
                return None

        sign_time = _parse_time(raw_data.get("signTime"))
        check_time = _parse_time(raw_data.get("checkTime"))
        policy_time = _parse_time(raw_data.get("policyTime"))
        finish_time = _parse_time(raw_data.get("finishTime"))
        created_at = _parse_time(raw_data.get("createTime") or raw_data.get("createdAt"))
        updated_at = _parse_time(raw_data.get("updateTime") or raw_data.get("updatedAt"))

        return_details = raw_data.get("returnDetails") or []
        check_details = raw_data.get("returnCheckDetails") or []

        # 统计数量 (按新规则：良品上架=shiftNum, 不良品上架=quantity+abnormalQuantity-shiftNum)
        total_sku_count = len(set(
            [d.get("customerSku") for d in return_details if d.get("customerSku")] +
            [cd.get("customerSku") for cd in check_details if cd.get("customerSku")]
        ))
        total_apply_qty = sum([int(d.get("quantity") or 0) for d in return_details])
        total_check_qty = sum([int(cd.get("quantity") or 0) for cd in check_details])
        total_good_shelve_qty = sum([int(cd.get("shiftNum") or 0) for cd in check_details])
        total_unqualified_qty = sum([
            max(0, int(cd.get("quantity") or 0) + int(cd.get("abnormalQuantity") or 0) - int(cd.get("shiftNum") or 0))
            for cd in check_details
        ])
        total_destruct_qty = sum([int(cd.get("destructionQuantity") or 0) for cd in check_details])
        total_send_back_qty = sum([int(cd.get("sendBackQuantity") or 0) for cd in check_details])

        check_images_raw = raw_data.get("checkImages")
        check_images_str = json.dumps(check_images_raw, ensure_ascii=False) if isinstance(check_images_raw, (list, dict)) else str(check_images_raw or "")

        head_stmt = insert(YuancangReturnOrder).values(
            return_order_sn=return_order_sn,
            customer_return_order_sn=raw_data.get("customerReturnOrderSn"),
            customer_order_sn=raw_data.get("customerOrderSn"),
            platform_code=raw_data.get("platformCode"),
            shop_name=raw_data.get("shopName"),
            site_code=raw_data.get("siteCode"),
            platform_order_id=raw_data.get("platformOrderId"),
            tracking_number=raw_data.get("trackingNumber"),
            receive_warehouse_code=raw_data.get("receiveWarehouseCode"),
            receive_warehouse_name=raw_data.get("receiveWarehouseName"),
            owner_code=raw_data.get("ownerCode"),
            owner_name=raw_data.get("ownerName"),
            delivery_type=int(raw_data.get("deliveryType")) if raw_data.get("deliveryType") is not None else None,
            delivery_type_desc=raw_data.get("deliveryTypeDescription"),
            return_type=int(raw_data.get("returnType")) if raw_data.get("returnType") is not None else None,
            return_type_desc=raw_data.get("returnTypeDescription"),
            return_status=int(raw_data.get("returnStatus")) if raw_data.get("returnStatus") is not None else None,
            return_status_desc=raw_data.get("returnStatusDescription"),
            return_reason=raw_data.get("returnReason"),
            check_remark=raw_data.get("checkRemark"),
            check_images=check_images_str,
            total_sku_count=total_sku_count,
            total_apply_quantity=total_apply_qty,
            total_check_quantity=total_check_qty,
            total_good_shelve_quantity=total_good_shelve_qty,
            total_unqualified_quantity=total_unqualified_qty,
            total_destruction_quantity=total_destruct_qty,
            total_send_back_quantity=total_send_back_qty,
            sign_time=sign_time,
            check_time=check_time,
            policy_time=policy_time,
            finish_time=finish_time,
            created_at=created_at,
            updated_at=updated_at,
            raw_data=json.dumps(raw_data, ensure_ascii=False),
            sync_time=now
        )

        on_dup_head = head_stmt.on_duplicate_key_update(
            customer_return_order_sn=head_stmt.inserted.customer_return_order_sn,
            customer_order_sn=head_stmt.inserted.customer_order_sn,
            platform_code=func.coalesce(head_stmt.inserted.platform_code, YuancangReturnOrder.platform_code),
            shop_name=func.coalesce(head_stmt.inserted.shop_name, YuancangReturnOrder.shop_name),
            site_code=func.coalesce(head_stmt.inserted.site_code, YuancangReturnOrder.site_code),
            platform_order_id=head_stmt.inserted.platform_order_id,
            tracking_number=head_stmt.inserted.tracking_number,
            receive_warehouse_code=head_stmt.inserted.receive_warehouse_code,
            receive_warehouse_name=head_stmt.inserted.receive_warehouse_name,
            owner_code=head_stmt.inserted.owner_code,
            owner_name=head_stmt.inserted.owner_name,
            delivery_type=head_stmt.inserted.delivery_type,
            delivery_type_desc=head_stmt.inserted.delivery_type_desc,
            return_type=head_stmt.inserted.return_type,
            return_type_desc=head_stmt.inserted.return_type_desc,
            return_status=head_stmt.inserted.return_status,
            return_status_desc=head_stmt.inserted.return_status_desc,
            return_reason=head_stmt.inserted.return_reason,
            check_remark=head_stmt.inserted.check_remark,
            check_images=head_stmt.inserted.check_images,
            total_sku_count=head_stmt.inserted.total_sku_count,
            total_apply_quantity=head_stmt.inserted.total_apply_quantity,
            total_check_quantity=head_stmt.inserted.total_check_quantity,
            total_good_shelve_quantity=head_stmt.inserted.total_good_shelve_quantity,
            total_unqualified_quantity=head_stmt.inserted.total_unqualified_quantity,
            total_destruction_quantity=head_stmt.inserted.total_destruction_quantity,
            total_send_back_quantity=head_stmt.inserted.total_send_back_quantity,
            sign_time=head_stmt.inserted.sign_time,
            check_time=head_stmt.inserted.check_time,
            policy_time=head_stmt.inserted.policy_time,
            finish_time=head_stmt.inserted.finish_time,
            created_at=head_stmt.inserted.created_at,
            updated_at=head_stmt.inserted.updated_at,
            raw_data=head_stmt.inserted.raw_data,
            sync_time=head_stmt.inserted.sync_time
        )
        self.db.execute(on_dup_head)

        # 幂等清理旧的明细数据并写入最新数据
        self.db.query(YuancangReturnOrderDetail).filter(
            YuancangReturnOrderDetail.return_order_sn == return_order_sn
        ).delete(synchronize_session=False)

        self.db.query(YuancangReturnOrderCheckDetail).filter(
            YuancangReturnOrderCheckDetail.return_order_sn == return_order_sn
        ).delete(synchronize_session=False)

        saved_apply_cnt = 0
        for d in return_details:
            sku = d.get("customerSku")
            if not sku:
                continue
            detail_obj = YuancangReturnOrderDetail(
                return_order_sn=return_order_sn,
                customer_sku=str(sku).strip(),
                product_name=d.get("productName"),
                quantity=int(d.get("quantity") or 0),
                raw_data=json.dumps(d, ensure_ascii=False),
                sync_time=now
            )
            self.db.add(detail_obj)
            saved_apply_cnt += 1

        saved_check_cnt = 0
        for cd in check_details:
            sku = cd.get("customerSku")
            if not sku:
                continue
            qty_val = int(cd.get("quantity") or 0)
            abn_val = int(cd.get("abnormalQuantity") or 0)
            shift_val = int(cd.get("shiftNum") or 0)
            # 良品上架 = shiftNum，不良品上架 = quantity + abnormalQuantity - shiftNum
            calc_good_qty = shift_val
            calc_unqual_qty = max(0, qty_val + abn_val - shift_val)

            check_obj = YuancangReturnOrderCheckDetail(
                return_order_sn=return_order_sn,
                customer_sku=str(sku).strip(),
                product_name=cd.get("productName"),
                quantity=qty_val,
                abnormal_quantity=abn_val,
                good_shelve_quantity=calc_good_qty,
                unqualified_shelve_quantity=calc_unqual_qty,
                send_back_quantity=int(cd.get("sendBackQuantity") or 0),
                destruction_quantity=int(cd.get("destructionQuantity") or 0),
                shift_num=shift_val,
                raw_data=json.dumps(cd, ensure_ascii=False),
                sync_time=now
            )
            self.db.add(check_obj)
            saved_check_cnt += 1

        self.db.commit()
        return True, saved_apply_cnt, saved_check_cnt

    def sync_yuancang_return_orders_incremental_watermark(
        self,
        safety_buffer_seconds: int = 600,
        max_chunk_days: int = 7,
        force_start_time: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        基于高水位线（Watermark）推进与防漏单安全重叠缓冲机制的元仓退货单增量同步：
        1. 寻找同步起始点：
           - 优先使用 force_start_time；
           - 否则读取系统配置 'yuancang_return_orders_sync_watermark'；
           - 若未设定则读取初始基准时间 'yuancang_return_orders_initial_base_time'；
           - 若均未设定，则默认回退到当前时刻前 7 天 (max_chunk_days)。
        2. 防漏单安全重叠缓冲 (Safety Overlap Window):
           - 实际调用元仓接口查询的 updateTimeFrom = 当前切片起始水位线 - safety_buffer_seconds (默认回退10分钟/600秒)；
           - 彻底避免元仓海外仓在单据验货上架与事务提交时的临界时间差漏单；
           - 单据入库采用 ON DUPLICATE KEY UPDATE，重叠拉取 100% 幂等安全。
        3. 自适应分段切片推进：
           - 若起始点距离当前时间跨度 > max_chunk_days，自动按每段 max_chunk_days 向前滚动切片；
           - 每个切片拉取完毕后自动触发该批次单据的平台/店铺/站点信息批量富化；
        4. 水位线持久化：
           - 每个分段切片同步成功后，实时将该切片结束时间推进持久化至数据库配置 yuancang_return_orders_sync_watermark。
        """
        now = datetime.now()
        now_str = now.strftime("%Y-%m-%d %H:%M:%S")

        # 1. 确定起始时间点
        watermark_val = None
        if force_start_time and force_start_time.strip():
            watermark_val = force_start_time.strip()
        else:
            watermark_val = self.get_system_config_value("yuancang_return_orders_sync_watermark")
            if not watermark_val or not watermark_val.strip():
                watermark_val = self.get_system_config_value("yuancang_return_orders_initial_base_time")

        if not watermark_val or not watermark_val.strip():
            default_start = now - timedelta(days=max_chunk_days)
            watermark_val = default_start.strftime("%Y-%m-%d %H:%M:%S")
            logger.info(f"未找到元仓退货单历史水位线与基准时间，采用默认起始点: {watermark_val}")

        try:
            cur_start_dt = datetime.strptime(watermark_val[:19], "%Y-%m-%d %H:%M:%S")
        except Exception:
            try:
                cur_start_dt = datetime.strptime(watermark_val[:10], "%Y-%m-%d")
            except Exception:
                cur_start_dt = now - timedelta(days=max_chunk_days)

        target_end_dt = now
        if cur_start_dt >= target_end_dt:
            logger.info(f"当前元仓退货单水位线 {cur_start_dt} 已处于最新时刻，无需推进")
            return {
                "success": True,
                "message": "当前水位线已为最新，无需同步",
                "watermark_start": watermark_val,
                "watermark_end": watermark_val,
                "total_orders_fetched": 0,
                "total_orders_saved": 0,
                "total_apply_details": 0,
                "total_check_details": 0,
                "slices_executed": 0
            }

        total_fetched = 0
        total_saved = 0
        total_apply_details = 0
        total_check_details = 0
        slice_logs = []
        slices_cnt = 0

        chunk_start_dt = cur_start_dt
        while chunk_start_dt < target_end_dt:
            slices_cnt += 1
            chunk_end_dt = chunk_start_dt + timedelta(days=max_chunk_days)
            if chunk_end_dt > target_end_dt:
                chunk_end_dt = target_end_dt

            # 应用防漏单安全重叠缓冲：起始查询时间往前推 safety_buffer_seconds
            actual_query_start_dt = chunk_start_dt - timedelta(seconds=safety_buffer_seconds)
            actual_start_str = actual_query_start_dt.strftime("%Y-%m-%d %H:%M:%S")
            actual_end_str = chunk_end_dt.strftime("%Y-%m-%d %H:%M:%S")

            logger.info(f"执行元仓退货单增量切片 #{slices_cnt}: [Watermark {chunk_start_dt.strftime('%Y-%m-%d %H:%M:%S')} -> {chunk_end_dt.strftime('%Y-%m-%d %H:%M:%S')}] (实际带缓冲查询参数: updateTimeFrom={actual_start_str}, updateTimeTo={actual_end_str})")

            res = self.sync_yuancang_return_orders(
                update_time_from=actual_start_str,
                update_time_to=actual_end_str,
                max_pages=1000
            )

            if not res.get("success"):
                err_msg = res.get("message", "增量同步窗口失败")
                logger.error(f"元仓退货单切片 #{slices_cnt} 同步失败: {err_msg}")
                return {
                    "success": False,
                    "message": f"在切片 {actual_start_str} ~ {actual_end_str} 增量拉取失败: {err_msg}",
                    "last_successful_watermark": chunk_start_dt.strftime("%Y-%m-%d %H:%M:%S"),
                    "total_orders_fetched": total_fetched,
                    "total_orders_saved": total_saved,
                    "total_apply_details": total_apply_details,
                    "total_check_details": total_check_details,
                    "slice_logs": slice_logs
                }

            f_cnt = res.get("total_orders_fetched", 0)
            s_cnt = res.get("total_orders_saved", 0)
            a_cnt = res.get("total_apply_details", 0)
            c_cnt = res.get("total_check_details", 0)

            total_fetched += f_cnt
            total_saved += s_cnt
            total_apply_details += a_cnt
            total_check_details += c_cnt
            slice_logs.append(f"{actual_start_str}~{actual_end_str}: 拉取{f_cnt}单/入库{s_cnt}单/申请明细{a_cnt}条/验货明细{c_cnt}条")

            # 切片成功，推进并持久化高水位线到 chunk_end_dt
            new_watermark_str = chunk_end_dt.strftime("%Y-%m-%d %H:%M:%S")
            self.set_system_config_value(
                key="yuancang_return_orders_sync_watermark",
                value=new_watermark_str,
                description="元仓退货单增量同步当前时间高水位线(下次执行起点)"
            )

            # 推进到下一分段
            chunk_start_dt = chunk_end_dt
            if chunk_start_dt < target_end_dt:
                time.sleep(0.3)

        return {
            "success": True,
            "watermark_start": watermark_val,
            "watermark_end": target_end_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "total_orders_fetched": total_fetched,
            "total_orders_saved": total_saved,
            "total_apply_details": total_apply_details,
            "total_check_details": total_check_details,
            "slices_executed": slices_cnt,
            "slice_logs": slice_logs
        }

    def sync_yuancang_return_orders(
        self,
        create_time_from: Optional[str] = None,
        create_time_to: Optional[str] = None,
        update_time_from: Optional[str] = None,
        update_time_to: Optional[str] = None,
        return_order_sn: Optional[str] = None,
        customer_return_order_sn: Optional[str] = None,
        customer_order_sn: Optional[str] = None,
        order_sns: Optional[List[str]] = None,
        tracking_number: Optional[str] = None,
        receive_warehouse_code: Optional[str] = None,
        return_status: Optional[int] = None,
        max_pages: int = 1000
    ) -> Dict[str, Any]:
        """
        同步元仓退货单列表（支持增量、指定单号、批量单号及条件同步）
        """
        adapter = AdapterFactory.get_adapter("YUANCANG")
        if not hasattr(adapter, "query_return_order_list"):
            return {"success": False, "message": "元仓适配器未实现 query_return_order_list 方法"}

        # 如果指定了批量或单个订单号列表，则执行精准定向拉取
        target_sns = []
        if order_sns:
            for s in order_sns:
                if str(s).strip():
                    target_sns.append(str(s).strip())
        if customer_order_sn and customer_order_sn.strip() not in target_sns:
            target_sns.append(customer_order_sn.strip())
        if return_order_sn and return_order_sn.strip() not in target_sns:
            target_sns.append(return_order_sn.strip())
        if customer_return_order_sn and customer_return_order_sn.strip() not in target_sns:
            target_sns.append(customer_return_order_sn.strip())

        if target_sns:
            total_fetched = 0
            total_saved = 0
            total_apply_details = 0
            total_check_details = 0
            synced_return_order_sns: List[str] = []

            for sn in target_sns:
                # 依据单号特征智能匹配查询参数：RG 开头优先作为 returnOrderSn，否则优先作为 customerOrderSn
                queries_to_try = []
                if sn.upper().startswith("RG"):
                    queries_to_try.append({"return_order_sn": sn})
                    queries_to_try.append({"customer_order_sn": sn})
                else:
                    queries_to_try.append({"customer_order_sn": sn})
                    queries_to_try.append({"return_order_sn": sn})
                    queries_to_try.append({"customer_return_order_sn": sn})

                found_for_sn = False
                for q_params in queries_to_try:
                    res = adapter.query_return_order_list(
                        page=1,
                        page_size=50,
                        **q_params
                    )
                    if res and res.get("state") == "000001":
                        items_list = (res.get("data") or {}).get("list") or []
                        if items_list:
                            total_fetched += len(items_list)
                            for item in items_list:
                                ok, a_cnt, c_cnt = self.save_single_yuancang_return_order(item)
                                if ok:
                                    total_saved += 1
                                    total_apply_details += a_cnt
                                    total_check_details += c_cnt
                                    r_sn = item.get("returnOrderSn")
                                    if r_sn:
                                        synced_return_order_sns.append(str(r_sn).strip())
                            found_for_sn = True
                            break
                    if found_for_sn:
                        break

            # 自动触发定向富化
            enrich_res = None
            if synced_return_order_sns:
                try:
                    enrich_res = self.enrich_yuancang_return_orders_batch(
                        return_order_sns=synced_return_order_sns,
                        limit=max(200, len(synced_return_order_sns))
                    )
                except Exception as e:
                    logger.warning(f"指定单号元仓退货单富化异常: {e}")

            return {
                "success": True,
                "total_orders_fetched": total_fetched,
                "total_orders_saved": total_saved,
                "total_apply_details": total_apply_details,
                "total_check_details": total_check_details,
                "enrich_result": enrich_res
            }

        # 常规按时间/状态分页拉取
        page = 1
        page_size = 50
        total_fetched = 0
        total_saved = 0
        total_apply_details = 0
        total_check_details = 0
        synced_return_order_sns: List[str] = []

        while page <= max_pages:
            res = adapter.query_return_order_list(
                return_order_sn=return_order_sn,
                customer_return_order_sn=customer_return_order_sn,
                customer_order_sn=customer_order_sn,
                tracking_number=tracking_number,
                receive_warehouse_code=receive_warehouse_code,
                return_status=return_status,
                create_time_from=create_time_from,
                create_time_to=create_time_to,
                update_time_from=update_time_from,
                update_time_to=update_time_to,
                page=page,
                page_size=page_size
            )

            if not res or res.get("state") != "000001":
                msg = res.get("msg") or "未知错误"
                if page == 1:
                    return {"success": False, "message": f"元仓退货单拉取失败: {msg}"}
                break

            data_obj = res.get("data") or {}
            items_list = data_obj.get("list") or []
            if not items_list:
                break

            total_fetched += len(items_list)
            for item in items_list:
                ok, a_cnt, c_cnt = self.save_single_yuancang_return_order(item)
                if ok:
                    total_saved += 1
                    total_apply_details += a_cnt
                    total_check_details += c_cnt
                    sn = item.get("returnOrderSn")
                    if sn:
                        synced_return_order_sns.append(str(sn).strip())

            if len(items_list) < page_size:
                break
            page += 1

        # 同步完成后，精准触发本次同步新增/更新单据的批量富化（平台/店铺/站点）
        enrich_res = None
        try:
            if synced_return_order_sns:
                enrich_res = self.enrich_yuancang_return_orders_batch(
                    return_order_sns=synced_return_order_sns,
                    limit=max(500, len(synced_return_order_sns))
                )
            else:
                enrich_res = self.enrich_yuancang_return_orders_batch(limit=200)
            logger.info(f"元仓退货单同步完成后自动富化: {enrich_res}")
        except Exception as e:
            logger.warning(f"元仓退货单自动富化异常: {e}")

        return {
            "success": True,
            "total_orders_fetched": total_fetched,
            "total_orders_saved": total_saved,
            "total_apply_details": total_apply_details,
            "total_check_details": total_check_details,
            "enrich_result": enrich_res
        }

    def enrich_yuancang_return_orders_batch(self, limit: int = 200, return_order_sns: Optional[List[str]] = None) -> Dict[str, Any]:
        """
        批量富化元仓退货单的销售平台(platformCode)、店铺(shopName)、站点(siteCode)
        数据来源于元仓出库订单详情接口 /api/openPlatform/order/details
        :param limit: 最大处理条数
        :param return_order_sns: 指定退货单号列表；如未指定，则抓取 order_enrich_status=0 的退货单（按最新单据倒序优先富化）
        """
        from models.entities import YuancangReturnOrder
        adapter = AdapterFactory.get_adapter("YUANCANG")
        if not hasattr(adapter, "query_order_details_batch"):
            return {"success": False, "message": "元仓适配器未实现 query_order_details_batch 方法"}

        # 1. 查找待富化的退货单
        q = self.db.query(YuancangReturnOrder).filter(
            YuancangReturnOrder.customer_order_sn.isnot(None),
            YuancangReturnOrder.customer_order_sn != ""
        )
        if return_order_sns:
            clean_sns = [str(x).strip() for x in return_order_sns if str(x).strip()]
            if clean_sns:
                from sqlalchemy import or_
                q = q.filter(or_(
                    YuancangReturnOrder.return_order_sn.in_(clean_sns),
                    YuancangReturnOrder.customer_order_sn.in_(clean_sns),
                    YuancangReturnOrder.customer_return_order_sn.in_(clean_sns),
                    YuancangReturnOrder.platform_order_id.in_(clean_sns)
                ))
        else:
            q = q.filter(YuancangReturnOrder.order_enrich_status == 0)

        # 优先富化最新的退货单
        orders = q.order_by(YuancangReturnOrder.id.desc()).limit(limit).all()
        if not orders:
            return {
                "success": True, 
                "target_orders": 0,
                "total_candidates": 0,
                "unique_customer_orders": 0,
                "unique_orders": 0,
                "enriched_count": 0, 
                "enriched": 0,
                "not_found_count": 0,
                "not_found": 0,
                "message": "没有待富化的元仓退货单"
            }

        # 2. 提取唯一的 customer_order_sn 列表
        cust_order_sn_map = {}
        for o in orders:
            sn = str(o.customer_order_sn).strip()
            if sn:
                cust_order_sn_map.setdefault(sn, []).append(o)

        unique_cust_sns = list(cust_order_sn_map.keys())
        # 3. 批量查询元仓出库订单详情
        details_map = adapter.query_order_details_batch(unique_cust_sns)

        enriched_count = 0
        missing_count = 0
        for sn, ord_objs in cust_order_sn_map.items():
            detail = details_map.get(sn)
            if detail:
                p_code = detail.get("platformCode")
                s_name = detail.get("shopName")
                s_code = detail.get("siteCode")
                for o in ord_objs:
                    o.platform_code = p_code
                    o.shop_name = s_name
                    o.site_code = s_code
                    o.order_enrich_status = 1  # 已富化
                    enriched_count += 1
            else:
                for o in ord_objs:
                    o.order_enrich_status = 2  # 无对应出库单详情
                    missing_count += 1

        self.db.commit()
        return {
            "success": True,
            "target_orders": len(orders),
            "total_candidates": len(orders),
            "unique_customer_orders": len(unique_cust_sns),
            "unique_orders": len(unique_cust_sns),
            "enriched_count": enriched_count,
            "enriched": enriched_count,
            "not_found_count": missing_count,
            "not_found": missing_count
        }

    def initialize_history_yuancang_return_orders(
        self,
        start_date_str: str,
        end_date_str: str
    ) -> Dict[str, Any]:
        """
        元仓退货单历史全量初始化：按月切片滚动推进下载
        严格规避元仓API“单次查询时间跨度不能超过3个月”的限制
        :param start_date_str: 起始日期 YYYY-MM-DD
        :param end_date_str: 截止日期 YYYY-MM-DD
        """
        start_dt = datetime.strptime(start_date_str.strip(), "%Y-%m-%d")
        end_dt = datetime.strptime(end_date_str.strip(), "%Y-%m-%d")
        curr_dt = start_dt
        grand_fetched = 0
        grand_saved = 0
        grand_apply_details = 0
        grand_check_details = 0
        slice_logs = []

        import time

        while curr_dt <= end_dt:
            next_month = curr_dt.month + 1 if curr_dt.month < 12 else 1
            next_year = curr_dt.year if curr_dt.month < 12 else curr_dt.year + 1
            slice_end = datetime(next_year, next_month, 1) - timedelta(seconds=1)
            if slice_end > end_dt:
                slice_end = datetime(end_dt.year, end_dt.month, end_dt.day, 23, 59, 59)

            t_start = curr_dt.strftime("%Y-%m-%d 00:00:00")
            t_end = slice_end.strftime("%Y-%m-%d 23:59:59")

            res = self.sync_yuancang_return_orders(create_time_from=t_start, create_time_to=t_end, max_pages=300)
            if not res.get("success"):
                return {"success": False, "message": f"在切片 {t_start} ~ {t_end} 初始化失败: {res.get('message')}"}

            f_cnt = res.get("total_orders_fetched", 0)
            s_cnt = res.get("total_orders_saved", 0)
            a_cnt = res.get("total_apply_details", 0)
            c_cnt = res.get("total_check_details", 0)
            grand_fetched += f_cnt
            grand_saved += s_cnt
            grand_apply_details += a_cnt
            grand_check_details += c_cnt
            slice_logs.append(f"{t_start[:10]}~{t_end[:10]}: 拉取{f_cnt}单/入库{s_cnt}单/申请明细{a_cnt}条/验货明细{c_cnt}条")

            curr_dt = datetime(next_year, next_month, 1)
            time.sleep(0.3)

        return {
            "success": True,
            "total_orders_fetched": grand_fetched,
            "total_orders_saved": grand_saved,
            "total_apply_details": grand_apply_details,
            "total_check_details": grand_check_details,
            "slice_logs": slice_logs
        }

    def compensate_single_yuancang_return_order_to_mabang(
        self,
        return_order_sn: str,
        register_type: int = 1,
        return_type_category: int = 2,
        business_type: int = 1,
        is_sku_storage: int = 1,
        is_clear_zero: int = 1,
        source: Optional[str] = None,
        custom_remark: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        将单笔元仓退货单（特别是'推广赠品出库'等海外仓自建退货单）补偿推送到马帮ERP创建退货单 (order-do-return-order)
        """
        from models.entities import YuancangReturnOrder, YuancangReturnOrderDetail, YuancangReturnOrderCheckDetail
        order = self.db.query(YuancangReturnOrder).filter(YuancangReturnOrder.return_order_sn == return_order_sn).first()
        if not order:
            return {"success": False, "message": f"未找到元仓退货单: {return_order_sn}"}

        # 获取平台订单号 (优先 platform_order_id，次选 customer_order_sn)
        target_platform_order_id = (order.platform_order_id or order.customer_order_sn or "").strip()
        if not target_platform_order_id:
            msg = "缺少平台/客户订单编号(platformOrderId/customerOrderSn)，无法向马帮创建退货单"
            order.compensate_mabang_status = 2
            order.compensate_mabang_msg = msg
            self.db.commit()
            return {"success": False, "message": msg}

        # 获取商品明细：按业务规则取海外仓实际验货良品上架数量 (good_shelve_quantity / shift_num)
        check_details = self.db.query(YuancangReturnOrderCheckDetail).filter(
            YuancangReturnOrderCheckDetail.return_order_sn == return_order_sn
        ).all()

        sku_qty_map: Dict[str, int] = {}
        for cd in check_details:
            sku_code = (cd.customer_sku or "").strip()
            qty = int(cd.good_shelve_quantity if cd.good_shelve_quantity is not None else (cd.shift_num or 0))
            if sku_code and qty > 0:
                sku_qty_map[sku_code] = sku_qty_map.get(sku_code, 0) + qty

        skulist = [{"stockSku": sku, "quantity": str(qty)} for sku, qty in sku_qty_map.items()]

        if not skulist:
            msg = "退货单无有效良品上架明细 (良品上架数量为0或无有效SKU)，无需向马帮创建退货单"
            order.compensate_mabang_status = 2
            order.compensate_mabang_msg = msg
            self.db.commit()
            return {"success": False, "message": msg}

        # 构造备注信息
        remark = custom_remark or f"元仓海外仓退货单[{return_order_sn}]补偿创建(店铺:{order.shop_name or '推广赠品出库'})"

        # 调用马帮创建退货单接口
        mabang_adapter = AdapterFactory.get_adapter("MABANG")
        if not hasattr(mabang_adapter, "create_return_order"):
            return {"success": False, "message": "马帮适配器未实现 create_return_order 方法"}

        try:
            res = mabang_adapter.create_return_order(
                platform_order_ids=[target_platform_order_id],
                skulist=skulist,
                register_type=register_type,
                return_type_category=return_type_category,
                business_type=business_type,
                remark=remark,
                return_tracknumber=order.tracking_number or "",
                is_sku_storage=is_sku_storage,
                is_clear_zero=is_clear_zero,
                source=source
            )
        except Exception as e:
            err_msg = f"调用马帮创建退货单接口网络异常: {str(e)}"
            order.compensate_mabang_status = 2
            order.compensate_mabang_msg = err_msg[:480]
            self.db.commit()
            return {"success": False, "message": err_msg}

        code = res.get("code")
        msg = res.get("message") or ""
        data = res.get("data")

        # 马帮接口规范：code 为 200 或 "200" 代表成功
        if code == 200 or str(code) == "200":
            success_msg = f"马帮创建退货单成功: {msg or 'OK'}"
            if data:
                success_msg += f" (返回: {json.dumps(data, ensure_ascii=False)})"
            order.compensate_mabang_status = 1
            order.compensate_mabang_msg = success_msg[:480]
            self.db.commit()
            return {
                "success": True,
                "message": success_msg,
                "data": data,
                "order_sn": return_order_sn,
                "platform_order_id": target_platform_order_id
            }
        else:
            fail_msg = f"马帮接口返回失败(code={code}): {msg}"
            order.compensate_mabang_status = 2
            order.compensate_mabang_msg = fail_msg[:480]
            self.db.commit()
            return {
                "success": False,
                "message": fail_msg,
                "order_sn": return_order_sn,
                "raw_response": res
            }

    def compensate_promo_return_orders_batch(
        self,
        limit: int = 50,
        return_order_sns: Optional[List[str]] = None,
        force_retry_failed: bool = False,
        shop_keyword: Optional[str] = "推广赠品",
        return_status: Optional[Union[int, str, List[Union[int, str]]]] = None,
        create_time_from: Optional[str] = None,
        create_time_to: Optional[str] = None,
        finish_time_from: Optional[str] = None,
        finish_time_to: Optional[str] = None,
        update_time_from: Optional[str] = None,
        update_time_to: Optional[str] = None,
        receive_warehouse_code: Optional[str] = None,
        register_type: int = 1,
        return_type_category: int = 2,
        business_type: int = 1,
        is_sku_storage: int = 1,
        is_clear_zero: int = 1,
        source: Optional[str] = None,
        custom_remark: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        批量识别并补偿元仓推广赠品退货单向马帮ERP补建退货单
        :param limit: 最大批量处理笔数
        :param return_order_sns: 指定退货单列表（若指定则优先使用）
        :param force_retry_failed: 是否重新尝试状态为2(失败)的订单
        :param shop_keyword: 店铺特征过滤关键字，默认 '推广赠品'，若为空则不限店铺
        :param return_status: 退货状态编码或列表 (如 60 或 [50, 60])
        :param create_time_from: 创建时间起始 (YYYY-MM-DD 或 YYYY-MM-DD HH:MM:SS)
        :param create_time_to: 创建时间截止
        :param finish_time_from: 完成时间起始
        :param finish_time_to: 完成时间截止
        :param update_time_from: 更新变动时间起始
        :param update_time_to: 更新变动时间截止
        :param receive_warehouse_code: 收货仓库编码过滤
        :param is_sku_storage: sku是否同时入库: 1是 0否
        :param is_clear_zero: 订单下sku是否清零: 1是 0否
        :param source: 退货单是否执行“售后规则”，如需执行增加参数: "201"
        """
        from models.entities import YuancangReturnOrder
        q = self.db.query(YuancangReturnOrder)

        if return_order_sns:
            clean_sns = [str(x).strip() for x in return_order_sns if str(x).strip()]
            if clean_sns:
                from sqlalchemy import or_
                q = q.filter(or_(
                    YuancangReturnOrder.return_order_sn.in_(clean_sns),
                    YuancangReturnOrder.customer_order_sn.in_(clean_sns),
                    YuancangReturnOrder.customer_return_order_sn.in_(clean_sns),
                    YuancangReturnOrder.platform_order_id.in_(clean_sns)
                ))
        else:
            # 1. 补偿状态过滤 (0: 未补偿/待补偿, 2: 失败)
            if force_retry_failed:
                q = q.filter(YuancangReturnOrder.compensate_mabang_status != 1)
            else:
                q = q.filter(YuancangReturnOrder.compensate_mabang_status == 0)

            # 2. 必须是已富化出库店铺且属于指定店铺 (如: 推广赠品出库)
            q = q.filter(YuancangReturnOrder.order_enrich_status == 1)
            if shop_keyword and shop_keyword.strip():
                q = q.filter(YuancangReturnOrder.shop_name.like(f"%{shop_keyword.strip()}%"))

            # 3. 退货状态过滤 (如 60: 已完成)
            if return_status is not None and str(return_status).strip() != "":
                if isinstance(return_status, list):
                    status_list = [int(s) for s in return_status if str(s).strip().isdigit() or str(s).strip().startswith("-")]
                    if status_list:
                        q = q.filter(YuancangReturnOrder.return_status.in_(status_list))
                elif str(return_status).strip().isdigit() or str(return_status).strip().startswith("-"):
                    q = q.filter(YuancangReturnOrder.return_status == int(return_status))

            # 4. 创建时间过滤
            if create_time_from and create_time_from.strip():
                c_from = create_time_from.strip()
                if len(c_from) == 10:
                    c_from += " 00:00:00"
                q = q.filter(YuancangReturnOrder.created_at >= c_from)
            if create_time_to and create_time_to.strip():
                c_to = create_time_to.strip()
                if len(c_to) == 10:
                    c_to += " 23:59:59"
                q = q.filter(YuancangReturnOrder.created_at <= c_to)

            # 5. 完成时间过滤
            if finish_time_from and finish_time_from.strip():
                f_from = finish_time_from.strip()
                if len(f_from) == 10:
                    f_from += " 00:00:00"
                q = q.filter(YuancangReturnOrder.finish_time >= f_from)
            if finish_time_to and finish_time_to.strip():
                f_to = finish_time_to.strip()
                if len(f_to) == 10:
                    f_to += " 23:59:59"
                q = q.filter(YuancangReturnOrder.finish_time <= f_to)

            # 6. 最近更新变动时间过滤 (用于增量 Job)
            if update_time_from and update_time_from.strip():
                u_from = update_time_from.strip()
                if len(u_from) == 10:
                    u_from += " 00:00:00"
                q = q.filter(YuancangReturnOrder.updated_at >= u_from)
            if update_time_to and update_time_to.strip():
                u_to = update_time_to.strip()
                if len(u_to) == 10:
                    u_to += " 23:59:59"
                q = q.filter(YuancangReturnOrder.updated_at <= u_to)

            # 7. 收货仓库过滤
            if receive_warehouse_code and receive_warehouse_code.strip():
                q = q.filter(YuancangReturnOrder.receive_warehouse_code == receive_warehouse_code.strip())

        orders = q.order_by(YuancangReturnOrder.created_at.desc(), YuancangReturnOrder.id.desc()).limit(limit).all()
        if not orders:
            return {
                "success": True,
                "message": "没有符合补偿条件的元仓退货单",
                "total_candidates": 0,
                "total": 0,
                "success_count": 0,
                "fail_count": 0,
                "results": []
            }

        success_count = 0
        fail_count = 0
        details = []

        for o in orders:
            res = self.compensate_single_yuancang_return_order_to_mabang(
                return_order_sn=o.return_order_sn,
                register_type=register_type,
                return_type_category=return_type_category,
                business_type=business_type,
                is_sku_storage=is_sku_storage,
                is_clear_zero=is_clear_zero,
                source=source,
                custom_remark=custom_remark
            )
            if res.get("success"):
                success_count += 1
            else:
                fail_count += 1
            details.append({
                "return_order_sn": o.return_order_sn,
                "customer_order_sn": o.customer_order_sn,
                "shop_name": o.shop_name,
                "success": res.get("success"),
                "message": res.get("message")
            })

        return {
            "success": True,
            "message": f"批量补偿完成: 候选 {len(orders)} 单，成功 {success_count} 单，失败 {fail_count} 单",
            "total_candidates": len(orders),
            "total": len(orders),
            "success_count": success_count,
            "fail_count": fail_count,
            "results": details
        }


    def sync_mabang_inventory_orders(
        self,
        start_time: Optional[str] = None,
        end_time: Optional[str] = None,
        inventory_no_list: Optional[List[str]] = None,
        time_type: str = "now"
    ) -> Dict[str, Any]:
        """
        同步马帮库存盘点列表 (get-inventory-list-v2)
        支持根据时间范围或指定盘点单号列表同步，逐页拉取游标，解析主表与明细并存入数据库。
        注意：马帮接口要求时间段和单号至少填写一个，时间跨度不能过长；若未传单号且未传时间，默认按近25天时间段请求。
        """
        adapter = AdapterFactory.get_adapter("MABANG")
        if not hasattr(adapter, "query_inventory_orders_v2"):
            raise NotImplementedError("Mabang adapter does not implement query_inventory_orders_v2")

        # 容错：当未指定单号列表且未传时间范围时，自动补充默认近25天时间范围，避免接口报 0: 时间段和单号至少填写一个
        if not inventory_no_list and not (start_time and end_time):
            now = datetime.now()
            if not end_time:
                end_time = now.strftime("%Y-%m-%d %H:%M:%S")
            if not start_time:
                start_time = (now - timedelta(days=25)).strftime("%Y-%m-%d 00:00:00")

        cursor = None
        total_orders_fetched = 0
        total_orders_saved = 0
        total_items_saved = 0
        page_count = 0

        while True:
            page_count += 1
            res = adapter.query_inventory_orders_v2(
                start_time=start_time,
                end_time=end_time,
                inventory_no_list=inventory_no_list,
                cursor=cursor,
                page_size=100,
                time_type=time_type or "now"
            )

            if not res:
                break

            code = res.get("code")
            msg = res.get("message")
            if code != 200 and str(code) != "200":
                logger.warning(f"Mabang query_inventory_orders_v2 returned non-200: {code}, msg: {msg}")
                # 如果是权限未购买等非200提示，返回友好状态
                return {
                    "status": "warning" if "权限" in str(msg) else "error",
                    "message": msg or "请求马帮盘点接口失败",
                    "code": code,
                    "total_orders_fetched": total_orders_fetched,
                    "total_orders_saved": total_orders_saved,
                    "total_items_saved": total_items_saved
                }

            data = res.get("data") or {}
            inv_list = data.get("inventoryList") or []
            if not inv_list:
                break

            total_orders_fetched += len(inv_list)
            for ord_data in inv_list:
                saved_o, saved_i = self.save_single_inventory_order(ord_data)
                if saved_o:
                    total_orders_saved += 1
                total_items_saved += saved_i

            has_next = data.get("hasNext", False)
            next_cursor = data.get("nextCursor")
            if not has_next or not next_cursor or next_cursor == cursor:
                break
            cursor = next_cursor
            if page_count > 100:  # 保护上限
                break

        return {
            "status": "success",
            "total_orders_fetched": total_orders_fetched,
            "total_orders_saved": total_orders_saved,
            "total_items_saved": total_items_saved
        }

    def save_single_inventory_order(self, ord_data: Dict[str, Any]) -> Tuple[bool, int]:
        """
        保存单个盘点单及其所有 SKU 盘点明细到数据库
        """
        inv_no = str(ord_data.get("inventoryNo") or "").strip()
        if not inv_no:
            return False, 0

        from models.entities import MabangInventoryOrder, MabangInventoryOrderItem
        now = datetime.now()

        def parse_dt(val):
            if not val:
                return None
            try:
                return datetime.strptime(str(val).strip()[:19], "%Y-%m-%d %H:%M:%S")
            except Exception:
                return None

        c_time = parse_dt(ord_data.get("createTime"))
        sku_data_list = ord_data.get("skuData") or []

        total_skus = len(sku_data_list)
        total_diff_qty = 0
        for s in sku_data_list:
            try:
                diff_val = int(s.get("difference") or 0)
            except Exception:
                diff_val = int(s.get("quantity") or 0) - int(s.get("historyQuantity") or 0)
            total_diff_qty += diff_val

        raw_str = json.dumps(ord_data, ensure_ascii=False)

        # 1. 保存/更新主表
        stmt = insert(MabangInventoryOrder).values(
            inventory_no=inv_no,
            warehouse_code=ord_data.get("warehouseCode") or "",
            warehouse_name=ord_data.get("warehouseName") or "",
            check_status=ord_data.get("checkStatus") or "",
            check_oper=ord_data.get("checkOper") or "",
            operator_id=ord_data.get("operatorId") or "",
            remark=ord_data.get("remark") or "",
            total_sku_count=total_skus,
            total_diff_quantity=total_diff_qty,
            time_created=c_time,
            raw_data=raw_str,
            sync_time=now
        )
        on_dup = stmt.on_duplicate_key_update(
            warehouse_code=stmt.inserted.warehouse_code,
            warehouse_name=stmt.inserted.warehouse_name,
            check_status=stmt.inserted.check_status,
            check_oper=stmt.inserted.check_oper,
            operator_id=stmt.inserted.operator_id,
            remark=stmt.inserted.remark,
            total_sku_count=stmt.inserted.total_sku_count,
            total_diff_quantity=stmt.inserted.total_diff_quantity,
            time_created=stmt.inserted.time_created,
            raw_data=stmt.inserted.raw_data,
            sync_time=stmt.inserted.sync_time
        )
        self.db.execute(on_dup)

        # 2. 清理并重新保存该单据下的明细 (或者更新保存)
        # 为防止多仓位重复或明细更新，先删除当前单据旧明细再批量插入
        self.db.query(MabangInventoryOrderItem).filter(
            MabangInventoryOrderItem.inventory_no == inv_no
        ).delete(synchronize_session=False)

        saved_items_count = 0
        for s in sku_data_list:
            sku_code = str(s.get("stockSku") or "").strip()
            if not sku_code:
                continue
            
            qty = int(s.get("quantity") or 0)
            hist_qty = int(s.get("historyQuantity") or 0)
            diff = int(s.get("difference") if s.get("difference") is not None else (qty - hist_qty))

            item_entity = MabangInventoryOrderItem(
                inventory_no=inv_no,
                stock_sku=sku_code,
                stock_name=s.get("stockName") or "",
                grid_code=s.get("gridCode") or "",
                quantity=qty,
                history_quantity=hist_qty,
                difference=diff,
                raw_data=json.dumps(s, ensure_ascii=False),
                sync_time=now
            )
            self.db.add(item_entity)
            saved_items_count += 1

        self.db.commit()
        return True, saved_items_count

    def save_single_return_order(self, ord_data: Dict[str, Any]) -> Tuple[bool, int]:
        """
        保存单笔退货单及对应商品明细
        """
        refunds_order_id = str(ord_data.get("refundsOrderId") or "").strip()
        if not refunds_order_id:
            return False, 0

        def _parse_dt(val):
            if not val or str(val).startswith("0000"):
                return None
            try:
                return datetime.strptime(str(val).strip(), "%Y-%m-%d %H:%M:%S")
            except Exception:
                try:
                    return datetime.strptime(str(val).strip()[:10], "%Y-%m-%d")
                except Exception:
                    return None

        items_data = ord_data.get("item", [])
        total_sku_count = len(items_data) if isinstance(items_data, list) else 0
        total_return_qty = 0
        total_recv_qty = 0
        if isinstance(items_data, list):
            for it in items_data:
                try:
                    total_return_qty += int(it.get("quantity") or 0)
                    total_recv_qty += int(it.get("quantity1") or 0)
                except Exception:
                    pass

        raw_json_str = json.dumps(ord_data, ensure_ascii=False)
        now = datetime.now()

        def _to_clean_str(val):
            if val is None:
                return None
            s = str(val).strip()
            return s if s != "" else None

        ret_status_val = _to_clean_str(ord_data.get("return_status"))
        fba_flag_val = _to_clean_str(ord_data.get("fba_flag") if ord_data.get("fba_flag") is not None else ord_data.get("fbaFlag"))

        insert_stmt = insert(MabangReturnOrder).values(
            refunds_order_id=refunds_order_id,
            return_order_id=ord_data.get("returnOrderId") or ord_data.get("return_orderId"),
            platform_order_id=ord_data.get("platformOrderId"),
            sales_record_number=ord_data.get("salesRecordNumber"),
            shop_id=str(ord_data.get("shopId") or ""),
            shop_name=ord_data.get("shopName"),
            status=str(ord_data.get("status") or ""),
            receipt_status=str(ord_data.get("receipt_status") or ""),
            approval_status=str(ord_data.get("approval_status") or ""),
            return_status=ret_status_val,
            fba_flag=fba_flag_val,
            order_fee=str(ord_data.get("orderFee") or ""),
            currency_id=ord_data.get("currencyId"),
            country_code=ord_data.get("countryCode"),
            country_cn=ord_data.get("countryNameCN"),
            buyer_name=ord_data.get("buyerName"),
            buyer_user_id=ord_data.get("buyerUserId"),
            return_tracknumber=ord_data.get("return_tracknumber"),
            return_type=ord_data.get("return_type"),
            push_result=str(ord_data.get("push_result") or "")[:500] if ord_data.get("push_result") else None,
            employee_name=ord_data.get("employeeName"),
            cancel_employee_name=ord_data.get("cancelEmployeeName"),
            remark=ord_data.get("remark"),
            total_sku_count=total_sku_count,
            total_return_quantity=total_return_qty,
            total_received_quantity=total_recv_qty,
            create_date=_parse_dt(ord_data.get("createDate")),
            refund_time=_parse_dt(ord_data.get("refundTime")),
            in_time=_parse_dt(ord_data.get("inTime")),
            update_time=_parse_dt(ord_data.get("update_time")),
            raw_data=raw_json_str,
            sync_time=now
        )
        on_dup_stmt = insert_stmt.on_duplicate_key_update(
            return_order_id=insert_stmt.inserted.return_order_id,
            platform_order_id=insert_stmt.inserted.platform_order_id,
            sales_record_number=insert_stmt.inserted.sales_record_number,
            shop_name=insert_stmt.inserted.shop_name,
            status=insert_stmt.inserted.status,
            receipt_status=insert_stmt.inserted.receipt_status,
            approval_status=insert_stmt.inserted.approval_status,
            return_status=insert_stmt.inserted.return_status,
            fba_flag=insert_stmt.inserted.fba_flag,
            return_tracknumber=insert_stmt.inserted.return_tracknumber,
            return_type=insert_stmt.inserted.return_type,
            push_result=insert_stmt.inserted.push_result,
            employee_name=insert_stmt.inserted.employee_name,
            cancel_employee_name=insert_stmt.inserted.cancel_employee_name,
            remark=insert_stmt.inserted.remark,
            total_sku_count=insert_stmt.inserted.total_sku_count,
            total_return_quantity=insert_stmt.inserted.total_return_quantity,
            total_received_quantity=insert_stmt.inserted.total_received_quantity,
            refund_time=insert_stmt.inserted.refund_time,
            in_time=insert_stmt.inserted.in_time,
            update_time=insert_stmt.inserted.update_time,
            raw_data=insert_stmt.inserted.raw_data,
            sync_time=now
        )
        self.db.execute(on_dup_stmt)

        # 刷新明细：清空旧明细并插入新明细
        self.db.query(MabangReturnOrderItem).filter(MabangReturnOrderItem.refunds_order_id == refunds_order_id).delete()

        saved_items_count = 0
        if isinstance(items_data, list):
            for it in items_data:
                sku = it.get("stockSku")
                if not sku:
                    continue
                item_obj = MabangReturnOrderItem(
                    refunds_order_id=refunds_order_id,
                    return_order_id=ord_data.get("returnOrderId") or ord_data.get("return_orderId"),
                    detail_id=str(it.get("detailId") or ""),
                    stock_sku=str(sku).strip(),
                    stock_name=it.get("title"),
                    warehouse_id=str(it.get("stockWarehouseId") or ""),
                    warehouse_name=it.get("stockWarehouseName"),
                    warehouse_code=it.get("warehouseCode"),
                    grid_code=it.get("stockGrid"),
                    quantity=int(it.get("quantity") or 0),
                    quantity1=int(it.get("quantity1") or 0),
                    quantity2=int(it.get("quantity2") or 0),
                    sell_price=str(it.get("sellPrice") or ""),
                    cost_price=str(it.get("cost_price") or ""),
                    status=str(it.get("status") or ""),
                    stock_type=str(it.get("stock_type") or ""),
                    raw_data=json.dumps(it, ensure_ascii=False),
                    sync_time=now
                )
                self.db.add(item_obj)
                saved_items_count += 1

        self.db.commit()
        return True, saved_items_count

    def sync_mabang_return_orders(
        self,
        create_date_start: Optional[str] = None,
        create_date_end: Optional[str] = None,
        update_date_start: Optional[str] = None,
        update_date_end: Optional[str] = None,
        return_order_ids: Optional[List[str]] = None,
        platform_order_ids: Optional[List[str]] = None,
        max_pages: int = 100
    ) -> Dict[str, Any]:
        """
        同步马帮退货单列表（支持更新时间/创建时间/指定单号）
        """
        adapter = AdapterFactory.get_adapter("MABANG")
        if not hasattr(adapter, "query_return_order_list"):
            return {"success": False, "message": "马帮适配器未实现 query_return_order_list 方法"}

        page = 1
        total_fetched = 0
        total_saved = 0
        total_items = 0

        while page <= max_pages:
            res = adapter.query_return_order_list(
                create_date_start=create_date_start,
                create_date_end=create_date_end,
                update_date_start=update_date_start,
                update_date_end=update_date_end,
                return_order_ids=return_order_ids,
                platform_order_ids=platform_order_ids,
                page=page,
                rows_per_page=50
            )

            if not res or res.get("code") != 200:
                msg = res.get("message") if res else "接口无响应"
                if "权限没有购买" in msg:
                    return {"success": False, "message": "马帮提示: 此退货单接口权限尚未购买开通，请联系商务购买对应API权限。"}
                return {"success": False, "message": f"马帮退货单拉取失败: {msg}"}

            data_obj = res.get("data", {})
            orders = data_obj.get("data", [])
            page_count = int(data_obj.get("pageCount") or 1)

            if not orders:
                break

            total_fetched += len(orders)
            for ord in orders:
                ok, icnt = self.save_single_return_order(ord)
                if ok:
                    total_saved += 1
                    total_items += icnt

            if page >= page_count:
                break

            page += 1
            import time
            time.sleep(0.3)

        return {
            "success": True,
            "total_orders_fetched": total_fetched,
            "total_orders_saved": total_saved,
            "total_items_saved": total_items
        }

    def sync_mabang_return_orders_incremental_watermark(
        self,
        safety_buffer_seconds: int = 600,
        max_chunk_hours: int = 6,
        force_start_time: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        基于高水位线（Watermark）推进与防漏单安全缓冲机制的马帮退货订单增量同步：
        1. 寻找同步起始点：优先使用 force_start_time，否则读取数据库配置 'mabang_return_orders_sync_watermark'，
           若未设定则读取起始基准时间 'mabang_return_orders_initial_base_time'，若均未设定则默认回退到当前时刻前 24 小时。
        2. 防漏单安全重叠缓冲 (Safety Overlap Window)：
           查询起点 = 水位线时间 - safety_buffer_seconds (默认回退 10 分钟 / 600 秒)，
           防止马帮服务器在退货订单更新与事务提交时的微小延迟导致临界漏单（退货单保存采用幂等逻辑，重叠拉取安全）。
        3. 平滑切片滚动推进：
           若起始点距离当前时间跨度 > max_chunk_hours (推荐 6 小时平滑切片)，系统自动分段连续切片滚动拉取并推进水位线，直到追齐最新时间。
        4. 持久化水位线：
           每个切片窗口同步成功后，实时将该切片对应的结束时间推进持久化至数据库 system_configs (mabang_return_orders_sync_watermark)。
        """
        now = datetime.now()
        now_str = now.strftime("%Y-%m-%d %H:%M:%S")

        # 1. 确定起始时间点
        watermark_val = None
        if force_start_time and force_start_time.strip():
            watermark_val = force_start_time.strip()
        else:
            watermark_val = self.get_system_config_value("mabang_return_orders_sync_watermark")
            if not watermark_val or not watermark_val.strip():
                watermark_val = self.get_system_config_value("mabang_return_orders_initial_base_time")

        # 如果仍为空，回退到当前时间前 24 小时
        if not watermark_val or not watermark_val.strip():
            default_start = now - timedelta(hours=24)
            watermark_val = default_start.strftime("%Y-%m-%d %H:%M:%S")
            logger.info(f"未找到马帮退货订单历史水位线与基准时间，采用默认起始点: {watermark_val}")

        try:
            cur_start_dt = datetime.strptime(watermark_val[:19], "%Y-%m-%d %H:%M:%S")
        except Exception:
            try:
                cur_start_dt = datetime.strptime(watermark_val[:10], "%Y-%m-%d")
            except Exception:
                cur_start_dt = now - timedelta(hours=24)

        # 2. 如果水位线已处于最新时刻，无需推进
        target_end_dt = now
        if cur_start_dt >= target_end_dt:
            logger.info(f"马帮退货订单当前水位线 {cur_start_dt} 已处于最新时刻，无需推进")
            return {
                "success": True,
                "message": "当前水位线已为最新，无需同步",
                "watermark_start": watermark_val,
                "watermark_end": watermark_val,
                "total_orders_fetched": 0,
                "total_orders_saved": 0,
                "total_items_saved": 0,
                "slices_executed": 0
            }

        total_fetched = 0
        total_saved = 0
        total_items = 0
        slice_logs = []
        slices_cnt = 0

        chunk_start_dt = cur_start_dt
        while chunk_start_dt < target_end_dt:
            slices_cnt += 1
            chunk_end_dt = chunk_start_dt + timedelta(hours=max_chunk_hours)
            if chunk_end_dt > target_end_dt:
                chunk_end_dt = target_end_dt

            # 应用防漏单安全重叠缓冲：起始查询时间往前推 safety_buffer_seconds
            actual_query_start_dt = chunk_start_dt - timedelta(seconds=safety_buffer_seconds)
            actual_start_str = actual_query_start_dt.strftime("%Y-%m-%d %H:%M:%S")
            actual_end_str = chunk_end_dt.strftime("%Y-%m-%d %H:%M:%S")

            logger.info(f"执行马帮退货订单增量切片 #{slices_cnt}: [Watermark {chunk_start_dt.strftime('%Y-%m-%d %H:%M:%S')} -> {chunk_end_dt.strftime('%Y-%m-%d %H:%M:%S')}] (实际带缓冲查询参数: updateDateStart={actual_start_str}, updateDateEnd={actual_end_str})")

            res = self.sync_mabang_return_orders(
                update_date_start=actual_start_str,
                update_date_end=actual_end_str,
                max_pages=1000
            )

            if not res.get("success"):
                err_msg = res.get("message", "同步切片窗口失败")
                logger.error(f"退货单切片 #{slices_cnt} 同步失败: {err_msg}")
                return {
                    "success": False,
                    "message": f"在切片 {actual_start_str} ~ {actual_end_str} 增量拉取失败: {err_msg}",
                    "last_successful_watermark": chunk_start_dt.strftime("%Y-%m-%d %H:%M:%S"),
                    "total_orders_fetched": total_fetched,
                    "total_orders_saved": total_saved,
                    "total_items_saved": total_items,
                    "slice_logs": slice_logs
                }

            f_cnt = res.get("total_orders_fetched", 0)
            s_cnt = res.get("total_orders_saved", 0)
            i_cnt = res.get("total_items_saved", 0)
            total_fetched += f_cnt
            total_saved += s_cnt
            total_items += i_cnt
            slice_logs.append(f"{actual_start_str}~{actual_end_str}: 拉取{f_cnt}单/入库{s_cnt}单/明细{i_cnt}件")

            # 切片成功，推进并持久化高水位线到 chunk_end_dt
            new_watermark_str = chunk_end_dt.strftime("%Y-%m-%d %H:%M:%S")
            self.set_system_config_value(
                key="mabang_return_orders_sync_watermark",
                value=new_watermark_str,
                description="马帮退货订单增量同步当前时间高水位线(下次执行起点)"
            )

            # 推进到下一分段
            chunk_start_dt = chunk_end_dt
            if chunk_start_dt < target_end_dt:
                time.sleep(0.3)

        return {
            "success": True,
            "watermark_start": watermark_val,
            "watermark_end": target_end_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "total_orders_fetched": total_fetched,
            "total_orders_saved": total_saved,
            "total_items_saved": total_items,
            "slices_executed": slices_cnt,
            "slice_logs": slice_logs
        }

    def initialize_history_return_orders(self, start_date_str: str, end_date_str: str) -> Dict[str, Any]:
        """
        历史全量退货数据初始化下载：按月切片滚动推进下载
        :param start_date_str: 起始日期 YYYY-MM-DD
        :param end_date_str: 截止日期 YYYY-MM-DD
        """
        start_dt = datetime.strptime(start_date_str.strip(), "%Y-%m-%d")
        end_dt = datetime.strptime(end_date_str.strip(), "%Y-%m-%d")
        curr_dt = start_dt
        grand_fetched = 0
        grand_saved = 0
        grand_items = 0
        slice_logs = []

        import time

        while curr_dt <= end_dt:
            # 计算当月最后一天或者切片结束时间
            next_month = curr_dt.month + 1 if curr_dt.month < 12 else 1
            next_year = curr_dt.year if curr_dt.month < 12 else curr_dt.year + 1
            slice_end = datetime(next_year, next_month, 1) - timedelta(seconds=1)
            if slice_end > end_dt:
                slice_end = datetime(end_dt.year, end_dt.month, end_dt.day, 23, 59, 59)

            # 马帮 order-get-return-order-list 必须成对传入更新时间或创建时间
            t_start = curr_dt.strftime("%Y-%m-%d 00:00:00")
            t_end = slice_end.strftime("%Y-%m-%d 23:59:59")

            # 针对历史数据，按 createDateStart / createDateEnd 滚动查询
            res = self.sync_mabang_return_orders(create_date_start=t_start, create_date_end=t_end, max_pages=300)
            if not res.get("success"):
                return {"success": False, "message": f"在时间段 {t_start} ~ {t_end} 初始化失败: {res.get('message')}"}

            f_cnt = res.get("total_orders_fetched", 0)
            s_cnt = res.get("total_orders_saved", 0)
            i_cnt = res.get("total_items_saved", 0)
            grand_fetched += f_cnt
            grand_saved += s_cnt
            grand_items += i_cnt
            slice_logs.append(f"{t_start[:10]}~{t_end[:10]}: 拉取{f_cnt}单/入库{s_cnt}单/明细{i_cnt}条")

            # 推进到下月第 1 天
            curr_dt = datetime(next_year, next_month, 1)
            time.sleep(0.4)

        return {
            "success": True,
            "total_orders_fetched": grand_fetched,
            "total_orders_saved": grand_saved,
            "total_items_saved": grand_items,
            "slice_logs": slice_logs
        }


    def save_mabang_orders_batch(self, raw_orders: List[Dict[str, Any]], batch_size: int = 200) -> Tuple[int, int]:
        """
        高性能批量保存/更新马帮销售订单及商品明细 (Batch Upsert)
        采用分批微事务 (默认每批 200 单) MySQL ON DUPLICATE KEY UPDATE + 主键精准删除旧明细(杜绝二级索引间隙锁 Gap Lock) + 明细批量插入，
        大幅缩短锁持有时间，防止大事务引发 1205 锁等待超时或 1213 死锁，并在极端并发下自动降级为逐单重试落库。
        :param raw_orders: 接口返回的原始订单字典列表
        :param batch_size: 单事务处理的批次规模 (默认 200)
        :return: (saved_orders_count, saved_items_count)
        """
        if not raw_orders:
            return 0, 0

        from models.entities import MabangOrder, MabangOrderItem
        from sqlalchemy.dialects.mysql import insert

        now = datetime.now()

        def _parse_dt(dt_val):
            if not dt_val or str(dt_val).strip() in ("", "None", "null", "0000-00-00 00:00:00"):
                return None
            s = str(dt_val).strip()
            for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
                try:
                    return datetime.strptime(s, fmt)
                except ValueError:
                    pass
            return None

        def _safe_str(val, max_len=None):
            if val is None:
                return None
            s = str(val).strip()
            if max_len and len(s) > max_len:
                return s[:max_len]
            return s if s else None

        total_orders_saved = 0
        total_items_saved = 0

        # 分批处理，避免单个超大 SQL 导致 MySQL 排他锁持有时间过长及 1205 超时
        for chunk_start in range(0, len(raw_orders), batch_size):
            chunk_raw = raw_orders[chunk_start:chunk_start + batch_size]
            order_rows = []
            item_rows = []
            plat_order_ids = []

            for ord_data in chunk_raw:
                plat_order_id = str(ord_data.get("platformOrderId") or ord_data.get("platform_order_id") or "").strip()
                if not plat_order_id:
                    continue

                plat_order_ids.append(plat_order_id)
                items_data = ord_data.get("orderItem") or []
                if isinstance(items_data, dict):
                    items_data = [items_data]
                total_items_count = len(items_data) if isinstance(items_data, list) else 0
                total_qty = 0
                if isinstance(items_data, list):
                    for it in items_data:
                        try:
                            total_qty += int(it.get("quantity") or 0)
                        except Exception:
                            pass

                try:
                    raw_json_str = json.dumps(ord_data, ensure_ascii=False)
                except Exception:
                    raw_json_str = str(ord_data)

                # 单据 raw_data 超长容错：MySQL TEXT 上限为 65,535 字节。
                if raw_json_str and len(raw_json_str.encode("utf-8", errors="ignore")) > 60000:
                    raw_json_str = None

                order_row = {
                    "platform_order_id": plat_order_id[:128],
                    "erp_order_id": _safe_str(ord_data.get("erpOrderId"), 64),
                    "sales_record_number": _safe_str(ord_data.get("salesRecordNumber"), 128),
                    "platform_id": _safe_str(ord_data.get("platformId"), 64),
                    "platform_code": _safe_str(ord_data.get("platformCode"), 32),
                    "shop_id": _safe_str(ord_data.get("shopId"), 64),
                    "shop_name": _safe_str(ord_data.get("shopName"), 128),
                    "order_status": _safe_str(ord_data.get("orderStatus"), 32),
                    "is_new_order": _safe_str(ord_data.get("isNewOrder"), 16),
                    "platform_order_status": _safe_str(ord_data.get("platformOrderStatus"), 64),
                    "order_type_descr": _safe_str(ord_data.get("orderType"), 250),
                    "can_send": _safe_str(ord_data.get("canSend"), 16),
                    "is_returned": _safe_str(ord_data.get("isReturned"), 16),
                    "is_refund": _safe_str(ord_data.get("isRefund"), 16),
                    "is_track_online": _safe_str(ord_data.get("isTrackOnline"), 16),
                    "before_status": _safe_str(ord_data.get("beforeStatus"), 16),
                    "is_sync_logistics": _safe_str(ord_data.get("isSyncLogistics"), 16),
                    "is_sync_platform": _safe_str(ord_data.get("isSyncPlatform"), 16),
                    "is_preorder": _safe_str(ord_data.get("is_preorder") if ord_data.get("is_preorder") is not None else ord_data.get("isPreorder"), 16),
                    "cancel_hwc_order": _safe_str(ord_data.get("cancelHwcOrder"), 32),
                    "cancel_logistics_order": _safe_str(ord_data.get("cancelLogisticsOrder"), 32),
                    "is_forecast": _safe_str(ord_data.get("isForecast"), 16),
                    "is_split": _safe_str(ord_data.get("isSplit"), 16),
                    "is_resend": _safe_str(ord_data.get("isResend"), 16),
                    "shipping_warehouse": _safe_str(ord_data.get("shipping_warehouse"), 128),
                    "shipping_warehouse_id": _safe_str(ord_data.get("shipping_warehouse_id"), 64),
                    "my_logistics_name": _safe_str(ord_data.get("myLogisticsName"), 128),
                    "my_logistics_channel_name": _safe_str(ord_data.get("myLogisticsChannelName"), 128),
                    "track_number": _safe_str(ord_data.get("trackNumber"), 128),
                    "track_number2": _safe_str(ord_data.get("trackNumber2"), 128),
                    "country_code": _safe_str(ord_data.get("countryCode"), 32),
                    "country_name_cn": _safe_str(ord_data.get("countryNameCN"), 64),
                    "country_name_en": _safe_str(ord_data.get("countryNameEN"), 64),
                    "buyer_user_id": _safe_str(ord_data.get("buyerUserId"), 128),
                    "buyer_name": ord_data.get("buyerName"),
                    "buyer_message": ord_data.get("buyerMessage"),
                    "seller_message": ord_data.get("sellerMessage"),
                    "remark": ord_data.get("remark"),
                    "currency_id": _safe_str(ord_data.get("currencyId"), 32),
                    "currency_rate": _safe_str(ord_data.get("currencyRate"), 32),
                    "order_fee": _safe_str(ord_data.get("orderFee"), 32),
                    "item_total": _safe_str(ord_data.get("itemTotal"), 32),
                    "shipping_fee": _safe_str(ord_data.get("shippingFee"), 32),
                    "order_cost": _safe_str(ord_data.get("orderCost"), 32),
                    "item_total_origin": _safe_str(ord_data.get("itemTotalOrigin"), 32),
                    "total_item_count": total_items_count,
                    "total_quantity": total_qty,
                    "create_date": _parse_dt(ord_data.get("createDate")),
                    "paid_time": _parse_dt(ord_data.get("paidTime")),
                    "express_time": _parse_dt(ord_data.get("expressTime")),
                    "close_date": _parse_dt(ord_data.get("closeDate")),
                    "update_time": _parse_dt(ord_data.get("updateTime")),
                    "raw_data": raw_json_str,
                    "sync_time": now
                }
                order_rows.append(order_row)

                if isinstance(items_data, list):
                    for it in items_data:
                        try:
                            it_raw = json.dumps(it, ensure_ascii=False)
                        except Exception:
                            it_raw = str(it)

                        # 明细项 raw_data 超长容错
                        if it_raw and len(it_raw.encode("utf-8", errors="ignore")) > 60000:
                            it_raw = None

                        item_row = {
                            "platform_order_id": plat_order_id[:128],
                            "erp_order_id": _safe_str(ord_data.get("erpOrderId"), 64),
                            "erp_order_item_id": _safe_str(it.get("erpOrderItemId"), 64),
                            "order_item_id": _safe_str(it.get("orderItemId"), 64),
                            "stock_sku": _safe_str(it.get("stockSku"), 64),
                            "platform_sku": _safe_str(it.get("platformSku"), 128),
                            "storage_sku": _safe_str(it.get("storageSku"), 128),
                            "title": _safe_str(it.get("title"), 255),
                            "origin_title": _safe_str(it.get("originTitle"), 500),
                            "item_id": _safe_str(it.get("itemId"), 128),
                            "picture_url": _safe_str(it.get("pictureUrl") or it.get("originalPictureUrl"), 500),
                            "stock_warehouse_id": _safe_str(it.get("stockWarehouseId"), 64),
                            "stock_warehouse_name": _safe_str(it.get("stockWarehouseName"), 128),
                            "stock_grid": _safe_str(it.get("stockGrid"), 64),
                            "stock_status": _safe_str(it.get("stockStatus"), 32),
                            "quantity": int(it.get("quantity") or 0),
                            "platform_quantity": int(it.get("platformQuantity") or 0),
                            "sell_price": _safe_str(it.get("sellPrice"), 32),
                            "sell_price_origin": _safe_str(it.get("sellPriceOrigin"), 32),
                            "cost_price": _safe_str(it.get("costPrice"), 32),
                            "unit_weight": _safe_str(it.get("unitWeight"), 32),
                            "is_gift": _safe_str(it.get("isGift"), 32),
                            "is_combo": _safe_str(it.get("isCombo"), 32),
                            "status": _safe_str(it.get("status"), 32),
                            "raw_data": it_raw,
                            "sync_time": now
                        }
                        item_rows.append(item_row)

            if not order_rows:
                continue

            # 主表行去重（按 platform_order_id），并强制按 platform_order_id 升序排列，统一加锁顺序避免交叉死锁
            unique_order_map = {}
            for row in order_rows:
                unique_order_map[row["platform_order_id"]] = row
            order_rows = sorted(unique_order_map.values(), key=lambda x: str(x["platform_order_id"]))

            # 明细外键列表排重并升序排序
            plat_order_ids = sorted(list(set(plat_order_ids)))

            # 明细按 platform_order_id 升序排序
            item_rows.sort(key=lambda x: (str(x.get("platform_order_id") or ""), str(x.get("erp_order_item_id") or x.get("order_item_id") or x.get("stock_sku") or "")))

            max_retries = 3
            chunk_success = False
            for attempt in range(max_retries):
                try:
                    # 1. 批量插入/更新当前 chunk 主表 (ON DUPLICATE KEY UPDATE)
                    insert_stmt = insert(MabangOrder).values(order_rows)
                    on_dup_stmt = insert_stmt.on_duplicate_key_update(
                        erp_order_id=insert_stmt.inserted.erp_order_id,
                        sales_record_number=insert_stmt.inserted.sales_record_number,
                        shop_name=insert_stmt.inserted.shop_name,
                        order_status=insert_stmt.inserted.order_status,
                        is_new_order=insert_stmt.inserted.is_new_order,
                        platform_order_status=insert_stmt.inserted.platform_order_status,
                        order_type_descr=insert_stmt.inserted.order_type_descr,
                        can_send=insert_stmt.inserted.can_send,
                        is_returned=insert_stmt.inserted.is_returned,
                        is_refund=insert_stmt.inserted.is_refund,
                        is_track_online=insert_stmt.inserted.is_track_online,
                        before_status=insert_stmt.inserted.before_status,
                        is_sync_logistics=insert_stmt.inserted.is_sync_logistics,
                        is_sync_platform=insert_stmt.inserted.is_sync_platform,
                        is_preorder=insert_stmt.inserted.is_preorder,
                        cancel_hwc_order=insert_stmt.inserted.cancel_hwc_order,
                        cancel_logistics_order=insert_stmt.inserted.cancel_logistics_order,
                        is_forecast=insert_stmt.inserted.is_forecast,
                        is_split=insert_stmt.inserted.is_split,
                        is_resend=insert_stmt.inserted.is_resend,
                        shipping_warehouse=insert_stmt.inserted.shipping_warehouse,
                        shipping_warehouse_id=insert_stmt.inserted.shipping_warehouse_id,
                        my_logistics_name=insert_stmt.inserted.my_logistics_name,
                        my_logistics_channel_name=insert_stmt.inserted.my_logistics_channel_name,
                        track_number=insert_stmt.inserted.track_number,
                        track_number2=insert_stmt.inserted.track_number2,
                        buyer_name=insert_stmt.inserted.buyer_name,
                        buyer_message=insert_stmt.inserted.buyer_message,
                        seller_message=insert_stmt.inserted.seller_message,
                        remark=insert_stmt.inserted.remark,
                        order_fee=insert_stmt.inserted.order_fee,
                        item_total=insert_stmt.inserted.item_total,
                        shipping_fee=insert_stmt.inserted.shipping_fee,
                        order_cost=insert_stmt.inserted.order_cost,
                        total_item_count=insert_stmt.inserted.total_item_count,
                        total_quantity=insert_stmt.inserted.total_quantity,
                        paid_time=insert_stmt.inserted.paid_time,
                        express_time=insert_stmt.inserted.express_time,
                        close_date=insert_stmt.inserted.close_date,
                        update_time=insert_stmt.inserted.update_time,
                        raw_data=insert_stmt.inserted.raw_data,
                        sync_time=now
                    )
                    try:
                        self.db.execute(on_dup_stmt)
                    except Exception as ex:
                        if "raw_data" in str(ex).lower() and ("too long" in str(ex).lower() or "1406" in str(ex)):
                            logger.warning(f"[MabangOrders] 检测到 raw_data 报文超长异常，正在仅跳过超长订单的 raw_data 存储后重试...")
                            for row in order_rows:
                                if row.get("raw_data") and len(str(row["raw_data"]).encode("utf-8", errors="ignore")) > 30000:
                                    row["raw_data"] = None
                            insert_stmt = insert(MabangOrder).values(order_rows)
                            on_dup_stmt = insert_stmt.on_duplicate_key_update(
                                erp_order_id=insert_stmt.inserted.erp_order_id,
                                sales_record_number=insert_stmt.inserted.sales_record_number,
                                shop_name=insert_stmt.inserted.shop_name,
                                order_status=insert_stmt.inserted.order_status,
                                is_new_order=insert_stmt.inserted.is_new_order,
                                platform_order_status=insert_stmt.inserted.platform_order_status,
                                order_type_descr=insert_stmt.inserted.order_type_descr,
                                can_send=insert_stmt.inserted.can_send,
                                is_returned=insert_stmt.inserted.is_returned,
                                is_refund=insert_stmt.inserted.is_refund,
                                is_track_online=insert_stmt.inserted.is_track_online,
                                before_status=insert_stmt.inserted.before_status,
                                is_sync_logistics=insert_stmt.inserted.is_sync_logistics,
                                is_sync_platform=insert_stmt.inserted.is_sync_platform,
                                is_preorder=insert_stmt.inserted.is_preorder,
                                cancel_hwc_order=insert_stmt.inserted.cancel_hwc_order,
                                cancel_logistics_order=insert_stmt.inserted.cancel_logistics_order,
                                is_forecast=insert_stmt.inserted.is_forecast,
                                is_split=insert_stmt.inserted.is_split,
                                is_resend=insert_stmt.inserted.is_resend,
                                shipping_warehouse=insert_stmt.inserted.shipping_warehouse,
                                shipping_warehouse_id=insert_stmt.inserted.shipping_warehouse_id,
                                my_logistics_name=insert_stmt.inserted.my_logistics_name,
                                my_logistics_channel_name=insert_stmt.inserted.my_logistics_channel_name,
                                track_number=insert_stmt.inserted.track_number,
                                track_number2=insert_stmt.inserted.track_number2,
                                buyer_name=insert_stmt.inserted.buyer_name,
                                buyer_message=insert_stmt.inserted.buyer_message,
                                seller_message=insert_stmt.inserted.seller_message,
                                remark=insert_stmt.inserted.remark,
                                order_fee=insert_stmt.inserted.order_fee,
                                item_total=insert_stmt.inserted.item_total,
                                shipping_fee=insert_stmt.inserted.shipping_fee,
                                order_cost=insert_stmt.inserted.order_cost,
                                total_item_count=insert_stmt.inserted.total_item_count,
                                total_quantity=insert_stmt.inserted.total_quantity,
                                paid_time=insert_stmt.inserted.paid_time,
                                express_time=insert_stmt.inserted.express_time,
                                close_date=insert_stmt.inserted.close_date,
                                update_time=insert_stmt.inserted.update_time,
                                raw_data=insert_stmt.inserted.raw_data,
                                sync_time=now
                            )
                            self.db.execute(on_dup_stmt)
                        else:
                            raise ex

                    # 2. 精准删除旧明细后批量写入新明细 (先走覆盖索引查出主键ID按聚簇主键精准删除，彻底杜绝二级索引范围 DELETE 引发的 Gap Lock 间隙锁争用)
                    if plat_order_ids:
                        existing_item_ids = [
                            row[0] for row in self.db.query(MabangOrderItem.id).filter(
                                MabangOrderItem.platform_order_id.in_(plat_order_ids)
                            ).all()
                        ]
                        if existing_item_ids:
                            existing_item_ids.sort()
                            # 按聚簇索引主键分批安全删除，每次至多 500 个 ID
                            for i_sub in range(0, len(existing_item_ids), 500):
                                sub_ids = existing_item_ids[i_sub:i_sub + 500]
                                self.db.query(MabangOrderItem).filter(MabangOrderItem.id.in_(sub_ids)).delete(synchronize_session=False)

                    if item_rows:
                        try:
                            self.db.bulk_insert_mappings(MabangOrderItem, item_rows)
                        except Exception as ex:
                            if "raw_data" in str(ex).lower() and ("too long" in str(ex).lower() or "1406" in str(ex)):
                                logger.warning(f"[MabangOrders] 检测到明细 raw_data 报文超长异常，正在仅跳过超长明细的 raw_data 存储后重试...")
                                for it_r in item_rows:
                                    if it_r.get("raw_data") and len(str(it_r["raw_data"]).encode("utf-8", errors="ignore")) > 30000:
                                        it_r["raw_data"] = None
                                self.db.bulk_insert_mappings(MabangOrderItem, item_rows)
                            else:
                                raise ex

                    self.db.commit()
                    total_orders_saved += len(order_rows)
                    total_items_saved += len(item_rows)
                    chunk_success = True
                    break

                except Exception as e:
                    self.db.rollback()
                    err_str = str(e)
                    is_deadlock = "1213" in err_str or "deadlock" in err_str.lower()
                    is_lock_timeout = "1205" in err_str or "lock wait timeout" in err_str.lower()
                    if (is_deadlock or is_lock_timeout) and attempt < max_retries - 1:
                        sleep_time = 0.2 * (attempt + 1) + random.uniform(0.05, 0.2)
                        logger.warning(f"[MabangOrders] 分批写入小切片({len(order_rows)}单)捕获到并发锁争用 (尝试 {attempt + 1}/{max_retries}, 错误={'1213死锁' if is_deadlock else '1205等待超时'})，将在 {sleep_time:.2f}s 后自动重试...")
                        time.sleep(sleep_time)
                        continue
                    elif attempt >= max_retries - 1:
                        logger.warning(f"[MabangOrders] 分批小事务写入 3 次仍遇锁争用，自动降级为单笔逐单落库保护策略 (共 {len(chunk_raw)} 单)...")
                        for single_ord in chunk_raw:
                            try:
                                ok, i_cnt = self.save_single_mabang_order(single_ord)
                                if not ok:
                                    raise RuntimeError("单笔订单未完整保存")
                                total_orders_saved += 1
                                total_items_saved += i_cnt
                            except Exception:
                                self.db.rollback()
                                logger.exception("[MabangOrders] 逐单降级保存失败，停止当前窗口，保留水位线")
                                raise
                        chunk_success = True
                        break
                    else:
                        logger.error(f"[MabangOrders] 批次写入发生不可恢复异常: {e}")
                        raise e

        return total_orders_saved, total_items_saved

    def save_single_mabang_order(self, ord_data: Dict[str, Any]) -> Tuple[bool, int]:
        """
        幂等保存单条马帮销售订单头信息及商品明细
        头表主键: platform_order_id
        明细表外键: platform_order_id
        """
        from models.entities import MabangOrder, MabangOrderItem
        from sqlalchemy.dialects.mysql import insert

        plat_order_id = str(ord_data.get("platformOrderId") or "").strip()
        if not plat_order_id:
            return False, 0

        now = datetime.now()
        raw_json_str = json.dumps(ord_data, ensure_ascii=False)
        # 单据 raw_data 超长容错保护：超过 60,000 字节则跳过该订单的 raw_data 存储，整单其余字段正常落库
        if raw_json_str and len(raw_json_str.encode("utf-8", errors="ignore")) > 60000:
            raw_json_str = None

        def _parse_dt(dt_val):
            if not dt_val or str(dt_val).strip() in ("", "None", "null", "0000-00-00 00:00:00"):
                return None
            s = str(dt_val).strip()
            for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
                try:
                    return datetime.strptime(s, fmt)
                except ValueError:
                    pass
            return None

        # 统计明细数量
        items_data = ord_data.get("orderItem") or []
        if isinstance(items_data, dict):
            items_data = [items_data]
        total_items_count = len(items_data) if isinstance(items_data, list) else 0
        total_qty = 0
        if isinstance(items_data, list):
            for it in items_data:
                try:
                    total_qty += int(it.get("quantity") or 0)
                except Exception:
                    pass

        # 插入或更新头表
        insert_stmt = insert(MabangOrder).values(
            platform_order_id=plat_order_id,
            erp_order_id=str(ord_data.get("erpOrderId") or "") or None,
            sales_record_number=str(ord_data.get("salesRecordNumber") or "") or None,
            platform_id=ord_data.get("platformId"),
            platform_code=str(ord_data.get("platformCode") or "") if ord_data.get("platformCode") is not None else None,
            shop_id=str(ord_data.get("shopId") or "") if ord_data.get("shopId") is not None else None,
            shop_name=ord_data.get("shopName"),
            order_status=str(ord_data.get("orderStatus") or "") if ord_data.get("orderStatus") is not None else None,
            is_new_order=str(ord_data.get("isNewOrder") or "") if ord_data.get("isNewOrder") is not None else None,
            platform_order_status=ord_data.get("platformOrderStatus"),
            order_type_descr=str(ord_data.get("orderType") or "")[:250] if ord_data.get("orderType") else None,
            can_send=str(ord_data.get("canSend") or "") if ord_data.get("canSend") is not None else None,
            is_returned=str(ord_data.get("isReturned") or "") if ord_data.get("isReturned") is not None else None,
            is_refund=str(ord_data.get("isRefund") or "") if ord_data.get("isRefund") is not None else None,
            is_track_online=str(ord_data.get("isTrackOnline") or "") if ord_data.get("isTrackOnline") is not None else None,
            before_status=str(ord_data.get("beforeStatus") or "") if ord_data.get("beforeStatus") is not None else None,
            is_sync_logistics=str(ord_data.get("isSyncLogistics") or "") if ord_data.get("isSyncLogistics") is not None else None,
            is_sync_platform=str(ord_data.get("isSyncPlatform") or "") if ord_data.get("isSyncPlatform") is not None else None,
            is_preorder=str(ord_data.get("is_preorder") or ord_data.get("isPreorder") or "") if (ord_data.get("is_preorder") is not None or ord_data.get("isPreorder") is not None) else None,
            cancel_hwc_order=str(ord_data.get("cancelHwcOrder") or "") if ord_data.get("cancelHwcOrder") else None,
            cancel_logistics_order=str(ord_data.get("cancelLogisticsOrder") or "") if ord_data.get("cancelLogisticsOrder") else None,
            is_forecast=str(ord_data.get("isForecast") or "") if ord_data.get("isForecast") is not None else None,
            is_split=str(ord_data.get("isSplit") or "") if ord_data.get("isSplit") is not None else None,
            is_resend=str(ord_data.get("isResend") or "") if ord_data.get("isResend") is not None else None,
            shipping_warehouse=ord_data.get("shipping_warehouse"),
            shipping_warehouse_id=str(ord_data.get("shipping_warehouse_id") or "") if ord_data.get("shipping_warehouse_id") else None,
            my_logistics_name=ord_data.get("myLogisticsName"),
            my_logistics_channel_name=ord_data.get("myLogisticsChannelName"),
            track_number=ord_data.get("trackNumber"),
            track_number2=ord_data.get("trackNumber2"),
            country_code=ord_data.get("countryCode"),
            country_name_cn=ord_data.get("countryNameCN"),
            country_name_en=ord_data.get("countryNameEN"),
            buyer_user_id=ord_data.get("buyerUserId"),
            buyer_name=ord_data.get("buyerName"),
            buyer_message=ord_data.get("buyerMessage"),
            seller_message=ord_data.get("sellerMessage"),
            remark=ord_data.get("remark"),
            currency_id=ord_data.get("currencyId"),
            currency_rate=str(ord_data.get("currencyRate") or "") if ord_data.get("currencyRate") is not None else None,
            order_fee=str(ord_data.get("orderFee") or "") if ord_data.get("orderFee") is not None else None,
            item_total=str(ord_data.get("itemTotal") or "") if ord_data.get("itemTotal") is not None else None,
            shipping_fee=str(ord_data.get("shippingFee") or "") if ord_data.get("shippingFee") is not None else None,
            order_cost=str(ord_data.get("orderCost") or "") if ord_data.get("orderCost") is not None else None,
            item_total_origin=str(ord_data.get("itemTotalOrigin") or "") if ord_data.get("itemTotalOrigin") is not None else None,
            total_item_count=total_items_count,
            total_quantity=total_qty,
            create_date=_parse_dt(ord_data.get("createDate")),
            paid_time=_parse_dt(ord_data.get("paidTime")),
            express_time=_parse_dt(ord_data.get("expressTime")),
            close_date=_parse_dt(ord_data.get("closeDate")),
            update_time=_parse_dt(ord_data.get("updateTime")),
            raw_data=raw_json_str,
            sync_time=now
        )
        on_dup_stmt = insert_stmt.on_duplicate_key_update(
            erp_order_id=insert_stmt.inserted.erp_order_id,
            sales_record_number=insert_stmt.inserted.sales_record_number,
            shop_name=insert_stmt.inserted.shop_name,
            order_status=insert_stmt.inserted.order_status,
            is_new_order=insert_stmt.inserted.is_new_order,
            platform_order_status=insert_stmt.inserted.platform_order_status,
            order_type_descr=insert_stmt.inserted.order_type_descr,
            can_send=insert_stmt.inserted.can_send,
            is_returned=insert_stmt.inserted.is_returned,
            is_refund=insert_stmt.inserted.is_refund,
            is_track_online=insert_stmt.inserted.is_track_online,
            before_status=insert_stmt.inserted.before_status,
            is_sync_logistics=insert_stmt.inserted.is_sync_logistics,
            is_sync_platform=insert_stmt.inserted.is_sync_platform,
            is_preorder=insert_stmt.inserted.is_preorder,
            cancel_hwc_order=insert_stmt.inserted.cancel_hwc_order,
            cancel_logistics_order=insert_stmt.inserted.cancel_logistics_order,
            is_forecast=insert_stmt.inserted.is_forecast,
            is_split=insert_stmt.inserted.is_split,
            is_resend=insert_stmt.inserted.is_resend,
            shipping_warehouse=insert_stmt.inserted.shipping_warehouse,
            shipping_warehouse_id=insert_stmt.inserted.shipping_warehouse_id,
            my_logistics_name=insert_stmt.inserted.my_logistics_name,
            my_logistics_channel_name=insert_stmt.inserted.my_logistics_channel_name,
            track_number=insert_stmt.inserted.track_number,
            track_number2=insert_stmt.inserted.track_number2,
            buyer_name=insert_stmt.inserted.buyer_name,
            buyer_message=insert_stmt.inserted.buyer_message,
            seller_message=insert_stmt.inserted.seller_message,
            remark=insert_stmt.inserted.remark,
            order_fee=insert_stmt.inserted.order_fee,
            item_total=insert_stmt.inserted.item_total,
            shipping_fee=insert_stmt.inserted.shipping_fee,
            order_cost=insert_stmt.inserted.order_cost,
            total_item_count=insert_stmt.inserted.total_item_count,
            total_quantity=insert_stmt.inserted.total_quantity,
            paid_time=insert_stmt.inserted.paid_time,
            express_time=insert_stmt.inserted.express_time,
            close_date=insert_stmt.inserted.close_date,
            update_time=insert_stmt.inserted.update_time,
            raw_data=insert_stmt.inserted.raw_data,
            sync_time=now
        )
        self.db.execute(on_dup_stmt)

        # 刷新订单明细：按主键精准删除旧明细(杜绝 Gap Lock)后以 platform_order_id 关联插入新明细
        existing_single_ids = [
            r[0] for r in self.db.query(MabangOrderItem.id).filter(
                MabangOrderItem.platform_order_id == plat_order_id
            ).all()
        ]
        if existing_single_ids:
            self.db.query(MabangOrderItem).filter(MabangOrderItem.id.in_(existing_single_ids)).delete(synchronize_session=False)

        saved_items = 0
        if isinstance(items_data, list):
            for it in items_data:
                sku = it.get("stockSku") or it.get("platformSku")
                try:
                    it_raw = json.dumps(it, ensure_ascii=False)
                except Exception:
                    it_raw = str(it)
                if it_raw and len(it_raw.encode("utf-8", errors="ignore")) > 60000:
                    it_raw = None

                item_obj = MabangOrderItem(
                    platform_order_id=plat_order_id,
                    erp_order_id=str(ord_data.get("erpOrderId") or "") or None,
                    erp_order_item_id=str(it.get("erpOrderItemId") or "") if it.get("erpOrderItemId") is not None else None,
                    order_item_id=str(it.get("orderItemId") or "") if it.get("orderItemId") is not None else None,
                    stock_sku=str(it.get("stockSku") or "").strip() if it.get("stockSku") else None,
                    platform_sku=str(it.get("platformSku") or "").strip() if it.get("platformSku") else None,
                    storage_sku=str(it.get("storageSku") or "").strip() if it.get("storageSku") else None,
                    title=it.get("title"),
                    origin_title=it.get("originTitle"),
                    item_id=str(it.get("itemId") or "") if it.get("itemId") is not None else None,
                    picture_url=it.get("pictureUrl") or it.get("originalPictureUrl"),
                    stock_warehouse_id=str(it.get("stockWarehouseId") or "") if it.get("stockWarehouseId") is not None else None,
                    stock_warehouse_name=it.get("stockWarehouseName"),
                    stock_grid=it.get("stockGrid"),
                    stock_status=str(it.get("stockStatus") or "") if it.get("stockStatus") is not None else None,
                    quantity=int(it.get("quantity") or 0),
                    platform_quantity=int(it.get("platformQuantity") or 0),
                    sell_price=str(it.get("sellPrice") or "") if it.get("sellPrice") is not None else None,
                    sell_price_origin=str(it.get("sellPriceOrigin") or "") if it.get("sellPriceOrigin") is not None else None,
                    cost_price=str(it.get("costPrice") or "") if it.get("costPrice") is not None else None,
                    unit_weight=str(it.get("unitWeight") or "") if it.get("unitWeight") is not None else None,
                    is_gift=str(it.get("isGift") or "") if it.get("isGift") is not None else None,
                    is_combo=str(it.get("isCombo") or "") if it.get("isCombo") is not None else None,
                    status=str(it.get("status") or "") if it.get("status") is not None else None,
                    raw_data=it_raw,
                    sync_time=now
                )
                self.db.add(item_obj)
                saved_items += 1

        self.db.commit()
        return True, saved_items

    def sync_mabang_orders_window(
        self,
        update_time_start: Optional[str] = None,
        update_time_end: Optional[str] = None,
        create_date_start: Optional[str] = None,
        create_date_end: Optional[str] = None,
        paid_time_start: Optional[str] = None,
        paid_time_end: Optional[str] = None,
        express_time_start: Optional[str] = None,
        express_time_end: Optional[str] = None,
        platform_order_id: Optional[str] = None,
        status: Optional[str] = None,
        can_send: Optional[str] = "3",
        max_pages: int = 1000,
        progress=None,
    ) -> Dict[str, Any]:
        """
        在单个时间窗口(<=24小时)内同步马帮销售订单。
        注意：
        1. 当未指定 status 且没有指定单号时，马帮 order-get-order-list-new 默认仅返回待处理/配货中订单。
           因此若未指定 status，系统将自动轮询马帮全部5种核心状态 ['1', '2', '3', '4', '5'] (1待处理 2配货中 3已发货 4已完成 5已作废) 确保订单不遗漏。
        2. 若指定了 platform_order_id，则直接执行单号全状态穿透查询。
        3. can_send 默认为 "3"（全部订单：1正常 + 2异常）。若不传或为 "1"，马帮仅会返回正常单。
        """
        def _fmt_dt(val: Any) -> Optional[str]:
            if val is None:
                return None
            if isinstance(val, (datetime, time.struct_time)):
                if isinstance(val, datetime):
                    return val.strftime("%Y-%m-%d %H:%M:%S")
            return str(val).strip() if str(val).strip() else None

        update_time_start = _fmt_dt(update_time_start)
        update_time_end = _fmt_dt(update_time_end)
        create_date_start = _fmt_dt(create_date_start)
        create_date_end = _fmt_dt(create_date_end)
        paid_time_start = _fmt_dt(paid_time_start)
        paid_time_end = _fmt_dt(paid_time_end)
        express_time_start = _fmt_dt(express_time_start)
        express_time_end = _fmt_dt(express_time_end)

        adapter = AdapterFactory.get_adapter("MABANG")
        if not hasattr(adapter, "query_order_list_new"):
            return {"success": False, "message": "马帮适配器未实现 query_order_list_new 方法"}

        # 如果指定了具体订单号，或者调用方明确指定了单一 status，则只跑该 status
        statuses_to_query: List[Optional[str]] = []
        if platform_order_id:
            statuses_to_query = [status]
        elif status and str(status).strip():
            statuses_to_query = [str(status).strip()]
        else:
            # 未指定 status 时，遍历所有 5 种状态
            statuses_to_query = ["1", "2", "3", "4", "5"]

        grand_fetched = 0
        grand_saved = 0
        grand_items_saved = 0
        api_seconds = 0.0
        save_seconds = 0.0

        def outcome(success, message=""):
            return {"success": success, "message": message,
                "total_orders_fetched": grand_fetched, "total_orders_saved": grand_saved,
                "total_items_saved": grand_items_saved, "api_seconds": round(api_seconds, 3),
                "save_seconds": round(save_seconds, 3)}

        for cur_status in statuses_to_query:
            page = 1
            page_size = 100
            cursor = None
            seen_cursors = set()

            while page <= max_pages:
                if progress:
                    progress(phase="FETCHING", order_status=cur_status, page=page,
                        orders_fetched=grand_fetched, orders_saved=grand_saved,
                        api_seconds=round(api_seconds, 3), save_seconds=round(save_seconds, 3))
                started = time.perf_counter()
                res = adapter.query_order_list_new(
                    update_time_start=update_time_start,
                    update_time_end=update_time_end,
                    paid_time_start=paid_time_start,
                    paid_time_end=paid_time_end,
                    create_date_start=create_date_start,
                    create_date_end=create_date_end,
                    express_time_start=express_time_start,
                    express_time_end=express_time_end,
                    platform_order_id=platform_order_id,
                    status=cur_status,
                    can_send=can_send,
                    cursor=cursor,
                    page=page,
                    page_size=page_size
                )
                api_seconds += time.perf_counter() - started
                if not isinstance(res, dict) or res.get("code") != 200:
                    code = res.get("code") if isinstance(res, dict) else "无响应"
                    return outcome(False, f"拉取状态 {cur_status} 第 {page} 页失败（code={code}），未推进水位线")

                data_obj = res.get("data")
                if not isinstance(data_obj, (dict, list)):
                    return outcome(False, f"状态 {cur_status} 第 {page} 页响应格式异常")
                raw_orders = []
                if isinstance(data_obj, dict):
                    collection_key = next((key for key in ("data", "orderList", "list") if key in data_obj), None)
                    if collection_key is None:
                        return outcome(False, f"状态 {cur_status} 第 {page} 页缺少订单列表")
                    raw_orders = data_obj[collection_key]
                elif isinstance(data_obj, list):
                    raw_orders = data_obj

                if not isinstance(raw_orders, list) or any(not isinstance(row, dict) for row in raw_orders):
                    return outcome(False, f"状态 {cur_status} 第 {page} 页订单格式异常")

                has_next = False
                next_cursor = None
                if isinstance(data_obj, dict):
                    has_next = data_obj.get("hasNext") in (True, 1, "1", "true", "True")
                    next_cursor = data_obj.get("nextCursor")
                if not raw_orders:
                    if has_next:
                        return outcome(False, f"状态 {cur_status} 第 {page} 页为空但仍有后续分页")
                    break

                unique_ids = {str(row.get("platformOrderId") or row.get("platform_order_id") or "").strip() for row in raw_orders}
                if "" in unique_ids:
                    return outcome(False, f"状态 {cur_status} 第 {page} 页存在缺失订单号")

                grand_fetched += len(raw_orders)
                if progress:
                    progress(phase="SAVING", order_status=cur_status, page=page, orders_fetched=grand_fetched)
                started = time.perf_counter()
                saved_o, saved_i = self.save_mabang_orders_batch(raw_orders)
                save_seconds += time.perf_counter() - started
                grand_saved += saved_o
                grand_items_saved += saved_i
                if saved_o != len(unique_ids):
                    return outcome(False, f"状态 {cur_status} 第 {page} 页入库不完整，未推进水位线")
                if progress:
                    progress(phase="SAVED", orders_saved=grand_saved,
                        api_seconds=round(api_seconds, 3), save_seconds=round(save_seconds, 3))

                # 游标推进与终止判断
                if not has_next:
                    break
                if not next_cursor or str(next_cursor) in seen_cursors:
                    return outcome(False, f"状态 {cur_status} 第 {page} 页游标缺失或重复，未推进水位线")
                if page >= max_pages:
                    return outcome(False, f"状态 {cur_status} 达到分页上限 {max_pages}，仍有未同步数据")
                seen_cursors.add(str(next_cursor))

                cursor = next_cursor
                page += 1
                time.sleep(0.05)

        if max_pages < 1:
            return outcome(False, "分页上限必须大于零")
        return outcome(True)

    def sync_mabang_orders_historical_sliced(
        self,
        start_date: str,
        end_date: str,
        time_field: str = "createDate",
        status: Optional[str] = None,
        can_send: Optional[str] = "3"
    ) -> Dict[str, Any]:
        """
        针对历史订单的全量按天(24小时)切片循环初始化同步
        :param start_date: 开始日期 YYYY-MM-DD
        :param end_date: 结束日期 YYYY-MM-DD
        :param time_field: 时间字段类型 (createDate / updateTime / paidTime / expressTime)
        :param status: 可选指定订单状态 (1待处理 2配货中 3已发货 4已完成 5已作废)；如为空则自动同步全部5种状态
        :param can_send: 1正常订单 2异常订单 3全部订单，默认 3
        """
        start_dt = datetime.strptime(start_date.strip()[:10], "%Y-%m-%d")
        end_dt = datetime.strptime(end_date.strip()[:10], "%Y-%m-%d")
        if start_dt > end_dt:
            return {"success": False, "message": "开始日期不能晚于结束日期"}

        grand_fetched = 0
        grand_saved = 0
        grand_items = 0
        slice_logs = []

        curr_dt = start_dt
        while curr_dt <= end_dt:
            t_start = curr_dt.strftime("%Y-%m-%d 00:00:00")
            t_end = curr_dt.strftime("%Y-%m-%d 23:59:59")

            kwargs = {}
            if time_field == "updateTime":
                kwargs["update_time_start"] = t_start
                kwargs["update_time_end"] = t_end
            elif time_field == "paidTime" or time_field == "paidtime":
                kwargs["paid_time_start"] = t_start
                kwargs["paid_time_end"] = t_end
            elif time_field == "expressTime":
                kwargs["express_time_start"] = t_start
                kwargs["express_time_end"] = t_end
            else:
                kwargs["create_date_start"] = t_start
                kwargs["create_date_end"] = t_end

            if status and str(status).strip():
                kwargs["status"] = str(status).strip()

            kwargs["can_send"] = can_send if can_send else "3"

            res = self.sync_mabang_orders_window(**kwargs, max_pages=1000)
            if not res.get("success"):
                return {
                    "success": False,
                    "message": f"在日期 {curr_dt.strftime('%Y-%m-%d')} 初始化失败: {res.get('message')}",
                    "total_orders_saved": grand_saved,
                    "slice_logs": slice_logs
                }

            f_cnt = res.get("total_orders_fetched", 0)
            s_cnt = res.get("total_orders_saved", 0)
            i_cnt = res.get("total_items_saved", 0)
            grand_fetched += f_cnt
            grand_saved += s_cnt
            grand_items += i_cnt
            slice_logs.append(f"{curr_dt.strftime('%Y-%m-%d')}: 拉取{f_cnt}单/入库{s_cnt}单/明细{i_cnt}件")

            curr_dt += timedelta(days=1)
            time.sleep(0.1)

        return {
            "success": True,
            "total_orders_fetched": grand_fetched,
            "total_orders_saved": grand_saved,
            "total_items_saved": grand_items,
            "slice_logs": slice_logs
        }

    def get_system_config_value(self, key: str, default: Optional[str] = None) -> Optional[str]:
        """获取系统动态配置值"""
        row = self.db.query(SystemConfig).filter(SystemConfig.config_key == key).first()
        if row and row.config_value is not None:
            return row.config_value
        return default

    def set_system_config_value(self, key: str, value: str, description: Optional[str] = None):
        """设置/更新系统动态配置值"""
        row = self.db.query(SystemConfig).filter(SystemConfig.config_key == key).first()
        if row:
            row.config_value = value
            if description:
                row.description = description
            row.updated_at = datetime.now()
        else:
            row = SystemConfig(
                config_key=key,
                config_value=value,
                description=description or "",
                updated_at=datetime.now()
            )
            self.db.add(row)
        self.db.commit()

    def sync_mabang_orders_incremental_watermark(
        self,
        safety_buffer_seconds: Optional[int] = None,
        max_chunk_hours: Optional[float] = None,
        force_start_time: Optional[str] = None,
        max_slices: Optional[int] = None
    ) -> Dict[str, Any]:
        try:
            with sales_order_sync_lock(self.db) as verify_lock:
                progress = OrderSyncProgress(self.db, verify_lock)
                progress()
                try:
                    result = self._sync_mabang_orders_incremental_watermark(
                        safety_buffer_seconds, max_chunk_hours, force_start_time, max_slices, progress)
                except Exception as exc:
                    self.db.rollback()
                    progress.verify_lock = None
                    progress(status="FAILED", phase="FAILED", error=f"同步异常 ({type(exc).__name__})，请检查接口或数据库日志")
                    raise
                progress(status=("PARTIAL" if result.get("has_more") else "SUCCESS") if result.get("success") else "FAILED",
                    phase="FINISHED", error=result.get("message", ""),
                    current_watermark=result.get("watermark_end") or result.get("last_successful_watermark"),
                    total_orders_saved=result.get("total_orders_saved", 0))
                return result
        except MabangOrderSyncBusy as exc:
            return {"success": False, "skipped": True, "message": str(exc)}

    def _sync_mabang_orders_incremental_watermark(
        self, safety_buffer_seconds=None, max_chunk_hours=None, force_start_time=None,
        max_slices=None, progress=None,
    ):
        """
        基于高水位线（Watermark）推进与防漏单安全缓冲机制的马帮销售订单增量同步：
        1. 动态切片与安全缓冲配置优先级：
           - max_chunk_hours: 显式入参 > 数据库 system_configs(mabang_orders_sync_chunk_hours) > config.yaml > 默认 1.0 小时
           - safety_buffer_seconds: 显式入参 > 数据库 system_configs(mabang_orders_sync_safety_buffer_seconds) > config.yaml > 默认 600 秒
        2. 寻找同步起始点：优先使用 force_start_time，否则读取数据库配置 'mabang_orders_sync_watermark'，
           若未设定则读取起始基准时间 'mabang_orders_initial_base_time'，若均未设定则默认回退到当前时刻前 max_chunk_hours 小时。
        3. 防漏单安全重叠缓冲 (Safety Overlap Window)：
           查询起点 = 水位线时间 - safety_buffer_seconds (默认回退 10 分钟 / 600 秒)，
           防止马帮服务器在订单更新与事务提交时的微小延迟导致临界漏单（单据入库采用 ON DUPLICATE KEY UPDATE 幂等保存，重叠拉取安全）。
        4. 突破马帮 API 单次 <= 24 小时限制与平滑切片：
           若起始点距离当前时间跨度 > max_chunk_hours (推荐 1.0 小时平滑切片)，系统自动分段连续切片滚动拉取并推进水位线，直到追齐最新时间。
        5. 持久化水位线：
           每个切片窗口同步成功后，实时将该切片对应的结束时间推进持久化至数据库 system_configs。
        """
        resolved_safety_buffer, resolved_chunk_hours = order_sync_options(
            self.get_system_config_value, safety_buffer_seconds, max_chunk_hours)

        now = now_local()

        # 1. 确定起始时间点
        watermark_val = None
        if force_start_time and force_start_time.strip():
            watermark_val = force_start_time.strip()
        else:
            watermark_val = self.get_system_config_value("mabang_orders_sync_watermark")
            if not watermark_val or not watermark_val.strip():
                # 读取初始基准时间
                watermark_val = self.get_system_config_value("mabang_orders_initial_base_time")

        # 如果仍为空，回退到当前时间前 resolved_chunk_hours 小时
        if not watermark_val or not watermark_val.strip():
            default_start = now - timedelta(hours=resolved_chunk_hours)
            watermark_val = default_start.strftime("%Y-%m-%d %H:%M:%S")
            logger.info(f"未找到马帮销售订单历史水位线与基准时间，采用默认起始点: {watermark_val}")

        try:
            cur_start_dt = datetime.strptime(watermark_val[:19], "%Y-%m-%d %H:%M:%S")
        except Exception:
            try:
                cur_start_dt = datetime.strptime(watermark_val[:10], "%Y-%m-%d")
            except Exception:
                cur_start_dt = now - timedelta(hours=resolved_chunk_hours)

        # 2. 如果水位线早于当前时间，按 resolved_chunk_hours 切片向当前时间滚动推进
        target_end_dt = now
        if cur_start_dt >= target_end_dt:
            logger.info(f"当前水位线 {cur_start_dt} 已处于最新时刻，无需推进")
            return {
                "success": True,
                "message": "当前水位线已为最新，无需同步",
                "watermark_start": watermark_val,
                "watermark_end": watermark_val,
                "chunk_hours": resolved_chunk_hours,
                "safety_buffer_seconds": resolved_safety_buffer,
                "total_orders_fetched": 0,
                "total_orders_saved": 0,
                "total_items_saved": 0,
                "slices_executed": 0
            }

        total_fetched = 0
        total_saved = 0
        total_items = 0
        slice_logs = []
        slices_cnt = 0

        chunk_start_dt = cur_start_dt
        while chunk_start_dt < target_end_dt:
            if max_slices and slices_cnt >= max_slices:
                logger.info(f"增量同步已达到单次最大切片数限制({max_slices})，暂停本次调度推进")
                break

            slices_cnt += 1
            chunk_end_dt = chunk_start_dt + timedelta(hours=resolved_chunk_hours)
            if chunk_end_dt > target_end_dt:
                chunk_end_dt = target_end_dt

            # 应用防漏单安全重叠缓冲：起始查询时间往前推 resolved_safety_buffer
            actual_query_start_dt = chunk_start_dt - timedelta(seconds=resolved_safety_buffer)
            actual_start_str = actual_query_start_dt.strftime("%Y-%m-%d %H:%M:%S")
            actual_end_str = chunk_end_dt.strftime("%Y-%m-%d %H:%M:%S")
            if progress:
                progress(phase="PREPARING", slice=slices_cnt, window_start=actual_start_str,
                    window_end=actual_end_str, target_end=str(target_end_dt),
                    current_watermark=str(chunk_start_dt), chunk_hours=resolved_chunk_hours,
                    safety_buffer_seconds=resolved_safety_buffer)

            logger.info(f"执行马帮销售订单增量切片 #{slices_cnt}: [Watermark {chunk_start_dt.strftime('%Y-%m-%d %H:%M:%S')} -> {chunk_end_dt.strftime('%Y-%m-%d %H:%M:%S')}] (实际带缓冲查询参数: updateTimeStart={actual_start_str}, updateTimeEnd={actual_end_str}, chunk_hours={resolved_chunk_hours}, safety_buffer={resolved_safety_buffer}s)")

            res = self.sync_mabang_orders_window(
                update_time_start=actual_start_str,
                update_time_end=actual_end_str,
                can_send="3",
                max_pages=1000,
                progress=progress,
            )

            if not res.get("success"):
                err_msg = res.get("message", "同步窗口失败")
                logger.error(f"切片 #{slices_cnt} 同步失败: {err_msg}")
                return {
                    "success": False,
                    "message": f"在切片 {actual_start_str} ~ {actual_end_str} 增量拉取失败: {err_msg}",
                    "last_successful_watermark": chunk_start_dt.strftime("%Y-%m-%d %H:%M:%S"),
                    "total_orders_fetched": total_fetched,
                    "total_orders_saved": total_saved,
                    "total_items_saved": total_items,
                    "slice_logs": slice_logs
                }

            f_cnt = res.get("total_orders_fetched", 0)
            s_cnt = res.get("total_orders_saved", 0)
            i_cnt = res.get("total_items_saved", 0)
            total_fetched += f_cnt
            total_saved += s_cnt
            total_items += i_cnt
            slice_logs.append(f"{actual_start_str}~{actual_end_str}: 拉取{f_cnt}单/入库{s_cnt}单/明细{i_cnt}件")

            # 切片成功，推进并持久化高水位线到 chunk_end_dt
            new_watermark_str = chunk_end_dt.strftime("%Y-%m-%d %H:%M:%S")
            if progress:
                progress(phase="CHECKPOINT", current_watermark=str(chunk_start_dt))
            advance_watermark(self.db, new_watermark_str)

            # 推进到下一分段
            chunk_start_dt = chunk_end_dt
            if chunk_start_dt < target_end_dt:
                time.sleep(0.3)

        return {
            "success": True,
            "watermark_start": watermark_val,
            "watermark_end": chunk_start_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "target_end": target_end_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "has_more": chunk_start_dt < target_end_dt,
            "chunk_hours": resolved_chunk_hours,
            "safety_buffer_seconds": resolved_safety_buffer,
            "total_orders_fetched": total_fetched,
            "total_orders_saved": total_saved,
            "total_items_saved": total_items,
            "slices_executed": slices_cnt,
            "slice_logs": slice_logs
        }



    def sync_mabang_warehouses(self) -> Dict[str, Any]:
        """
        全量同步马帮ERP仓库主档列表到 mabang_warehouse_master
        """
        adapter = AdapterFactory.get_adapter("MABANG")
        if not hasattr(adapter, "fetch_warehouses"):
            raise NotImplementedError("Mabang adapter does not implement fetch_warehouses")

        items: List[StandardWarehouseItem] = adapter.fetch_warehouses()
        if not items:
            return {"status": "success", "total_fetched": 0, "total_saved": 0}

        saved_count = self.save_mabang_warehouses(items)
        return {
            "status": "success",
            "total_fetched": len(items),
            "total_saved": saved_count
        }

    def save_mabang_warehouses(self, items: List[StandardWarehouseItem]) -> int:
        """
        使用 MySQL ON DUPLICATE KEY UPDATE 批量幂等保存马帮仓库主档
        """
        if not items:
            return 0

        now = datetime.now()
        count = 0

        for item in items:
            raw_str = json.dumps(item.raw_data, ensure_ascii=False) if item.raw_data else None
            
            c_time = None
            if item.time_created:
                try:
                    c_time = datetime.strptime(str(item.time_created)[:19], "%Y-%m-%d %H:%M:%S")
                except Exception:
                    c_time = None

            u_time = None
            if item.time_last_modified:
                try:
                    u_time = datetime.strptime(str(item.time_last_modified)[:19], "%Y-%m-%d %H:%M:%S")
                except Exception:
                    u_time = None

            stmt = insert(MabangWarehouseMaster).values(
                warehouse_id=item.warehouse_id,
                name=item.name,
                code=item.code,
                status=item.status,
                type=item.type,
                is_default=item.is_default,
                country_code=item.country_code,
                province=item.province,
                city=item.city,
                area=item.area,
                address=item.address,
                zipcode=item.zipcode,
                contact=item.contact,
                telephone=item.telephone,
                phone=item.phone,
                finance_code=item.finance_code,
                rejects_warehouse_id=item.rejects_warehouse_id,
                remark=item.remark,
                time_created=c_time,
                time_last_modified=u_time,
                raw_data=raw_str,
                sync_time=now
            )

            on_duplicate_stmt = stmt.on_duplicate_key_update(
                name=stmt.inserted.name,
                code=stmt.inserted.code,
                status=stmt.inserted.status,
                type=stmt.inserted.type,
                is_default=stmt.inserted.is_default,
                country_code=stmt.inserted.country_code,
                province=stmt.inserted.province,
                city=stmt.inserted.city,
                area=stmt.inserted.area,
                address=stmt.inserted.address,
                zipcode=stmt.inserted.zipcode,
                contact=stmt.inserted.contact,
                telephone=stmt.inserted.telephone,
                phone=stmt.inserted.phone,
                finance_code=stmt.inserted.finance_code,
                rejects_warehouse_id=stmt.inserted.rejects_warehouse_id,
                remark=stmt.inserted.remark,
                time_created=stmt.inserted.time_created,
                time_last_modified=stmt.inserted.time_last_modified,
                raw_data=stmt.inserted.raw_data,
                sync_time=stmt.inserted.sync_time
            )

            self.db.execute(on_duplicate_stmt)
            count += 1

        self.db.commit()
        return count
