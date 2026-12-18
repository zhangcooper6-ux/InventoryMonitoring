import re
import time
import logging
import hashlib
import json
import threading
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional, Union
from collections import defaultdict
from sqlalchemy.orm import Session
from sqlalchemy import text

from core.database import SessionLocal
from models.entities import MabangReturnStorageAuditResolution, MabangReturnStorageAuditResolutionLog

logger = logging.getLogger(__name__)


class MabangReturnStorageAuditCacheManager:
    """
    退货单与流水对账（良次仓）全量核对结果内存计算缓存管理器:
    - 针对查询维度 (start_date, end_date, date_type, order_no, stock_sku, warehouse_name, return_order_status, return_goods_status) 生成 MD5 缓存键
    - 缓存核对计算出的 items_all, stats, summary
    - 翻页 (page)、改变每页条数 (page_size)、切换异常分类 (anomaly_type)、切换处理状态 (resolve_status_filter) 直接从缓存中切片与过滤返回 (< 5ms)
    - 用户点击【重新核查】或传入 force_refresh=True 时强制穿透缓存重算并刷新
    - 单条或批量标记处理状态时自动失效/清除缓存
    """
    _lock = threading.Lock()
    _cache: Dict[str, Dict[str, Any]] = {}
    MAX_ENTRIES = 50
    DEFAULT_TTL = 1800  # 30分钟

    @classmethod
    def make_cache_key(
        cls,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        date_type: str = "create_date",
        order_no: Optional[str] = None,
        stock_sku: Optional[str] = None,
        warehouse_name: Optional[str] = None,
        return_order_status: Optional[str] = None,
        return_goods_status: Optional[str] = None,
    ) -> str:
        norm_start = (start_date or "").strip()
        norm_end = (end_date or "").strip()
        norm_date_type = (date_type or "create_date").strip()
        clean_order_nos = sorted([o.strip() for o in re.split(r"[\s,，;；\n\r]+", (order_no or "").strip()) if o.strip()])
        clean_skus = sorted([k.strip().lower() for k in re.split(r"[\s,，;；\n\r]+", (stock_sku or "").strip()) if k.strip()])
        norm_wh = (warehouse_name or "").strip()
        clean_ret_statuses = sorted([s.strip() for s in re.split(r"[\s,，;；\n\r]+", str(return_order_status or "").strip()) if s.strip()])
        clean_goods_statuses = sorted([s.strip() for s in re.split(r"[\s,，;；\n\r]+", str(return_goods_status or "").strip()) if s.strip()])

        raw_key = json.dumps({
            "start": norm_start,
            "end": norm_end,
            "date_type": norm_date_type,
            "order_nos": clean_order_nos,
            "skus": clean_skus,
            "warehouse": norm_wh,
            "return_order_status": clean_ret_statuses,
            "return_goods_status": clean_goods_statuses
        }, sort_keys=True)
        return hashlib.md5(raw_key.encode("utf-8")).hexdigest()

    @classmethod
    def get(cls, key: str) -> Optional[Dict[str, Any]]:
        with cls._lock:
            entry = cls._cache.get(key)
            if not entry:
                return None
            if time.time() > entry["expires_at"]:
                cls._cache.pop(key, None)
                return None
            return {
                "items_all": entry["items_all"],
                "stats": entry["stats"],
                "summary": entry["summary"],
                "cached_at": entry["cached_at"]
            }

    @classmethod
    def set(cls, key: str, items_all: List[Dict[str, Any]], stats: Dict[str, Any], summary: Dict[str, Any], ttl: Optional[int] = None):
        ttl_val = ttl or cls.DEFAULT_TTL
        now = time.time()
        with cls._lock:
            if len(cls._cache) >= cls.MAX_ENTRIES:
                oldest_key = min(cls._cache.keys(), key=lambda k: cls._cache[k].get("created_ts", 0))
                cls._cache.pop(oldest_key, None)

            cls._cache[key] = {
                "items_all": items_all,
                "stats": stats,
                "summary": summary,
                "cached_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "created_ts": now,
                "expires_at": now + ttl_val
            }

    @classmethod
    def clear(cls):
        with cls._lock:
            cls._cache.clear()


class MabangReturnReconcileService:
    """
    马帮退货订单收货标识 vs 商品出入库流水 (区分良品/不良品仓维度) 专属核对服务
    """

    def __init__(self, db: Optional[Session] = None):
        self._external_db = db is not None
        self.db = db if db is not None else SessionLocal()

    def close(self):
        if not self._external_db and self.db:
            self.db.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def audit_return_vs_storage_logs(
        self,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        date_type: str = "create_date",  # create_date | update_time
        order_no: Optional[str] = None,   # 支持退货单号、平台订单号、退款ID，支持批量换行/逗号/空格
        stock_sku: Optional[str] = None,  # 支持商品SKU模糊或批量
        warehouse_name: Optional[str] = None,
        anomaly_type: str = "ANOMALY_ONLY", # ALL, ANOMALY_ONLY, ZERO_RECEIVED_BUT_STORAGE, STORAGE_GT_RETURN, RETURN_GT_STORAGE, WAREHOUSE_MISMATCH, MATCH
        resolve_status_filter: Optional[str] = "ALL", # ALL, UNRESOLVED, RESOLVED, IGNORED
        return_order_status: Optional[str] = None,
        return_goods_status: Optional[str] = None,
        page: int = 1,
        page_size: int = 50,
        is_export: bool = False,
        force_refresh: bool = False
    ) -> Dict[str, Any]:
        """
        核心对账查询入口:
        - 接入 MabangReturnStorageAuditCacheManager 缓存机制
        - 首次查询全量核对并写入缓存 (items_all, stats, summary)
        - 翻页 (page)、修改每页条数 (page_size)、切换异常类型 (anomaly_type) 及切换处理状态 (resolve_status_filter) 直接在内存中切片与过滤返回 (< 5ms)
        - force_refresh=True 时强制穿透缓存重算
        """
        t0 = time.time()

        # 检查是否命中全量核对结果缓存
        cache_key = MabangReturnStorageAuditCacheManager.make_cache_key(
            start_date=start_date,
            end_date=end_date,
            date_type=date_type,
            order_no=order_no,
            stock_sku=stock_sku,
            warehouse_name=warehouse_name,
            return_order_status=return_order_status,
            return_goods_status=return_goods_status
        )

        cached_data = None if force_refresh else MabangReturnStorageAuditCacheManager.get(cache_key)
        if cached_data is not None:
            items_all = cached_data["items_all"]
            stats = cached_data["stats"]
            summary = cached_data["summary"]
            from_cache = True
            cached_at = cached_data["cached_at"]
        else:
            where_mro = []
            params: Dict[str, Any] = {}

            # 1. 单号批量解析与匹配
            clean_order_no = (order_no or "").strip()
            order_no_list = []
            if clean_order_no:
                order_no_list = [x.strip() for x in re.split(r"[\s,，;；\n\r]+", clean_order_no) if x.strip()]

            if order_no_list:
                if len(order_no_list) == 1:
                    where_mro.append("(mro.return_order_id = :ord_no OR mro.refunds_order_id = :ord_no OR mro.platform_order_id = :ord_no)")
                    params["ord_no"] = order_no_list[0]
                else:
                    chunk_size = 500
                    chunk_clauses = []
                    for idx, i in enumerate(range(0, len(order_no_list), chunk_size)):
                        p_chunk = tuple(order_no_list[i : i + chunk_size])
                        p_key = f"ord_nos_{idx}"
                        chunk_clauses.append(f"(mro.return_order_id IN :{p_key} OR mro.refunds_order_id IN :{p_key} OR mro.platform_order_id IN :{p_key})")
                        params[p_key] = p_chunk
                    where_mro.append(f"({' OR '.join(chunk_clauses)})")

            # 2. SKU 批量解析与预过滤
            clean_sku = (stock_sku or "").strip()
            sku_list = []
            if clean_sku:
                sku_list = [s.strip() for s in re.split(r"[\s,，;；\n\r]+", clean_sku) if s.strip()]

            if sku_list:
                if len(sku_list) == 1:
                    where_mro.append("""
                        EXISTS (
                            SELECT 1 FROM mabang_return_order_item mroi_s
                            WHERE (mroi_s.return_order_id = mro.return_order_id OR mroi_s.refunds_order_id = mro.refunds_order_id)
                              AND mroi_s.stock_sku LIKE :sku_single
                        )
                    """)
                    params["sku_single"] = f"%{sku_list[0]}%"
                else:
                    where_mro.append("""
                        EXISTS (
                            SELECT 1 FROM mabang_return_order_item mroi_s
                            WHERE (mroi_s.return_order_id = mro.return_order_id OR mroi_s.refunds_order_id = mro.refunds_order_id)
                              AND mroi_s.stock_sku IN :sku_multi
                        )
                    """)
                    params["sku_multi"] = tuple(sku_list)

            # 3. 时间过滤 (指定单号时不强制30天限制，未指定时默认近30天)
            eff_start = (start_date or "").strip()
            eff_end = (end_date or "").strip()
            if not order_no_list and not eff_start and not eff_end:
                eff_start = (datetime.now() - timedelta(days=30)).strftime("%Y-%m-%d")
                eff_end = datetime.now().strftime("%Y-%m-%d")

            col_date = "mro.update_time" if str(date_type).strip() == "update_time" else "mro.create_date"

            if eff_start:
                clean_s = f"{eff_start} 00:00:00" if len(eff_start) == 10 else eff_start
                where_mro.append(f"{col_date} >= :start_time")
                params["start_time"] = clean_s
            if eff_end:
                clean_e = f"{eff_end} 23:59:59" if len(eff_end) == 10 else eff_end
                where_mro.append(f"{col_date} <= :end_time")
                params["end_time"] = clean_e

            # 4. 退货单状态与退回状态
            if return_order_status and str(return_order_status).strip() not in ("ALL", ""):
                st_list = [s.strip() for s in re.split(r"[\s,，;；\n\r]+", str(return_order_status).strip()) if s.strip()]
                if len(st_list) == 1:
                    where_mro.append("mro.status = :mro_status")
                    params["mro_status"] = st_list[0]
                elif len(st_list) > 1:
                    where_mro.append("mro.status IN :mro_statuses")
                    params["mro_statuses"] = tuple(st_list)

            if return_goods_status and str(return_goods_status).strip() not in ("ALL", ""):
                rst_list = [s.strip() for s in re.split(r"[\s,，;；\n\r]+", str(return_goods_status).strip()) if s.strip()]
                if len(rst_list) == 1:
                    where_mro.append("mro.return_status = :mro_ret_status")
                    params["mro_ret_status"] = rst_list[0]
                elif len(rst_list) > 1:
                    where_mro.append("mro.return_status IN :mro_ret_statuses")
                    params["mro_ret_statuses"] = tuple(rst_list)

            # 5. 仓库过滤
            if warehouse_name and warehouse_name.strip():
                wh_val = warehouse_name.strip()
                where_mro.append("""
                    EXISTS (
                        SELECT 1 FROM mabang_return_order_item mroi_w
                        WHERE (mroi_w.return_order_id = mro.return_order_id OR mroi_w.refunds_order_id = mro.refunds_order_id)
                          AND (mroi_w.warehouse_name LIKE :mro_wh OR mroi_w.warehouse_code LIKE :mro_wh)
                    )
                """)
                params["mro_wh"] = f"%{wh_val}%"

            where_sql = " AND ".join(where_mro) if where_mro else "1=1"

            sql_orders = f"""
                SELECT 
                    mro.return_order_id,
                    mro.refunds_order_id,
                    mro.platform_order_id,
                    mro.shop_name,
                    mro.status AS return_order_status,
                    mro.return_status AS return_goods_status,
                    mro.total_return_quantity,
                    mro.total_received_quantity,
                    mro.create_date,
                    mro.update_time
                FROM mabang_return_order mro
                WHERE {where_sql}
                ORDER BY mro.create_date DESC
                LIMIT 15000
            """
            order_rows = self.db.execute(text(sql_orders), params).fetchall()

            if not order_rows:
                empty_stats = {
                    "total_audited": 0,
                    "total_matched": 0,
                    "total_diff": 0,
                    "zero_received_storage": 0,
                    "storage_gt_return": 0,
                    "warehouse_mismatch": 0,
                    "return_gt_storage": 0,
                    "unresolved_count": 0,
                    "resolved_count": 0,
                    "ignored_count": 0
                }
                empty_summary = {
                    "total_return_items": 0,
                    "anomaly_count": 0,
                    "zero_received_but_storage_count": 0,
                    "storage_gt_return_count": 0,
                    "warehouse_mismatch_count": 0,
                    "match_count": 0,
                    "return_gt_storage_count": 0,
                    "unresolved_count": 0,
                    "resolved_count": 0,
                    "ignored_count": 0
                }
                MabangReturnStorageAuditCacheManager.set(cache_key, [], empty_stats, empty_summary)
                return {
                    "status": "success",
                    "success": True,
                    "from_cache": False,
                    "cached_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "total": 0,
                    "page": page,
                    "page_size": page_size,
                    "stats": empty_stats,
                    "summary": empty_summary,
                    "items": []
                }

            order_dict = {}
            ret_ids = []
            ref_ids = []
            for o in order_rows:
                if o.return_order_id:
                    order_dict[o.return_order_id] = o
                    ret_ids.append(o.return_order_id)
                if o.refunds_order_id:
                    order_dict[str(o.refunds_order_id)] = o
                    ref_ids.append(str(o.refunds_order_id))

            # 6. 分段检索退货单明细 (每批 1000 个单号)
            items = []
            batch_size = 1000
            for i in range(0, len(ret_ids), batch_size):
                sub_rets = ret_ids[i:i+batch_size]
                sub_refs = ref_ids[i:i+batch_size]
                sql_items = """
                    SELECT 
                        return_order_id,
                        refunds_order_id,
                        stock_sku,
                        stock_name,
                        quantity,
                        quantity1,
                        warehouse_name,
                        warehouse_code
                    FROM mabang_return_order_item
                    WHERE return_order_id IN :sub_rets OR refunds_order_id IN :sub_refs
                """
                sub_items = self.db.execute(text(sql_items), {"sub_rets": tuple(sub_rets), "sub_refs": tuple(sub_refs)}).fetchall()
                items.extend(sub_items)

            # 组织退货单明细映射: (sn, sku) -> item
            mro_item_map = defaultdict(lambda: {
                "return_qty": 0,
                "received_qty": 0,
                "warehouse_name": "",
                "warehouse_code": "",
                "stock_name": "",
                "refunds_order_id": ""
            })
            for it in items:
                sn = it.return_order_id or str(it.refunds_order_id)
                sku = it.stock_sku
                if not sn or not sku:
                    continue
                entry = mro_item_map[(sn, sku)]
                entry["return_qty"] += int(it.quantity or 0)
                entry["received_qty"] += int(it.quantity1 or 0)
                if it.warehouse_name:
                    entry["warehouse_name"] = it.warehouse_name
                if it.warehouse_code:
                    entry["warehouse_code"] = it.warehouse_code
                if it.stock_name:
                    entry["stock_name"] = it.stock_name
                if it.refunds_order_id:
                    entry["refunds_order_id"] = str(it.refunds_order_id)

            # 6.1 检索人工处理标记 (Resolution)
            resolution_map = {}
            target_ids = list(set(ret_ids + ref_ids))
            for i in range(0, len(target_ids), batch_size):
                sub_ids = target_ids[i:i+batch_size]
                sql_res = """
                    SELECT 
                        return_order_id,
                        stock_sku,
                        resolve_status,
                        resolution_type,
                        resolved_qty,
                        operator,
                        remark,
                        resolved_at
                    FROM mabang_return_storage_audit_resolutions
                    WHERE return_order_id IN :sub_ids
                """
                res_rows = self.db.execute(text(sql_res), {"sub_ids": tuple(sub_ids)}).fetchall()
                for rr in res_rows:
                    resolution_map[(rr.return_order_id, rr.stock_sku)] = rr

            # 7. 分段检索出入库流水 (code IN sub_rets AND ctype='1' AND ptype='16')
            storage_logs = []
            for i in range(0, len(ret_ids), batch_size):
                sub_rets = ret_ids[i:i+batch_size]
                sql_logs = """
                    SELECT 
                        id,
                        code,
                        order_bill_no,
                        stock_sku,
                        quantity,
                        warehouse_name,
                        oper_name,
                        time_created
                    FROM mabang_storage_logs
                    WHERE code IN :sub_rets AND ctype = '1' AND ptype = '16'
                """
                sub_logs = self.db.execute(text(sql_logs), {"sub_rets": tuple(sub_rets)}).fetchall()
                storage_logs.extend(sub_logs)

            # 汇总流水: (code, sku) -> good_qty, reject_qty, warehouses, latest_time, details
            storage_map = defaultdict(lambda: {
                "good_qty": 0.0,
                "reject_qty": 0.0,
                "warehouses": set(),
                "latest_time": None,
                "details": []
            })
            for sl in storage_logs:
                sn = sl.code
                sku = sl.stock_sku
                qty = float(sl.quantity or 0)
                wh = sl.warehouse_name or ""
                is_reject = ("不良" in wh)
                st = storage_map[(sn, sku)]
                if is_reject:
                    st["reject_qty"] += qty
                else:
                    st["good_qty"] += qty
                if wh:
                    st["warehouses"].add(wh)
                if not st["latest_time"] or (sl.time_created and sl.time_created > st["latest_time"]):
                    st["latest_time"] = sl.time_created
                st["details"].append({
                    "id": sl.id,
                    "create_time": sl.time_created.strftime("%Y-%m-%d %H:%M:%S") if sl.time_created else "",
                    "warehouse_name": wh,
                    "quantity": qty,
                    "create_name": sl.oper_name or ""
                })

            # 8. 交叉核对判定
            STATUS_MAP = {
                '1': '待处理', '2': '已退款', '3': '已重发', '4': '已完成', '5': '已作废'
            }
            RETURN_STATUS_MAP = {
                '0': '待退回', '1': '退回中', '2': '已退回', '3': '包裹丢失'
            }

            all_keys = set(mro_item_map.keys()) | set(storage_map.keys())

            # 如果前置指定了 sku_list，对比时进行精准过滤
            if sku_list:
                filtered_keys = set()
                for (sn, sku) in all_keys:
                    if len(sku_list) == 1:
                        if sku_list[0].lower() in (sku or "").lower():
                            filtered_keys.add((sn, sku))
                    else:
                        if sku in sku_list:
                            filtered_keys.add((sn, sku))
                all_keys = filtered_keys

            stats = {
                "total_audited": len(all_keys),
                "total_matched": 0,
                "total_diff": 0,
                "zero_received_storage": 0, # 退货单标识0件但流水已入库
                "storage_gt_return": 0,     # 流水多于退货单标识
                "warehouse_mismatch": 0,    # 良次品仓错位
                "return_gt_storage": 0,     # 流水缺失或少入
                "unresolved_count": 0,      # 待处理
                "resolved_count": 0,        # 已处理/已核减
                "ignored_count": 0          # 已确认忽略
            }

            all_records = []

            for (sn, sku) in all_keys:
                it = mro_item_map.get((sn, sku), {
                    "return_qty": 0,
                    "received_qty": 0,
                    "warehouse_name": "",
                    "warehouse_code": "",
                    "stock_name": "",
                    "refunds_order_id": ""
                })
                sl = storage_map.get((sn, sku), {
                    "good_qty": 0.0,
                    "reject_qty": 0.0,
                    "warehouses": set(),
                    "latest_time": None
                })

                o = order_dict.get(sn) or order_dict.get(it["refunds_order_id"])

                return_qty = it["return_qty"]
                received_qty = it["received_qty"]
                good_qty = sl["good_qty"]
                reject_qty = sl["reject_qty"]
                total_log_qty = good_qty + reject_qty

                is_diff = False
                diff_type = "MATCH"
                diff_desc = "入库数量与良品/不良品仓流水完全一致"

                if total_log_qty == received_qty:
                    if total_log_qty > 0 and reject_qty > 0 and good_qty == 0:
                        # 总数相符但全部进了不良品仓 (良次品仓错位)
                        is_diff = True
                        diff_type = "WAREHOUSE_MISMATCH"
                        diff_desc = f"入库总数相符({received_qty})，但实际全部入库至不良品仓({', '.join(sl['warehouses'])})"
                        stats["warehouse_mismatch"] += 1
                    else:
                        stats["total_matched"] += 1
                elif total_log_qty > received_qty:
                    is_diff = True
                    if received_qty == 0:
                        diff_type = "ZERO_RECEIVED_BUT_STORAGE"
                        diff_desc = f"退货单收货标识为0(未收货)，但出入库流水已入库{total_log_qty}件(良品:{good_qty}, 不良品:{reject_qty})"
                        stats["zero_received_storage"] += 1
                    else:
                        diff_type = "STORAGE_GT_RETURN"
                        diff_desc = f"出入库流水入库数({total_log_qty}) > 退货单标识收货数({received_qty})，差异+{total_log_qty - received_qty}件"
                        stats["storage_gt_return"] += 1
                else:
                    is_diff = True
                    diff_type = "RETURN_GT_STORAGE"
                    if total_log_qty == 0:
                        diff_desc = f"退货单已标识收货{received_qty}件，但商品出入库流水完全缺失"
                    else:
                        diff_desc = f"退货单已标识收货{received_qty}件，但出入库流水仅入库{total_log_qty}件，少入{received_qty - total_log_qty}件"
                    stats["return_gt_storage"] += 1

                if is_diff:
                    stats["total_diff"] += 1

                # 人工处理状态解析
                reso = resolution_map.get((sn, sku)) or (resolution_map.get((it["refunds_order_id"], sku)) if it.get("refunds_order_id") else None)
                cur_resolve_status = reso.resolve_status if reso else "UNRESOLVED"
                cur_resolution_type = reso.resolution_type if reso else ""
                cur_resolved_qty = reso.resolved_qty if reso else 0
                cur_operator = reso.operator if reso else ""
                cur_remark = reso.remark if reso else ""
                cur_resolved_at = reso.resolved_at.strftime("%Y-%m-%d %H:%M:%S") if (reso and reso.resolved_at) else ""

                # 仅对差异项或有处理标记的项统计处理状态
                if is_diff or cur_resolve_status != "UNRESOLVED":
                    if cur_resolve_status == "RESOLVED":
                        stats["resolved_count"] += 1
                    elif cur_resolve_status == "IGNORED":
                        stats["ignored_count"] += 1
                    else:
                        stats["unresolved_count"] += 1

                # 整理全量记录 (不过早在此处过滤，以便写入内存缓存后支持任意分类秒切)
                rec = {
                    "return_order_id": sn,
                    "order_no": sn,
                    "refunds_order_id": it["refunds_order_id"] or (o.refunds_order_id if o else ""),
                    "platform_order_id": o.platform_order_id if o else "",
                    "order_id": getattr(o, "order_id", "") if o else "",
                    "shop_name": o.shop_name if o else "",
                    "warehouse_name": it["warehouse_name"],
                    "return_warehouse": it["warehouse_name"],
                    "create_date": o.create_date.strftime("%Y-%m-%d %H:%M:%S") if (o and o.create_date) else "",
                    "finish_date": o.update_time.strftime("%Y-%m-%d %H:%M:%S") if (o and o.update_time) else "",
                    "update_time": o.update_time.strftime("%Y-%m-%d %H:%M:%S") if (o and o.update_time) else "",
                    "stock_sku": sku,
                    "product_name": it["stock_name"],
                    "stock_name": it["stock_name"],
                    "quantity": return_qty,
                    "return_qty": return_qty,
                    "received_qty": received_qty,
                    "return_received_qty": received_qty,
                    "storage_good_qty": good_qty,
                    "good_qty": good_qty,
                    "storage_reject_qty": reject_qty,
                    "reject_qty": reject_qty,
                    "total_storage_qty": total_log_qty,
                    "total_log_qty": total_log_qty,
                    "diff_qty": round(total_log_qty - received_qty, 2),
                    "diff_type": diff_type,
                    "anomaly_type": diff_type,
                    "diff_desc": diff_desc,
                    "is_diff": is_diff,
                    "resolve_status": cur_resolve_status,
                    "resolution_type": cur_resolution_type,
                    "resolved_qty": cur_resolved_qty,
                    "resolve_operator": cur_operator,
                    "operator": cur_operator,
                    "resolve_remark": cur_remark,
                    "remark": cur_remark,
                    "resolved_at": cur_resolved_at,
                    "status": o.return_order_status if o else "",
                    "status_text": STATUS_MAP.get(str(o.return_order_status if o else ''), str(o.return_order_status if o else '')),
                    "return_order_status": o.return_order_status if o else "",
                    "return_order_status_cn": STATUS_MAP.get(str(o.return_order_status if o else ''), str(o.return_order_status if o else '')),
                    "return_goods_status": o.return_goods_status if o else "",
                    "return_goods_status_cn": RETURN_STATUS_MAP.get(str(o.return_goods_status if o else ''), str(o.return_goods_status if o else '')),
                    "return_goods_status_text": RETURN_STATUS_MAP.get(str(o.return_goods_status if o else ''), str(o.return_goods_status if o else '')),
                    "storage_warehouses": list(sl["warehouses"]),
                    "storage_warehouses_str": ", ".join(sl["warehouses"]),
                    "storage_latest_time": sl["latest_time"].strftime("%Y-%m-%d %H:%M:%S") if sl["latest_time"] else "",
                    "storage_details": sl.get("details", [])
                }
                all_records.append(rec)

            summary = {
                "total_return_items": stats["total_audited"],
                "anomaly_count": stats["total_diff"],
                "zero_received_but_storage_count": stats["zero_received_storage"],
                "storage_gt_return_count": stats["storage_gt_return"],
                "warehouse_mismatch_count": stats["warehouse_mismatch"],
                "match_count": stats["total_matched"],
                "return_gt_storage_count": stats["return_gt_storage"],
                "unresolved_count": stats["unresolved_count"],
                "resolved_count": stats["resolved_count"],
                "ignored_count": stats["ignored_count"]
            }

            # 存入全量核对结果内存缓存 (后续翻页、修改条数、筛选异常毫秒级返回)
            MabangReturnStorageAuditCacheManager.set(
                key=cache_key,
                items_all=all_records,
                stats=stats,
                summary=summary
            )
            from_cache = False
            cached_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            items_all = all_records

        # 内存切片与多维过滤 (由 items_all 出发)
        norm_res_filter = (resolve_status_filter or "ALL").strip().upper()
        norm_anomaly = (anomaly_type or "ANOMALY_ONLY").strip().upper()

        filtered_records = []
        for r in items_all:
            # 1. 人工处理状态过滤
            if norm_res_filter != "ALL" and norm_res_filter:
                if r.get("resolve_status") != norm_res_filter:
                    continue

            # 2. 差异分类过滤
            is_diff = r.get("is_diff", False)
            diff_type = r.get("diff_type", "")
            if norm_anomaly == "ANOMALY_ONLY" and not is_diff:
                continue
            elif norm_anomaly == "MATCH" and is_diff:
                continue
            elif norm_anomaly == "ZERO_RECEIVED_BUT_STORAGE" and diff_type != "ZERO_RECEIVED_BUT_STORAGE":
                continue
            elif norm_anomaly == "STORAGE_GT_RETURN" and diff_type not in ("STORAGE_GT_RETURN", "ZERO_RECEIVED_BUT_STORAGE"):
                continue
            elif norm_anomaly == "WAREHOUSE_MISMATCH" and diff_type != "WAREHOUSE_MISMATCH":
                continue
            elif norm_anomaly == "RETURN_GT_STORAGE" and diff_type != "RETURN_GT_STORAGE":
                continue

            filtered_records.append(r)

        # 排序：优先差异严重程度，再按创建时间倒序
        PRIORITY_ORDER = {
            "ZERO_RECEIVED_BUT_STORAGE": 1,
            "STORAGE_GT_RETURN": 2,
            "WAREHOUSE_MISMATCH": 3,
            "RETURN_GT_STORAGE": 4,
            "QTY_MISMATCH": 5,
            "MATCH": 6
        }
        filtered_records.sort(key=lambda r: (
            PRIORITY_ORDER.get(r.get("diff_type"), 99),
            -(len(r.get("create_date") or "") and int(datetime.strptime(r["create_date"], "%Y-%m-%d %H:%M:%S").timestamp()) or 0)
        ))

        total_count = len(filtered_records)
        if is_export:
            paged_items = filtered_records
        else:
            offset = max(0, (page - 1) * page_size)
            paged_items = filtered_records[offset:offset + page_size]

        cost = time.time() - t0
        logger.info(f"马帮退货单与流水核对{'[命中缓存]' if from_cache else '[实时全量核查]'}: 返回 {len(paged_items)}/{total_count} 项，耗时 {cost:.3f}s")

        return {
            "status": "success",
            "success": True,
            "from_cache": from_cache,
            "cached_at": cached_at,
            "total": total_count,
            "page": page,
            "page_size": page_size,
            "stats": stats,
            "summary": summary,
            "items": paged_items
        }

    def resolve_audit_difference(
        self,
        return_order_id: str,
        stock_sku: str,
        resolve_status: str = "RESOLVED",
        resolution_type: Optional[str] = None,
        resolved_qty: Optional[int] = 0,
        operator: Optional[str] = "admin",
        remark: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        单条标记或修改退货单与流水差异排查状态:
        - RESOLVED: 已处理/已核减 (马帮手工出库核减等)
        - IGNORED: 已确认忽略 (免调/正常差异)
        - UNRESOLVED: 撤销标记恢复未处理
        """
        oid = str(return_order_id or "").strip()
        sku = str(stock_sku or "").strip()
        if not oid or not sku:
            raise ValueError("退货单号 return_order_id 与商品 stock_sku 不能为空")

        norm_status = str(resolve_status or "RESOLVED").strip().upper()
        if norm_status not in ("RESOLVED", "IGNORED", "UNRESOLVED"):
            raise ValueError(f"不支持的处理状态: {resolve_status}，仅支持 RESOLVED, IGNORED, UNRESOLVED")

        record = self.db.query(MabangReturnStorageAuditResolution).filter(
            MabangReturnStorageAuditResolution.return_order_id == oid,
            MabangReturnStorageAuditResolution.stock_sku == sku
        ).first()

        now = datetime.now()
        old_status = record.resolve_status if record else None
        if record:
            action_desc = "CANCEL" if norm_status == "UNRESOLVED" else "UPDATE"
            record.resolve_status = norm_status
            if resolution_type is not None:
                record.resolution_type = resolution_type
            if resolved_qty is not None:
                record.resolved_qty = resolved_qty
            if operator:
                record.operator = operator
            if remark is not None:
                record.remark = remark
            record.resolved_at = now
            record.updated_at = now
        else:
            action_desc = "RESOLVE"
            record = MabangReturnStorageAuditResolution(
                return_order_id=oid,
                stock_sku=sku,
                resolve_status=norm_status,
                resolution_type=resolution_type or "",
                resolved_qty=resolved_qty or 0,
                operator=operator or "admin",
                remark=remark or "",
                resolved_at=now,
                created_at=now,
                updated_at=now
            )
            self.db.add(record)

        # 记录操作历史流水
        log_entry = MabangReturnStorageAuditResolutionLog(
            return_order_id=oid,
            stock_sku=sku,
            action=action_desc,
            old_resolve_status=old_status,
            new_resolve_status=norm_status,
            resolution_type=resolution_type if resolution_type is not None else (record.resolution_type or ""),
            resolved_qty=resolved_qty if resolved_qty is not None else (record.resolved_qty or 0),
            operator=operator or (record.operator or "admin"),
            remark=remark if remark is not None else (record.remark or ""),
            created_at=now
        )
        self.db.add(log_entry)

        self.db.commit()
        # 清除核对缓存，确保前端下次查询能够展示最新的处理状态
        MabangReturnStorageAuditCacheManager.clear()
        return {
            "status": "success",
            "message": f"退货单 {oid} SKU {sku} 状态已更新为 {norm_status}",
            "data": {
                "return_order_id": oid,
                "stock_sku": sku,
                "resolve_status": norm_status,
                "resolution_type": record.resolution_type,
                "resolved_qty": record.resolved_qty,
                "operator": record.operator,
                "remark": record.remark,
                "resolved_at": record.resolved_at.strftime("%Y-%m-%d %H:%M:%S") if record.resolved_at else ""
            }
        }

    def batch_resolve_audit_differences(
        self,
        items: List[Dict[str, Any]],
        resolve_status: str = "RESOLVED",
        resolution_type: Optional[str] = None,
        operator: Optional[str] = None,
        remark: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        批量标记退货单与流水差异排查状态:
        items 列表元素格式: {"return_order_id": "xxx", "stock_sku": "yyy", "resolved_qty": 1 (可选)}
        """
        if not items:
            return {"status": "success", "message": "提交列表为空", "updated_count": 0}

        norm_status = str(resolve_status or "RESOLVED").strip().upper()
        if norm_status not in ("RESOLVED", "IGNORED", "UNRESOLVED"):
            raise ValueError(f"不支持的处理状态: {resolve_status}")

        now = datetime.now()
        updated_count = 0

        for it in items:
            oid = str(it.get("return_order_id") or it.get("order_no") or "").strip()
            sku = str(it.get("stock_sku") or it.get("sku") or "").strip()
            if not oid or not sku:
                continue

            qty = it.get("resolved_qty")
            try:
                qty_val = int(qty) if qty is not None else 0
            except Exception:
                qty_val = 0

            rec = self.db.query(MabangReturnStorageAuditResolution).filter(
                MabangReturnStorageAuditResolution.return_order_id == oid,
                MabangReturnStorageAuditResolution.stock_sku == sku
            ).first()

            old_status = rec.resolve_status if rec else None
            action_desc = "BATCH_CANCEL" if norm_status == "UNRESOLVED" else "BATCH_RESOLVE"

            if rec:
                rec.resolve_status = norm_status
                if resolution_type:
                    rec.resolution_type = resolution_type
                if qty is not None:
                    rec.resolved_qty = qty_val
                if operator:
                    rec.operator = operator
                if remark is not None:
                    rec.remark = remark
                rec.resolved_at = now
                rec.updated_at = now
            else:
                rec = MabangReturnStorageAuditResolution(
                    return_order_id=oid,
                    stock_sku=sku,
                    resolve_status=norm_status,
                    resolution_type=resolution_type or "",
                    resolved_qty=qty_val,
                    operator=operator or "admin",
                    remark=remark or "",
                    resolved_at=now,
                    created_at=now,
                    updated_at=now
                )
                self.db.add(rec)

            # 记录批量标记操作历史流水
            log_entry = MabangReturnStorageAuditResolutionLog(
                return_order_id=oid,
                stock_sku=sku,
                action=action_desc,
                old_resolve_status=old_status,
                new_resolve_status=norm_status,
                resolution_type=resolution_type if resolution_type is not None else (rec.resolution_type or ""),
                resolved_qty=qty_val if qty is not None else (rec.resolved_qty or 0),
                operator=operator or (rec.operator or "admin"),
                remark=remark if remark is not None else (rec.remark or ""),
                created_at=now
            )
            self.db.add(log_entry)
            updated_count += 1

        self.db.commit()
        # 清除核对缓存，确保前端下次查询能够展示最新的处理状态
        MabangReturnStorageAuditCacheManager.clear()
        return {
            "status": "success",
            "message": f"成功批量标记 {updated_count} 条记录为 {norm_status}",
            "updated_count": updated_count
        }

    def get_audit_resolution_logs(
        self,
        return_order_id: str,
        stock_sku: str
    ) -> Dict[str, Any]:
        """
        查询指定单号与SKU的人工处理历史操作流水
        """
        oid = (return_order_id or "").strip()
        sku = (stock_sku or "").strip()
        if not oid or not sku:
            return {"status": "success", "return_order_id": oid, "stock_sku": sku, "current": None, "total_logs": 0, "logs": []}

        logs = self.db.query(MabangReturnStorageAuditResolutionLog).filter(
            MabangReturnStorageAuditResolutionLog.return_order_id == oid,
            MabangReturnStorageAuditResolutionLog.stock_sku == sku
        ).order_by(MabangReturnStorageAuditResolutionLog.id.desc()).all()

        STATUS_MAP = {
            "UNRESOLVED": "未处理",
            "RESOLVED": "已处理/已核减",
            "IGNORED": "已确认忽略"
        }
        TYPE_MAP = {
            "MABANG_MANUAL_OUT": "马帮手工出库核减 (其他出库/盘亏)",
            "CANCEL_STORAGE_LOG": "冲销错误出入库流水",
            "DATA_CORRECTION": "单据数据修正",
            "NORMAL_DIFFERENCE": "业务正常差异/损耗免调",
            "OTHER": "其他线下排查核销"
        }
        ACTION_MAP = {
            "RESOLVE": "单条标记",
            "UPDATE": "修改标记",
            "CANCEL": "撤销标记",
            "BATCH_RESOLVE": "批量标记",
            "BATCH_CANCEL": "批量撤销"
        }

        items = []
        for l in logs:
            items.append({
                "id": l.id,
                "action": l.action,
                "action_cn": ACTION_MAP.get(l.action, l.action),
                "from_status": l.old_resolve_status,
                "to_status": l.new_resolve_status,
                "old_status": l.old_resolve_status,
                "old_status_cn": STATUS_MAP.get(l.old_resolve_status, l.old_resolve_status or "未处理"),
                "new_status": l.new_resolve_status,
                "new_status_cn": STATUS_MAP.get(l.new_resolve_status, l.new_resolve_status),
                "resolution_type": l.resolution_type,
                "resolution_type_cn": TYPE_MAP.get(l.resolution_type, l.resolution_type or "-"),
                "resolved_qty": l.resolved_qty,
                "operator": l.operator or "-",
                "remark": l.remark or "-",
                "created_at": l.created_at.strftime("%Y-%m-%d %H:%M:%S") if l.created_at else ""
            })

        current = self.db.query(MabangReturnStorageAuditResolution).filter(
            MabangReturnStorageAuditResolution.return_order_id == oid,
            MabangReturnStorageAuditResolution.stock_sku == sku
        ).first()

        current_data = None
        if current:
            current_data = {
                "resolve_status": current.resolve_status,
                "resolve_status_cn": STATUS_MAP.get(current.resolve_status, current.resolve_status),
                "resolution_type": current.resolution_type,
                "resolution_type_cn": TYPE_MAP.get(current.resolution_type, current.resolution_type or "-"),
                "resolved_qty": current.resolved_qty,
                "operator": current.operator,
                "remark": current.remark,
                "resolved_at": current.resolved_at.strftime("%Y-%m-%d %H:%M:%S") if current.resolved_at else ""
            }

        return {
            "status": "success",
            "return_order_id": oid,
            "stock_sku": sku,
            "current": current_data,
            "resolution": current_data,
            "total_logs": len(items),
            "logs": items
        }
