import hashlib
import json
import logging
import re
import threading
import time
from collections import defaultdict
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional, Union
from sqlalchemy.orm import Session
from sqlalchemy import text, and_

from core.database import SessionLocal
from models.entities import (
    MabangOrder,
    MabangOrderItem,
    YuancangReturnOrder,
    YuancangReturnOrderDetail,
    YuancangReturnOrderCheckDetail,
    ZtoReturnOrder,
    ZtoReturnOrderItem,
    ReturnCompensationRecord,
    ReturnInspectionAuditResolution,
    ReturnInspectionAuditResolutionLog
)
from adapters.factory import AdapterFactory

logger = logging.getLogger(__name__)


class ReturnInspectionAuditCacheManager:
    """
    退货验货流水差异核对全量结果内存缓存管理器:
    - 针对 (start_date, end_date, platform_order_id, source_return_sn, stock_sku, source_system) 缓存核对计算出的 items_all 和 summary
    - 翻页 (page)、改变每页条数 (page_size)、切换异常分类 (anomaly_type)、切换处理状态 (resolve_status) 时毫秒级从缓存中切片返回
    - 用户点击【手工核查/排查】或传入 force_refresh=True 时强制重算并刷新
    - 人工标记处理状态或批量处理时自动失效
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
        platform_order_id: Optional[str] = None,
        source_return_sn: Optional[str] = None,
        stock_sku: Optional[str] = None,
        source_system: Optional[str] = None
    ) -> str:
        norm_start = (start_date or "").strip()
        norm_end = (end_date or "").strip()
        clean_order_ids = sorted([o.strip() for o in re.split(r"[\s,，;；\n\r]+", (platform_order_id or "").strip()) if o.strip()])
        clean_return_sns = sorted([s.strip() for s in re.split(r"[\s,，;；\n\r]+", (source_return_sn or "").strip()) if s.strip()])
        clean_skus = sorted([k.strip().lower() for k in re.split(r"[\s,，;；\n\r]+", (stock_sku or "").strip()) if k.strip()])
        norm_src = (source_system or "").strip().upper()

        raw_key = json.dumps({
            "start": norm_start,
            "end": norm_end,
            "orders": clean_order_ids,
            "sns": clean_return_sns,
            "skus": clean_skus,
            "src": norm_src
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
                "summary_data": entry["summary_data"],
                "target_pids_count": entry["target_pids_count"],
                "cached_at": entry["cached_at"]
            }

    @classmethod
    def set(cls, key: str, items_all: List[Dict[str, Any]], summary_data: Dict[str, Any], target_pids_count: int, ttl: Optional[int] = None):
        ttl_val = ttl or cls.DEFAULT_TTL
        now = time.time()
        with cls._lock:
            if len(cls._cache) >= cls.MAX_ENTRIES:
                oldest_key = min(cls._cache.keys(), key=lambda k: cls._cache[k].get("created_ts", 0))
                cls._cache.pop(oldest_key, None)

            cls._cache[key] = {
                "items_all": items_all,
                "summary_data": summary_data,
                "target_pids_count": target_pids_count,
                "cached_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "created_ts": now,
                "expires_at": now + ttl_val
            }

    @classmethod
    def clear(cls):
        with cls._lock:
            cls._cache.clear()


class ReturnCompensationService:
    """
    退货补偿规则引擎服务：
    负责将海外仓已完成的退货单（按实际验货入库良品数量）反向对齐马帮销售订单，
    在命中规则（如马帮订单已发货、非退货、平台原始状态CANCELLED、预报成功）时，
    调用马帮开放平台 `order-do-return-order` 创建退货单，并登记补偿履约流水。
    """

    DEFAULT_RULE_CODE = "RULE_SHIPPED_CANCELLED_COMPENSATE"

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

    def preview_candidates(
        self,
        order_status: str = "3",
        is_returned: Optional[str] = "2",
        platform_order_status: Optional[str] = None,
        platform_order_statuses: Optional[List[str]] = None,
        is_refund: Optional[str] = None,
        is_forecast: Optional[str] = "1",
        is_resend: Optional[str] = None,
        resend_match_orig: bool = False,
        shop_name: Optional[str] = None,
        my_logistics_channel_name: Optional[str] = None,
        my_logistics_channel_names: Optional[List[str]] = None,
        return_status: Optional[Union[int, str]] = 60,
        source_system: str = "YUANCANG",
        page: int = 1,
        page_size: int = 50,
        platform_order_id: Optional[str] = None,
        source_return_sn: Optional[str] = None,
        finish_time_start: Optional[str] = None,
        finish_time_end: Optional[str] = None,
        return_order_status: Optional[str] = None,
        return_goods_status: Optional[str] = None,
        update_time_start: Optional[str] = None,
        update_time_end: Optional[str] = None,
        warehouse_name: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        预览待补偿候选列表：
        1. 针对海外仓模式 (YUANCANG / ZTO_AP)：利用覆盖索引高效捞取命中规则的单据，带出实际验货良品明细。
        2. 针对 MABANG 模式 (仅马帮退货订单直接退单/验货入库)：检索马帮退货订单及明细，支持退货状态、退回状态、时间维度与入库仓库。
        """
        try:
            # -----------------------------------------------------------------
            # 分支 A: MABANG_RETURN 来源 (仅马帮退货订单直接验货入库，不对比三方仓)
            # -----------------------------------------------------------------
            norm_sys = str(source_system or "").strip().upper()
            is_mb_return = (
                norm_sys == "MABANG_RETURN" or
                (norm_sys == "MABANG" and bool(return_order_status or return_goods_status or warehouse_name))
            )
            if is_mb_return:
                where_clauses = []
                params: Dict[str, Any] = {}

                # 1. 退货状态 (status: 1待处理 2已退款 3已重发 4已完成 5已作废)
                target_status = return_order_status
                if not target_status and order_status and str(order_status).strip() not in ("3", "4"):
                    target_status = str(order_status).strip()
                if target_status and str(target_status).strip():
                    raw_st = str(target_status).strip()
                    st_list = [s.strip() for s in re.split(r"[\s,，;；\n\r]+", raw_st) if s.strip()]
                    if len(st_list) == 1:
                        where_clauses.append("mro.status = :mro_status")
                        params["mro_status"] = st_list[0]
                    elif len(st_list) > 1:
                        where_clauses.append("mro.status IN :mro_statuses")
                        params["mro_statuses"] = tuple(st_list)

                # 2. 退回状态 (return_status: 0待退回 1退回中 2已退回 3包裹丢失)
                target_ret_status = return_goods_status
                if target_ret_status is None and return_status is not None and str(return_status).strip() not in ("60", ""):
                    target_ret_status = str(return_status).strip()
                if target_ret_status is not None and str(target_ret_status).strip():
                    raw_rst = str(target_ret_status).strip()
                    rst_list = [s.strip() for s in re.split(r"[\s,，;；\n\r]+", raw_rst) if s.strip()]
                    if len(rst_list) == 1:
                        where_clauses.append("mro.return_status = :mro_ret_status")
                        params["mro_ret_status"] = rst_list[0]
                    elif len(rst_list) > 1:
                        where_clauses.append("mro.return_status IN :mro_ret_statuses")
                        params["mro_ret_statuses"] = tuple(rst_list)

                # 3. 时间维度：更新时间 (update_time)
                eff_update_start = update_time_start or finish_time_start
                if eff_update_start and eff_update_start.strip():
                    clean_start = eff_update_start.strip()
                    if len(clean_start) == 10:
                        clean_start = f"{clean_start} 00:00:00"
                    where_clauses.append("mro.update_time >= :mro_update_start")
                    params["mro_update_start"] = clean_start

                eff_update_end = update_time_end or finish_time_end
                if eff_update_end and eff_update_end.strip():
                    clean_end = eff_update_end.strip()
                    if len(clean_end) == 10:
                        clean_end = f"{clean_end} 23:59:59"
                    where_clauses.append("mro.update_time <= :mro_update_end")
                    params["mro_update_end"] = clean_end

                # 4. 入库仓库 (warehouse_name)
                if warehouse_name and warehouse_name.strip():
                    wh_val = warehouse_name.strip()
                    where_clauses.append("""
                        EXISTS (
                            SELECT 1 FROM mabang_return_order_item mroi_wh
                            WHERE mroi_wh.refunds_order_id = mro.refunds_order_id
                              AND (mroi_wh.warehouse_name LIKE :mro_wh_name OR mroi_wh.warehouse_code LIKE :mro_wh_name)
                        )
                    """)
                    params["mro_wh_name"] = f"%{wh_val}%"

                # 5. 单号与店铺条件
                if platform_order_id and platform_order_id.strip():
                    raw_pids = platform_order_id.strip()
                    pid_list = [p.strip() for p in re.split(r"[\s,，;；\n\r]+", raw_pids) if p.strip()]
                    if len(pid_list) == 1:
                        where_clauses.append("mro.platform_order_id = :p_order_id")
                        params["p_order_id"] = pid_list[0]
                    elif len(pid_list) > 1:
                        where_clauses.append("mro.platform_order_id IN :p_order_ids")
                        params["p_order_ids"] = tuple(pid_list)

                if source_return_sn and source_return_sn.strip():
                    raw_sns = source_return_sn.strip()
                    sn_list = [s.strip() for s in re.split(r"[\s,，;；\n\r]+", raw_sns) if s.strip()]
                    if len(sn_list) == 1:
                        where_clauses.append("(mro.return_order_id = :ret_sn OR mro.refunds_order_id = :ret_sn)")
                        params["ret_sn"] = sn_list[0]
                    elif len(sn_list) > 1:
                        where_clauses.append("(mro.return_order_id IN :ret_sns OR mro.refunds_order_id IN :ret_sns)")
                        params["ret_sns"] = tuple(sn_list)

                if shop_name and shop_name.strip():
                    where_clauses.append("mro.shop_name LIKE :mro_shop_name")
                    params["mro_shop_name"] = f"%{shop_name.strip()}%"

                where_sql = " AND ".join(where_clauses) if where_clauses else "1=1"

                count_sql = f"""
                    SELECT count(*)
                    FROM mabang_return_order mro
                    WHERE {where_sql}
                """
                total_count = self.db.execute(text(count_sql), params).scalar() or 0

                offset = max(0, (page - 1) * page_size)
                params["offset"] = offset
                params["limit"] = page_size

                data_sql = f"""
                    SELECT 
                        mro.refunds_order_id,
                        mro.return_order_id,
                        mro.platform_order_id,
                        mro.sales_record_number,
                        mro.shop_name,
                        mro.status AS return_order_status,
                        mro.return_status AS return_goods_status,
                        mro.fba_flag,
                        mro.create_date,
                        mro.update_time,
                        mro.total_return_quantity,
                        mro.total_received_quantity,
                        rcr.id AS comp_record_id,
                        rcr.compensate_status,
                        rcr.mabang_refund_order_id,
                        rcr.inspection_status,
                        rcr.inspection_message,
                        rcr.inspection_time,
                        rcr.push_message,
                        rcr.updated_at AS comp_updated_at
                    FROM mabang_return_order mro
                    LEFT JOIN return_compensation_records rcr 
                        ON rcr.source_system IN ('MABANG_RETURN', 'MABANG')
                       AND (rcr.source_return_sn = mro.return_order_id OR rcr.source_return_sn = mro.refunds_order_id)
                       AND rcr.platform_order_id = mro.platform_order_id
                    WHERE {where_sql}
                    ORDER BY mro.update_time DESC
                    LIMIT :limit OFFSET :offset
                """
                rows = self.db.execute(text(data_sql), params).fetchall()

                refund_ids = [r.refunds_order_id for r in rows if r.refunds_order_id]
                check_details_map: Dict[str, List[Dict[str, Any]]] = {}
                if refund_ids:
                    cd_sql = text("""
                        SELECT refunds_order_id, return_order_id, stock_sku, stock_name,
                               warehouse_id, warehouse_name, warehouse_code,
                               quantity, quantity1
                        FROM mabang_return_order_item
                        WHERE refunds_order_id IN :rids
                    """)
                    cd_rows = self.db.execute(cd_sql, {"rids": tuple(refund_ids)}).fetchall()
                    for cr in cd_rows:
                        rid = cr.refunds_order_id
                        if rid not in check_details_map:
                            check_details_map[rid] = []
                        diff_qty = max(0, int(cr.quantity or 0) - int(cr.quantity1 or 0))
                        check_details_map[rid].append({
                            "customer_sku": cr.stock_sku,
                            "product_name": cr.stock_name,
                            "quantity": int(cr.quantity or 0),
                            "good_shelve_quantity": diff_qty if diff_qty > 0 else int(cr.quantity or 0),
                            "already_received_quantity": int(cr.quantity1 or 0),
                            "unqualified_shelve_quantity": 0,
                            "warehouse_name": cr.warehouse_name,
                            "warehouse_code": cr.warehouse_code
                        })

                STATUS_DESC_MAP = {
                    "1": "待处理",
                    "2": "已退款",
                    "3": "已重发",
                    "4": "已完成",
                    "5": "已作废"
                }
                RETURN_STATUS_DESC_MAP = {
                    "0": "待退回",
                    "1": "退回中",
                    "2": "已退回",
                    "3": "包裹丢失"
                }

                items = []
                for r in rows:
                    cd_list = check_details_map.get(r.refunds_order_id, [])
                    total_check_qty = sum(c.get("quantity", 0) for c in cd_list)
                    total_good_shelve_qty = sum(c.get("good_shelve_quantity", 0) for c in cd_list)
                    wh_names = list(set([c.get("warehouse_name") for c in cd_list if c.get("warehouse_name")]))
                    wh_codes = list(set([c.get("warehouse_code") for c in cd_list if c.get("warehouse_code")]))

                    items.append({
                        "platform_order_id": r.platform_order_id,
                        "erp_order_id": r.refunds_order_id,
                        "shop_name": r.shop_name,
                        "order_status": r.return_order_status,
                        "order_status_desc": STATUS_DESC_MAP.get(str(r.return_order_status), str(r.return_order_status)),
                        "is_returned": "1",
                        "is_refund": "1" if str(r.return_order_status) == "2" else "2",
                        "platform_order_status": "RETURN",
                        "is_forecast": "1",
                        "can_send": "1",
                        "create_date": r.create_date.strftime("%Y-%m-%d %H:%M:%S") if r.create_date else "",
                        "paid_time": "",
                        "express_time": "",
                        "shipping_warehouse": ", ".join(wh_names) if wh_names else "",
                        "my_logistics_name": "",
                        "my_logistics_channel_name": "",
                        "is_resend": "1" if str(r.return_order_status) == "3" else "0",
                        "orig_platform_order_id": r.platform_order_id,
                        "source_system": norm_sys if norm_sys in ("MABANG_RETURN", "MABANG") else "MABANG_RETURN",
                        "source_return_sn": r.return_order_id,
                        "return_status": r.return_goods_status,
                        "return_status_desc": RETURN_STATUS_DESC_MAP.get(str(r.return_goods_status), str(r.return_goods_status)),
                        "receive_warehouse_name": ", ".join(wh_names) if wh_names else "",
                        "receive_warehouse_code": ", ".join(wh_codes) if wh_codes else "",
                        "finish_time": r.update_time.strftime("%Y-%m-%d %H:%M:%S") if r.update_time else "",
                        "tracking_number": r.sales_record_number or "",
                        "compensate_status": r.compensate_status or "UNPROCESSED",
                        "mabang_refund_order_id": r.return_order_id,
                        "inspection_status": r.inspection_status or "UNINSPECTED",
                        "inspection_message": r.inspection_message or "",
                        "inspection_time": r.inspection_time.strftime("%Y-%m-%d %H:%M:%S") if r.inspection_time else "",
                        "push_message": r.push_message or "",
                        "comp_updated_at": r.comp_updated_at.strftime("%Y-%m-%d %H:%M:%S") if r.comp_updated_at else "",
                        "total_check_qty": total_check_qty,
                        "total_good_shelve_qty": total_good_shelve_qty,
                        "total_unqualified_shelve_qty": 0,
                        "check_details": cd_list
                    })

                return {
                    "success": True,
                    "total": total_count,
                    "page": page,
                    "page_size": page_size,
                    "items": items
                }

            # -----------------------------------------------------------------
            # 分支 B: MABANG_SALES 来源 (仅马帮销售订单直接推单，不对比三方仓)
            # -----------------------------------------------------------------
            is_mb_sales = (
                norm_sys == "MABANG_SALES" or
                (norm_sys == "MABANG" and not is_mb_return)
            )
            if is_mb_sales:
                where_clauses = []
                params: Dict[str, Any] = {}

                # 1. 销售订单状态 (order_status: 1待处理 2配货中 3已发货 4已作废 5暂不发货)
                if order_status and str(order_status).strip():
                    raw_st = str(order_status).strip()
                    st_list = [s.strip() for s in re.split(r"[\s,，;；\n\r]+", raw_st) if s.strip()]
                    if len(st_list) == 1:
                        where_clauses.append("mo.order_status = :mo_order_status")
                        params["mo_order_status"] = st_list[0]
                    elif len(st_list) > 1:
                        where_clauses.append("mo.order_status IN :mo_order_statuses")
                        params["mo_order_statuses"] = tuple(st_list)

                # 2. 是否退货 (is_returned: 1退货 2非退货 3退货完成)
                if is_returned and str(is_returned).strip():
                    where_clauses.append("mo.is_returned = :mo_is_returned")
                    params["mo_is_returned"] = str(is_returned).strip()

                # 3. 平台订单状态 (platform_order_status / platform_order_statuses)
                if platform_order_statuses and len(platform_order_statuses) > 0:
                    clean_statuses = [str(s).strip() for s in platform_order_statuses if str(s).strip()]
                    if len(clean_statuses) == 1:
                        where_clauses.append("mo.platform_order_status = :mo_plat_status")
                        params["mo_plat_status"] = clean_statuses[0]
                    elif len(clean_statuses) > 1:
                        where_clauses.append("mo.platform_order_status IN :mo_plat_statuses")
                        params["mo_plat_statuses"] = tuple(clean_statuses)
                elif platform_order_status and str(platform_order_status).strip():
                    where_clauses.append("mo.platform_order_status = :mo_plat_status")
                    params["mo_plat_status"] = str(platform_order_status).strip()

                # 4. 是否退款 (is_refund: 1已退款 2未退款)
                if is_refund and str(is_refund).strip():
                    where_clauses.append("mo.is_refund = :mo_is_refund")
                    params["mo_is_refund"] = str(is_refund).strip()

                # 5. 是否预报 (is_forecast: 1已预报 2预报失败 0未预报)
                if is_forecast and str(is_forecast).strip():
                    where_clauses.append("mo.is_forecast = :mo_is_forecast")
                    params["mo_is_forecast"] = str(is_forecast).strip()

                # 6. 是否重发 (is_resend: 1重发单 0非重发单)
                if is_resend and str(is_resend).strip():
                    where_clauses.append("mo.is_resend = :mo_is_resend")
                    params["mo_is_resend"] = str(is_resend).strip()

                # 7. 店铺名称模糊检索
                if shop_name and str(shop_name).strip():
                    where_clauses.append("mo.shop_name LIKE :mo_shop_name")
                    params["mo_shop_name"] = f"%{str(shop_name).strip()}%"

                # 8. 物流渠道名称
                if my_logistics_channel_names and len(my_logistics_channel_names) > 0:
                    clean_channels = [str(c).strip() for c in my_logistics_channel_names if str(c).strip()]
                    if len(clean_channels) == 1:
                        where_clauses.append("mo.my_logistics_channel_name = :mo_channel_name")
                        params["mo_channel_name"] = clean_channels[0]
                    elif len(clean_channels) > 1:
                        where_clauses.append("mo.my_logistics_channel_name IN :mo_channel_names")
                        params["mo_channel_names"] = tuple(clean_channels)
                elif my_logistics_channel_name and str(my_logistics_channel_name).strip():
                    where_clauses.append("mo.my_logistics_channel_name LIKE :mo_channel_name")
                    params["mo_channel_name"] = f"%{str(my_logistics_channel_name).strip()}%"

                # 9. 平台订单号检索 (支持多单号逗号/换行)
                if platform_order_id and str(platform_order_id).strip():
                    raw_pids = str(platform_order_id).strip()
                    pid_list = [p.strip() for p in re.split(r"[\s,，;；\n\r]+", raw_pids) if p.strip()]
                    if len(pid_list) == 1:
                        where_clauses.append("mo.platform_order_id = :mo_p_order_id")
                        params["mo_p_order_id"] = pid_list[0]
                    elif len(pid_list) > 1:
                        where_clauses.append("mo.platform_order_id IN :mo_p_order_ids")
                        params["mo_p_order_ids"] = tuple(pid_list)

                # 10. ERP订单号 / source_return_sn
                if source_return_sn and str(source_return_sn).strip():
                    raw_sns = str(source_return_sn).strip()
                    sn_list = [s.strip() for s in re.split(r"[\s,，;；\n\r]+", raw_sns) if s.strip()]
                    if len(sn_list) == 1:
                        where_clauses.append("(mo.erp_order_id = :mo_sn OR mo.platform_order_id = :mo_sn)")
                        params["mo_sn"] = sn_list[0]
                    elif len(sn_list) > 1:
                        where_clauses.append("(mo.erp_order_id IN :mo_sns OR mo.platform_order_id IN :mo_sns)")
                        params["mo_sns"] = tuple(sn_list)

                # 11. 时间维度 (销售发货时间 express_time 或 创建时间 create_date)
                eff_time_start = finish_time_start or update_time_start
                if eff_time_start and str(eff_time_start).strip():
                    clean_start = str(eff_time_start).strip()
                    if len(clean_start) == 10:
                        clean_start = f"{clean_start} 00:00:00"
                    where_clauses.append("COALESCE(mo.express_time, mo.create_date) >= :mo_time_start")
                    params["mo_time_start"] = clean_start

                eff_time_end = finish_time_end or update_time_end
                if eff_time_end and str(eff_time_end).strip():
                    clean_end = str(eff_time_end).strip()
                    if len(clean_end) == 10:
                        clean_end = f"{clean_end} 23:59:59"
                    where_clauses.append("COALESCE(mo.express_time, mo.create_date) <= :mo_time_end")
                    params["mo_time_end"] = clean_end

                where_sql = " AND ".join(where_clauses) if where_clauses else "1=1"

                count_sql = f"""
                    SELECT count(*)
                    FROM mabang_orders mo
                    WHERE {where_sql}
                """
                total_count = self.db.execute(text(count_sql), params).scalar() or 0

                offset = max(0, (page - 1) * page_size)
                params["offset"] = offset
                params["limit"] = page_size

                data_sql = f"""
                    SELECT 
                        mo.platform_order_id,
                        mo.erp_order_id,
                        mo.shop_name,
                        mo.order_status,
                        mo.is_returned,
                        mo.is_refund,
                        mo.platform_order_status,
                        mo.is_forecast,
                        mo.can_send,
                        mo.create_date,
                        mo.paid_time,
                        mo.express_time,
                        mo.shipping_warehouse,
                        mo.my_logistics_name,
                        mo.my_logistics_channel_name,
                        mo.is_resend,
                        rcr.id AS comp_record_id,
                        rcr.compensate_status,
                        rcr.mabang_refund_order_id,
                        rcr.inspection_status,
                        rcr.inspection_message,
                        rcr.inspection_time,
                        rcr.push_message,
                        rcr.updated_at AS comp_updated_at
                    FROM mabang_orders mo
                    LEFT JOIN return_compensation_records rcr 
                        ON rcr.source_system IN ('MABANG_SALES', 'MABANG')
                       AND rcr.platform_order_id = mo.platform_order_id
                    WHERE {where_sql}
                    ORDER BY COALESCE(mo.express_time, mo.create_date) DESC
                    LIMIT :limit OFFSET :offset
                """
                rows = self.db.execute(text(data_sql), params).fetchall()

                # 提取订单明细
                pids = [r.platform_order_id for r in rows if r.platform_order_id]
                order_items_map: Dict[str, List[Dict[str, Any]]] = {}
                if pids:
                    item_sql = text("""
                        SELECT platform_order_id, stock_sku, storage_sku, item_name, quantity
                        FROM mabang_order_item
                        WHERE platform_order_id IN :pids
                    """)
                    item_rows = self.db.execute(item_sql, {"pids": tuple(pids)}).fetchall()
                    for ir in item_rows:
                        pid = ir.platform_order_id
                        if pid not in order_items_map:
                            order_items_map[pid] = []
                        sku_code = str(ir.stock_sku or ir.storage_sku or "").strip()
                        order_items_map[pid].append({
                            "customer_sku": sku_code,
                            "product_name": ir.item_name,
                            "quantity": int(ir.quantity or 1),
                            "good_shelve_quantity": int(ir.quantity or 1),
                            "already_received_quantity": 0,
                            "unqualified_shelve_quantity": 0,
                            "warehouse_name": "",
                            "warehouse_code": ""
                        })

                MB_ORDER_STATUS_MAP = {
                    "1": "待处理",
                    "2": "配货中",
                    "3": "已发货",
                    "4": "已作废",
                    "5": "暂不发货"
                }

                items = []
                for r in rows:
                    cd_list = order_items_map.get(r.platform_order_id, [])
                    for c in cd_list:
                        c["warehouse_name"] = r.shipping_warehouse
                    total_qty = sum(c.get("quantity", 0) for c in cd_list)

                    items.append({
                        "platform_order_id": r.platform_order_id,
                        "erp_order_id": r.erp_order_id,
                        "shop_name": r.shop_name,
                        "order_status": r.order_status,
                        "order_status_desc": MB_ORDER_STATUS_MAP.get(str(r.order_status), str(r.order_status)),
                        "is_returned": r.is_returned,
                        "is_refund": r.is_refund,
                        "platform_order_status": r.platform_order_status,
                        "is_forecast": r.is_forecast,
                        "can_send": r.can_send,
                        "create_date": r.create_date.strftime("%Y-%m-%d %H:%M:%S") if r.create_date else "",
                        "paid_time": r.paid_time.strftime("%Y-%m-%d %H:%M:%S") if r.paid_time else "",
                        "express_time": r.express_time.strftime("%Y-%m-%d %H:%M:%S") if r.express_time else "",
                        "shipping_warehouse": r.shipping_warehouse,
                        "my_logistics_name": r.my_logistics_name,
                        "my_logistics_channel_name": r.my_logistics_channel_name,
                        "is_resend": r.is_resend,
                        "orig_platform_order_id": None,
                        "source_system": norm_sys if norm_sys in ("MABANG_SALES", "MABANG") else "MABANG_SALES",
                        "source_return_sn": r.erp_order_id or r.platform_order_id,
                        "return_status": None,
                        "return_status_desc": "直推(无三方仓退货单)",
                        "receive_warehouse_name": r.shipping_warehouse,
                        "receive_warehouse_code": "",
                        "finish_time": r.express_time.strftime("%Y-%m-%d %H:%M:%S") if r.express_time else (r.create_date.strftime("%Y-%m-%d %H:%M:%S") if r.create_date else ""),
                        "tracking_number": "",
                        "compensate_status": r.compensate_status or "UNPROCESSED",
                        "mabang_refund_order_id": r.mabang_refund_order_id,
                        "inspection_status": r.inspection_status or "UNINSPECTED",
                        "inspection_message": r.inspection_message or "",
                        "inspection_time": r.inspection_time.strftime("%Y-%m-%d %H:%M:%S") if r.inspection_time else "",
                        "push_message": r.push_message or "",
                        "comp_updated_at": r.comp_updated_at.strftime("%Y-%m-%d %H:%M:%S") if r.comp_updated_at else "",
                        "total_check_qty": total_qty,
                        "total_good_shelve_qty": total_qty,
                        "total_unqualified_shelve_qty": 0,
                        "check_details": cd_list
                    })

                return {
                    "success": True,
                    "total": total_count,
                    "page": page,
                    "page_size": page_size,
                    "items": items
                }

            # -----------------------------------------------------------------
            # 分支 C: 海外仓来源 (YUANCANG / ZTO_AP) 对齐马帮销售订单
            # -----------------------------------------------------------------
            # 构建查询条件
            is_zto = (str(source_system or "").strip().upper() == "ZTO_AP")
            tbl_prefix = "zro" if is_zto else "yro"
            time_field = "zro.inbound_time" if is_zto else "yro.finish_time"
            status_field = "zro.order_status" if is_zto else "yro.return_status"

            where_clauses = []
            params: Dict[str, Any] = {}

            if return_status is not None and str(return_status).strip() != "":
                where_clauses.append(f"{status_field} = :ret_status")
                params["ret_status"] = int(return_status)

            if finish_time_start and finish_time_start.strip():
                where_clauses.append(f"{time_field} >= :finish_start")
                params["finish_start"] = f"{finish_time_start.strip()} 00:00:00"

            if finish_time_end and finish_time_end.strip():
                where_clauses.append(f"{time_field} <= :finish_end")
                params["finish_end"] = f"{finish_time_end.strip()} 23:59:59"

            if order_status:
                where_clauses.append("mo.order_status = :ord_status")
                params["ord_status"] = str(order_status).strip()

            if is_returned is not None and str(is_returned).strip():
                where_clauses.append("mo.is_returned = :is_ret")
                params["is_ret"] = str(is_returned).strip()

            if is_resend is not None and str(is_resend).strip():
                where_clauses.append("mo.is_resend = :is_resend")
                params["is_resend"] = str(is_resend).strip()

            # 优先使用多选列表 platform_order_statuses
            if platform_order_statuses and len(platform_order_statuses) > 0:
                clean_statuses = [str(s).strip() for s in platform_order_statuses if str(s).strip()]
                if clean_statuses:
                    where_clauses.append("mo.platform_order_status IN :plat_statuses")
                    params["plat_statuses"] = tuple(clean_statuses)
            elif platform_order_status and platform_order_status.strip():
                # 兼容逗号分割或单值
                status_list = [s.strip() for s in platform_order_status.split(",") if s.strip()]
                if len(status_list) == 1:
                    where_clauses.append("mo.platform_order_status = :plat_status")
                    params["plat_status"] = status_list[0]
                elif len(status_list) > 1:
                    where_clauses.append("mo.platform_order_status IN :plat_statuses")
                    params["plat_statuses"] = tuple(status_list)

            if is_refund is not None and str(is_refund).strip():
                where_clauses.append("mo.is_refund = :is_rf")
                params["is_rf"] = str(is_refund).strip()

            if is_forecast is not None and str(is_forecast).strip():
                where_clauses.append("mo.is_forecast = :is_fc")
                params["is_fc"] = str(is_forecast).strip()

            # 店铺名称过滤 (双端过滤：退货单端裁剪 + 马帮端精确校验)
            if shop_name and str(shop_name).strip():
                where_clauses.append("mo.shop_name LIKE :mb_shop_name")
                where_clauses.append(f"({tbl_alias}.shop_name LIKE :wh_shop_name OR {tbl_alias}.shop_name IS NULL OR {tbl_alias}.shop_name = '')")
                params["mb_shop_name"] = f"%{str(shop_name).strip()}%"
                params["wh_shop_name"] = f"%{str(shop_name).strip()}%"

            # 物流渠道名称过滤 (支持多选列表或单值模糊/精确匹配)
            if my_logistics_channel_names and len(my_logistics_channel_names) > 0:
                clean_channels = [str(c).strip() for c in my_logistics_channel_names if str(c).strip()]
                if clean_channels:
                    where_clauses.append("mo.my_logistics_channel_name IN :logistics_channels")
                    params["logistics_channels"] = tuple(clean_channels)
            elif my_logistics_channel_name and my_logistics_channel_name.strip():
                raw_chn = my_logistics_channel_name.strip()
                chn_list = [c.strip() for c in re.split(r"[\s,，;；\n\r]+", raw_chn) if c.strip()]
                if len(chn_list) == 1:
                    where_clauses.append("mo.my_logistics_channel_name LIKE :logistics_channel")
                    params["logistics_channel"] = f"%{chn_list[0]}%"
                elif len(chn_list) > 1:
                    where_clauses.append("mo.my_logistics_channel_name IN :logistics_channels")
                    params["logistics_channels"] = tuple(chn_list)

            if platform_order_id and platform_order_id.strip():
                raw_pids = platform_order_id.strip()
                pid_list = [p.strip() for p in re.split(r"[\s,，;；\n\r]+", raw_pids) if p.strip()]
                if len(pid_list) == 1:
                    where_clauses.append("mo.platform_order_id = :p_order_id")
                    params["p_order_id"] = pid_list[0]
                elif len(pid_list) > 1:
                    where_clauses.append("mo.platform_order_id IN :p_order_ids")
                    params["p_order_ids"] = tuple(pid_list)

            if source_return_sn and source_return_sn.strip():
                raw_sns = source_return_sn.strip()
                sn_list = [s.strip() for s in re.split(r"[\s,，;；\n\r]+", raw_sns) if s.strip()]
                if is_zto:
                    if len(sn_list) == 1:
                        where_clauses.append("(zro.return_order_no = :ret_sn OR zro.external_return_no = :ret_sn)")
                        params["ret_sn"] = sn_list[0]
                    elif len(sn_list) > 1:
                        where_clauses.append("(zro.return_order_no IN :ret_sns OR zro.external_return_no IN :ret_sns)")
                        params["ret_sns"] = tuple(sn_list)
                else:
                    if len(sn_list) == 1:
                        where_clauses.append("yro.return_order_sn = :ret_sn")
                        params["ret_sn"] = sn_list[0]
                    elif len(sn_list) > 1:
                        where_clauses.append("yro.return_order_sn IN :ret_sns")
                        params["ret_sns"] = tuple(sn_list)

            # 重发单关联原单模式
            if is_zto:
                if resend_match_orig:
                    join_condition = "zro.platform_order_id = SUBSTRING_INDEX(mo.platform_order_id, '_', 1)"
                    where_clauses.append("mo.platform_order_id LIKE '%_%'")
                    where_clauses.append("mo.is_resend = '1'")
                else:
                    join_condition = "mo.platform_order_id = zro.platform_order_id"
            else:
                if resend_match_orig:
                    join_condition = "yro.platform_order_id = SUBSTRING_INDEX(mo.platform_order_id, '_', 1)"
                    where_clauses.append("mo.platform_order_id LIKE '%_%'")
                    where_clauses.append("mo.is_resend = '1'")
                else:
                    join_condition = "mo.platform_order_id = yro.platform_order_id"

            # 兼容空条件
            where_sql = " AND ".join(where_clauses) if where_clauses else "1=1"

            # 1. 统计总命中数
            if is_zto:
                count_sql = f"""
                    SELECT count(*)
                    FROM mabang_orders mo
                    INNER JOIN zto_return_orders zro ON {join_condition}
                    WHERE {where_sql}
                """
            else:
                count_sql = f"""
                    SELECT count(*)
                    FROM mabang_orders mo
                    INNER JOIN yuancang_return_orders yro ON {join_condition}
                    WHERE {where_sql}
                """
            total_count = self.db.execute(text(count_sql), params).scalar() or 0

            # 2. 捞取分页主键
            offset = max(0, (page - 1) * page_size)
            params["offset"] = offset
            params["limit"] = page_size

            if is_zto:
                data_sql = f"""
                    SELECT 
                        mo.platform_order_id,
                        mo.erp_order_id,
                        mo.shop_name,
                        mo.order_status,
                        mo.is_returned,
                        mo.is_refund,
                        mo.platform_order_status,
                        mo.is_forecast,
                        mo.is_resend,
                        mo.can_send,
                        mo.create_date,
                        mo.paid_time,
                        mo.express_time,
                        mo.shipping_warehouse,
                        mo.my_logistics_name,
                        mo.my_logistics_channel_name,
                        COALESCE(NULLIF(zro.original_sale_order_no, ''), zro.platform_order_id) AS orig_platform_order_id,
                        zro.return_order_no AS return_order_sn,
                        zro.order_status AS return_status,
                        zro.order_status_desc AS return_status_desc,
                        zro.receive_warehouse_name,
                        zro.receive_warehouse_code,
                        zro.inbound_time AS finish_time,
                        zro.external_return_no AS tracking_number,
                        rcr.id AS comp_record_id,
                        rcr.compensate_status,
                        rcr.mabang_refund_order_id,
                        rcr.inspection_status,
                        rcr.inspection_message,
                        rcr.inspection_time,
                        rcr.push_message,
                        rcr.updated_at AS comp_updated_at
                    FROM mabang_orders mo
                    INNER JOIN zto_return_orders zro ON {join_condition}
                    LEFT JOIN return_compensation_records rcr 
                        ON rcr.source_system = 'ZTO_AP' 
                       AND rcr.source_return_sn = zro.return_order_no 
                       AND rcr.platform_order_id = mo.platform_order_id
                    WHERE {where_sql}
                    ORDER BY zro.inbound_time DESC
                    LIMIT :limit OFFSET :offset
                """
            else:
                data_sql = f"""
                    SELECT 
                        mo.platform_order_id,
                        mo.erp_order_id,
                        mo.shop_name,
                        mo.order_status,
                        mo.is_returned,
                        mo.is_refund,
                        mo.platform_order_status,
                        mo.is_forecast,
                        mo.is_resend,
                        mo.can_send,
                        mo.create_date,
                        mo.paid_time,
                        mo.express_time,
                        mo.shipping_warehouse,
                        mo.my_logistics_name,
                        mo.my_logistics_channel_name,
                        yro.platform_order_id AS orig_platform_order_id,
                        yro.return_order_sn,
                        yro.return_status,
                        yro.return_status_desc,
                        yro.receive_warehouse_name,
                        yro.receive_warehouse_code,
                        yro.finish_time,
                        yro.tracking_number,
                        rcr.id AS comp_record_id,
                        rcr.compensate_status,
                        rcr.mabang_refund_order_id,
                        rcr.inspection_status,
                        rcr.inspection_message,
                        rcr.inspection_time,
                        rcr.push_message,
                        rcr.updated_at AS comp_updated_at
                    FROM mabang_orders mo
                    INNER JOIN yuancang_return_orders yro ON {join_condition}
                    LEFT JOIN return_compensation_records rcr 
                        ON rcr.source_system = 'YUANCANG' 
                       AND rcr.source_return_sn = yro.return_order_sn 
                       AND rcr.platform_order_id = mo.platform_order_id
                    WHERE {where_sql}
                    ORDER BY yro.finish_time DESC
                    LIMIT :limit OFFSET :offset
                """
            rows = self.db.execute(text(data_sql), params).fetchall()

            # 3. 批量查询验货良品明细
            return_sns = [r.return_order_sn for r in rows if r.return_order_sn]
            check_details_map: Dict[str, List[Dict[str, Any]]] = {}
            if return_sns:
                if is_zto:
                    cd_sql = text("""
                        SELECT return_order_no, customer_sku, product_name, 
                               plan_quantity, actual_quantity, diff_quantity
                        FROM zto_return_order_items
                        WHERE return_order_no IN :sns
                    """)
                    cd_rows = self.db.execute(cd_sql, {"sns": tuple(return_sns)}).fetchall()
                    for cr in cd_rows:
                        sn = cr.return_order_no
                        if sn not in check_details_map:
                            check_details_map[sn] = []
                        check_details_map[sn].append({
                            "customer_sku": cr.customer_sku,
                            "product_name": cr.product_name,
                            "quantity": cr.plan_quantity,
                            "good_shelve_quantity": cr.actual_quantity,
                            "unqualified_shelve_quantity": 0
                        })
                else:
                    cd_sql = text("""
                        SELECT return_order_sn, customer_sku, product_name, 
                               quantity, abnormal_quantity, good_shelve_quantity, unqualified_shelve_quantity
                        FROM yuancang_return_order_check_details
                        WHERE return_order_sn IN :sns
                    """)
                    cd_rows = self.db.execute(cd_sql, {"sns": tuple(return_sns)}).fetchall()
                    for cr in cd_rows:
                        sn = cr.return_order_sn
                        if sn not in check_details_map:
                            check_details_map[sn] = []
                        check_details_map[sn].append({
                            "customer_sku": cr.customer_sku,
                            "product_name": cr.product_name,
                            "quantity": cr.quantity,
                            "good_shelve_quantity": cr.good_shelve_quantity,
                            "unqualified_shelve_quantity": cr.unqualified_shelve_quantity
                        })

            items = []
            for r in rows:
                cd_list = check_details_map.get(r.return_order_sn, [])
                # 计算该退货单在海外仓实际验货明细中的验货总数量、良品总件数与不良品总件数
                total_check_qty = sum(c.get("quantity", 0) for c in cd_list)
                total_good_shelve_qty = sum(c.get("good_shelve_quantity", 0) for c in cd_list)
                total_unqualified_shelve_qty = sum(c.get("unqualified_shelve_quantity", 0) for c in cd_list)

                items.append({
                    "platform_order_id": r.platform_order_id,
                    "erp_order_id": r.erp_order_id,
                    "shop_name": r.shop_name,
                    "order_status": r.order_status,
                    "is_returned": r.is_returned,
                    "is_refund": r.is_refund,
                    "platform_order_status": r.platform_order_status,
                    "is_forecast": r.is_forecast,
                    "can_send": r.can_send,
                    "create_date": r.create_date.strftime("%Y-%m-%d %H:%M:%S") if r.create_date else "",
                    "paid_time": r.paid_time.strftime("%Y-%m-%d %H:%M:%S") if r.paid_time else "",
                    "express_time": r.express_time.strftime("%Y-%m-%d %H:%M:%S") if r.express_time else "",
                    "shipping_warehouse": r.shipping_warehouse,
                    "my_logistics_name": r.my_logistics_name,
                    "my_logistics_channel_name": r.my_logistics_channel_name,
                    "is_resend": r.is_resend,
                    "orig_platform_order_id": getattr(r, "orig_platform_order_id", None),
                    "source_system": source_system,
                    "source_return_sn": r.return_order_sn,
                    "return_status": r.return_status,
                    "return_status_desc": r.return_status_desc,
                    "receive_warehouse_name": r.receive_warehouse_name,
                    "receive_warehouse_code": r.receive_warehouse_code,
                    "finish_time": r.finish_time.strftime("%Y-%m-%d %H:%M:%S") if r.finish_time else "",
                    "tracking_number": r.tracking_number,
                    "compensate_status": r.compensate_status or "UNPROCESSED",
                    "mabang_refund_order_id": r.mabang_refund_order_id,
                    "inspection_status": r.inspection_status or "UNINSPECTED",
                    "inspection_message": r.inspection_message or "",
                    "inspection_time": r.inspection_time.strftime("%Y-%m-%d %H:%M:%S") if r.inspection_time else "",
                    "push_message": r.push_message,
                    "comp_updated_at": r.comp_updated_at.strftime("%Y-%m-%d %H:%M:%S") if r.comp_updated_at else "",
                    "total_check_qty": total_check_qty,
                    "total_good_shelve_qty": total_good_shelve_qty,
                    "total_unqualified_shelve_qty": total_unqualified_shelve_qty,
                    "check_details": cd_list
                })

            return {
                "success": True,
                "total": total_count,
                "page": page,
                "page_size": page_size,
                "items": items
            }

        except Exception as e:
            logger.exception("Failed to preview compensation candidates")
            return {"success": False, "message": f"查询待补偿候选列表失败: {str(e)}", "items": [], "total": 0}

    def compensate_single_order(
        self,
        platform_order_id: str,
        source_return_sn: str,
        source_system: str = "YUANCANG",
        trigger_mode: str = "manual",
        force_retry: bool = False,
        rule_code: Optional[str] = None,
        policy: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """
        补偿执行单笔单据：
        支持根据补偿策略 (compensation_policy) 解析取数来源 (良品数/验货总数等) 及推送控制参数 (is_sku_storage, is_clear_zero, return_type_category, business_type)，
        并调用马帮开放平台 order-do-return-order 接口创建退货单。
        兼容 MABANG_SALES 来源自动转入纯马帮销售订单直推模式。
        """
        norm_sys = str(source_system or "").strip().upper()
        if norm_sys == "MABANG_SALES":
            return self.compensate_mabang_order_direct(
                platform_order_id=platform_order_id,
                rule_code=rule_code or "RULE_MABANG_SALES_DIRECT_RETURN",
                trigger_mode=trigger_mode,
                force_retry=force_retry,
                policy=policy,
                source_system="MABANG_SALES"
            )

        adapter = AdapterFactory.get_adapter("MABANG")
        if not hasattr(adapter, "create_return_order"):
            return {"success": False, "message": "马帮适配器未提供 create_return_order 接口"}

        # 若未显式传入 policy 且指定了 rule_code，则从数据库加载该规则的策略
        active_rule_code = rule_code or self.DEFAULT_RULE_CODE
        pol = policy or {}
        if not pol and active_rule_code:
            try:
                rule_obj = self.db.query(ReturnCompensationRule).filter(
                    ReturnCompensationRule.rule_code == active_rule_code
                ).first()
                if rule_obj and rule_obj.compensation_policy:
                    pol = json.loads(rule_obj.compensation_policy) if isinstance(rule_obj.compensation_policy, str) else rule_obj.compensation_policy
            except Exception as e:
                logger.warning(f"Failed to load compensation_policy for rule {active_rule_code}: {e}")

        # 1. 查找是否存在已成功的补偿记录 (保证幂等)
        rec = self.db.query(ReturnCompensationRecord).filter(
            ReturnCompensationRecord.source_system == source_system,
            ReturnCompensationRecord.source_return_sn == source_return_sn,
            ReturnCompensationRecord.platform_order_id == platform_order_id
        ).first()

        if rec and rec.compensate_status == "SUCCESS" and not force_retry:
            return {
                "success": True,
                "message": f"该单据已补偿成功，马帮退货单号: {rec.mabang_refund_order_id}",
                "mabang_refund_order_id": rec.mabang_refund_order_id,
                "status": "ALREADY_COMPENSATED"
            }

        if not rec:
            rec = ReturnCompensationRecord(
                rule_code=active_rule_code,
                source_system=source_system,
                source_return_sn=source_return_sn,
                platform_order_id=platform_order_id,
                compensate_status="PENDING",
                trigger_mode=trigger_mode
            )
            self.db.add(rec)
            self.db.flush()
        else:
            rec.rule_code = active_rule_code
            rec.trigger_mode = trigger_mode

        # 2. 查询马帮销售订单校验规则状态
        m_order = self.db.query(MabangOrder).filter(MabangOrder.platform_order_id == platform_order_id).first()
        if not m_order:
            rec.compensate_status = "FAILED"
            rec.push_message = "在本地马帮销售订单库中未找到对应的平台订单"
            self.db.commit()
            return {"success": False, "message": rec.push_message}

        rec.mabang_order_id = m_order.erp_order_id
        cond_snapshot = {
            "order_status": m_order.order_status,
            "is_returned": m_order.is_returned,
            "platform_order_status": m_order.platform_order_status,
            "is_forecast": m_order.is_forecast,
            "can_send": m_order.can_send
        }
        rec.check_conditions_snapshot = json.dumps(cond_snapshot, ensure_ascii=False)

        # 3. 提取海外仓验货明细 (根据策略 quantity_source 决定是良品上架数量还是验货总数量)
        qty_source = pol.get("quantity_source", "good_shelve_quantity")
        skulist: List[Dict[str, Any]] = []
        if source_system == "YUANCANG":
            check_details = self.db.query(YuancangReturnOrderCheckDetail).filter(
                YuancangReturnOrderCheckDetail.return_order_sn == source_return_sn
            ).all()

            sku_qty_map: Dict[str, int] = {}
            for cd in check_details:
                if qty_source == "check_quantity" or qty_source == "quantity":
                    target_qty = int(cd.quantity if cd.quantity is not None else (cd.good_shelve_quantity or cd.shift_num or 0))
                elif qty_source == "good_shelve_or_checked":
                    good_q = int(cd.good_shelve_quantity if cd.good_shelve_quantity is not None else (cd.shift_num or 0))
                    target_qty = good_q if good_q > 0 else int(cd.quantity or 0)
                else:
                    # 默认: good_shelve_quantity
                    target_qty = int(cd.good_shelve_quantity if cd.good_shelve_quantity is not None else (cd.shift_num or 0))

                sku_code = str(cd.customer_sku or "").strip()
                if target_qty > 0 and sku_code:
                    sku_qty_map[sku_code] = sku_qty_map.get(sku_code, 0) + target_qty

            for sku, qty in sku_qty_map.items():
                skulist.append({
                    "stockSku": sku,
                    "quantity": str(qty)
                })

            if not skulist:
                # 记录为可推单数量为0，不符合补偿条件
                rec.compensate_status = "SKIPPED"
                rec.push_message = f"海外仓退货单[{source_return_sn}]提取推单SKU数量为0 (取数来源:{qty_source})，无需入库补偿"
                self.db.commit()
                return {"success": False, "message": rec.push_message, "skipped": True}

        elif source_system == "ZTO_AP":
            zto_items = self.db.query(ZtoReturnOrderItem).filter(
                ZtoReturnOrderItem.return_order_no == source_return_sn
            ).all()

            sku_qty_map: Dict[str, int] = {}
            for it in zto_items:
                if qty_source == "check_quantity" or qty_source == "quantity":
                    target_qty = int(it.plan_quantity or 0)
                elif qty_source == "good_shelve_or_checked":
                    good_q = int(it.actual_quantity or 0)
                    target_qty = good_q if good_q > 0 else int(it.plan_quantity or 0)
                else:
                    # 默认: good_shelve_quantity
                    target_qty = int(it.actual_quantity or 0)

                sku_code = str(it.customer_sku or "").strip()
                if target_qty > 0 and sku_code:
                    sku_qty_map[sku_code] = sku_qty_map.get(sku_code, 0) + target_qty

            for sku, qty in sku_qty_map.items():
                skulist.append({
                    "stockSku": sku,
                    "quantity": str(qty)
                })

            if not skulist:
                rec.compensate_status = "SKIPPED"
                rec.push_message = f"中通海外仓退货单[{source_return_sn}]提取推单SKU数量为0 (取数来源:{qty_source})，无需入库补偿"
                self.db.commit()
                return {"success": False, "message": rec.push_message, "skipped": True}

        rec.sku_details_snapshot = json.dumps(skulist, ensure_ascii=False)

        # 4. 解析策略参数并调用马帮开放平台 order-do-return-order 创建退货单
        is_sku_storage = int(pol.get("is_sku_storage", 1))
        is_clear_zero = int(pol.get("is_clear_zero", 1))
        return_type_category = int(pol.get("return_type_category", 2))
        business_type = int(pol.get("business_type", 1))
        remark_str = pol.get("remark") or f"退货补偿引擎自动创建(海外仓验货入库): 来源[{source_system}] 退货单[{source_return_sn}]"

        try:
            res = adapter.create_return_order(
                platform_order_ids=[platform_order_id],
                skulist=skulist,
                register_type=1,          # 1: 订单编号
                return_type_category=return_type_category,   # 2: 买家退包
                business_type=business_type,          # 1: 普通退货
                remark=remark_str,
                return_tracknumber="",
                is_sku_storage=is_sku_storage,
                is_clear_zero=is_clear_zero,
                source=None
            )

            rec.retry_count = (rec.retry_count or 0) + 1

            code = res.get("code")
            msg = res.get("message") or res.get("msg") or ""
            data = res.get("data") or {}

            # 马帮 code == 200 或 "200" 成功
            if str(code) == "200":
                refund_id = ""
                if isinstance(data, dict):
                    succ_msg = data.get("successMessage")
                    if isinstance(succ_msg, list) and succ_msg and isinstance(succ_msg[0], dict):
                        refund_id = str(succ_msg[0].get("refundsOrderId") or succ_msg[0].get("returnOrderId") or "")
                    if not refund_id:
                        refund_id = str(data.get("refunds_orderId") or data.get("refundOrderId") or data.get("returnOrderId") or data.get("id") or "")
                elif isinstance(data, list) and len(data) > 0:
                    refund_id = str(data[0].get("refunds_orderId") or data[0].get("refundOrderId") or data[0].get("returnOrderId") or "")

                rec.compensate_status = "SUCCESS"
                rec.mabang_refund_order_id = refund_id or "SUCCESS_NO_ID"
                rec.push_message = f"创建退货单成功: {msg}"
                self.db.commit()

                # 回写海外仓退货单表的补偿标记（兼容历史字段）
                if source_system == "YUANCANG":
                    self.db.execute(
                        text("""
                            UPDATE yuancang_return_orders 
                            SET compensate_mabang_status = 1,
                                compensate_mabang_msg = :cmsg
                            WHERE return_order_sn = :sn
                        """),
                        {"cmsg": f"补偿成功: 马帮退货单号 {rec.mabang_refund_order_id}", "sn": source_return_sn}
                    )
                    self.db.commit()
                elif source_system == "ZTO_AP":
                    self.db.execute(
                        text("""
                            UPDATE zto_return_orders 
                            SET compensate_mabang_status = 1,
                                compensate_mabang_msg = :cmsg
                            WHERE return_order_no = :sn
                        """),
                        {"cmsg": f"补偿成功: 马帮退货单号 {rec.mabang_refund_order_id}", "sn": source_return_sn}
                    )
                    self.db.commit()

                return {
                    "success": True,
                    "message": "马帮退货单创建成功",
                    "mabang_refund_order_id": rec.mabang_refund_order_id,
                    "skulist": skulist
                }
            else:
                rec.compensate_status = "FAILED"
                rec.push_message = f"马帮接口返回失败(code={code}): {msg}"
                self.db.commit()
                return {"success": False, "message": rec.push_message}

        except Exception as e:
            logger.exception("Error calling mabang create_return_order")
            rec.compensate_status = "FAILED"
            rec.push_message = f"请求异常: {str(e)}"
            rec.retry_count = (rec.retry_count or 0) + 1
            self.db.commit()
            return {"success": False, "message": rec.push_message}

    def batch_compensate(
        self,
        orders: List[Dict[str, str]],
        trigger_mode: str = "manual",
        rule_code: Optional[str] = None,
        policy: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """
        批量执行补偿：
        :param orders: [{"platform_order_id": "...", "source_return_sn": "...", "source_system": "YUANCANG"}]
        """
        success_count = 0
        failed_count = 0
        skipped_count = 0
        results = []

        for item in orders:
            p_order_id = item.get("platform_order_id")
            ret_sn = item.get("source_return_sn")
            src_sys = item.get("source_system") or "YUANCANG"
            item_rule_code = item.get("rule_code") or rule_code
            item_policy = item.get("policy") or policy

            if not p_order_id or not ret_sn:
                continue

            res = self.compensate_single_order(
                platform_order_id=p_order_id,
                source_return_sn=ret_sn,
                source_system=src_sys,
                trigger_mode=trigger_mode,
                rule_code=item_rule_code,
                policy=item_policy
            )

            if res.get("success"):
                success_count += 1
            elif res.get("skipped"):
                skipped_count += 1
            else:
                failed_count += 1

            results.append({
                "platform_order_id": p_order_id,
                "source_return_sn": ret_sn,
                "res": res
            })

        return {
            "success": True,
            "total": len(orders),
            "success_count": success_count,
            "failed_count": failed_count,
            "skipped_count": skipped_count,
            "results": results
        }

    def compensate_mabang_order_direct(
        self,
        platform_order_id: str,
        rule_code: str = "RULE_MABANG_DIRECT_CREATE_RETURN",
        trigger_mode: str = "manual",
        force_retry: bool = False,
        policy: Optional[Dict[str, Any]] = None,
        source_system: str = "MABANG_SALES"
    ) -> Dict[str, Any]:
        """
        基于纯马帮销售订单直接创建退货单（无需匹配三方海外仓退货单）：
        1. 根据 platform_order_id 查询本地销售订单及明细 (MabangOrder + MabangOrderItem)；
        2. 幂等排重：检查 ReturnCompensationRecord 中是否已存在对该 platform_order_id 的成功建单记录；
        3. 自动根据订单明细中的商品 SKU (stockSku / storageSku) 和数量构造 skulist；
        4. 调用马帮开放平台 order-do-return-order 创建退货单；
        5. 写入履约审计流水 (source_system="MABANG_SALES" 或兼容 "MABANG", source_return_sn=erp_order_id 或 platform_order_id) 与更新订单退货状态。
        """
        adapter = AdapterFactory.get_adapter("MABANG")
        if not hasattr(adapter, "create_return_order"):
            return {"success": False, "message": "马帮适配器未提供 create_return_order 接口"}

        actual_sys = source_system or "MABANG_SALES"
        m_order = self.db.query(MabangOrder).filter(MabangOrder.platform_order_id == platform_order_id).first()
        if not m_order:
            return {"success": False, "message": f"本地未找到平台订单号 [{platform_order_id}] 对应的马帮销售订单"}

        source_return_sn = str(m_order.erp_order_id or platform_order_id)

        # 1. 幂等校验 (兼容历史 MABANG 与 MABANG_SALES)
        rec = self.db.query(ReturnCompensationRecord).filter(
            ReturnCompensationRecord.source_system.in_([actual_sys, "MABANG", "MABANG_SALES"]),
            ReturnCompensationRecord.platform_order_id == platform_order_id
        ).first()

        if rec and rec.compensate_status == "SUCCESS" and not force_retry:
            return {
                "success": True,
                "message": f"该马帮订单已创建退货单，退货单号: {rec.mabang_refund_order_id}",
                "mabang_refund_order_id": rec.mabang_refund_order_id,
                "status": "ALREADY_COMPENSATED"
            }

        if not rec:
            rec = ReturnCompensationRecord(
                rule_code=rule_code,
                source_system=actual_sys,
                source_return_sn=source_return_sn,
                platform_order_id=platform_order_id,
                mabang_order_id=m_order.erp_order_id,
                compensate_status="PENDING",
                trigger_mode=trigger_mode
            )
            self.db.add(rec)
            self.db.flush()
        else:
            rec.rule_code = rule_code
            rec.source_system = actual_sys
            rec.trigger_mode = trigger_mode

        cond_snapshot = {
            "order_status": m_order.order_status,
            "is_returned": m_order.is_returned,
            "platform_order_status": m_order.platform_order_status,
            "is_forecast": m_order.is_forecast,
            "can_send": m_order.can_send,
            "shop_name": m_order.shop_name
        }
        rec.check_conditions_snapshot = json.dumps(cond_snapshot, ensure_ascii=False)

        # 2. 提取马帮订单明细商品
        items = self.db.query(MabangOrderItem).filter(MabangOrderItem.platform_order_id == platform_order_id).all()
        sku_qty_map: Dict[str, int] = {}
        for it in items:
            sku_code = str(it.stock_sku or it.storage_sku or "").strip()
            qty = int(it.quantity or 1)
            if sku_code and qty > 0:
                sku_qty_map[sku_code] = sku_qty_map.get(sku_code, 0) + qty

        if not sku_qty_map:
            rec.compensate_status = "SKIPPED"
            rec.push_message = f"马帮订单[{platform_order_id}]未找到有效商品SKU明细，跳过创建"
            self.db.commit()
            return {"success": False, "message": rec.push_message, "skipped": True}

        skulist = [{"stockSku": sku, "quantity": str(q)} for sku, q in sku_qty_map.items()]
        rec.sku_details_snapshot = json.dumps(skulist, ensure_ascii=False)

        # 3. 解析策略参数
        pol = policy or {}
        is_sku_storage = int(pol.get("is_sku_storage", 1))
        is_clear_zero = int(pol.get("is_clear_zero", 1))
        return_type_category = int(pol.get("return_type_category", 2))
        business_type = int(pol.get("business_type", 1))
        remark_str = pol.get("remark") or f"马帮销售订单直接创建退货单(无需三方仓单): {platform_order_id}"

        # 4. 调用接口
        try:
            res = adapter.create_return_order(
                platform_order_ids=[platform_order_id],
                skulist=skulist,
                register_type=1,
                return_type_category=return_type_category,
                business_type=business_type,
                remark=remark_str,
                is_sku_storage=is_sku_storage,
                is_clear_zero=is_clear_zero
            )
            code = res.get("code")
            msg = res.get("message") or res.get("msg") or ""
            data = res.get("data") or {}

            if str(code) == "200":
                rec.compensate_status = "SUCCESS"
                rec.push_message = f"创建退货单成功: {msg or 'OK'}"
                refund_id = None
                if isinstance(data, dict):
                    # 检查 successMessage 或 returnOrderId / refundsOrderId
                    succ_msg = data.get("successMessage")
                    if isinstance(succ_msg, list) and succ_msg and isinstance(succ_msg[0], dict):
                        refund_id = succ_msg[0].get("refundsOrderId") or succ_msg[0].get("returnOrderId")
                    if not refund_id:
                        refund_id = data.get("returnOrderId") or data.get("refundsOrderId") or data.get("orderId")
                elif isinstance(data, list) and data:
                    refund_id = data[0].get("returnOrderId") if isinstance(data[0], dict) else str(data[0])
                
                rec.mabang_refund_order_id = str(refund_id or "")
                
                # 更新本地马帮销售订单的退货标记
                m_order.is_returned = "1"
                self.db.commit()

                return {
                    "success": True,
                    "message": "马帮退货单创建成功",
                    "mabang_refund_order_id": rec.mabang_refund_order_id,
                    "skulist": skulist
                }
            else:
                rec.compensate_status = "FAILED"
                rec.push_message = f"马帮接口返回失败(code={code}): {msg}"
                self.db.commit()
                return {"success": False, "message": rec.push_message}

        except Exception as e:
            logger.exception(f"Error direct creating return order for {platform_order_id}: {e}")
            rec.compensate_status = "FAILED"
            rec.push_message = f"请求异常: {str(e)}"
            rec.retry_count = (rec.retry_count or 0) + 1
            self.db.commit()
            return {"success": False, "message": rec.push_message}

    def batch_compensate_mabang_orders_direct(
        self,
        platform_order_ids: List[str],
        rule_code: str = "RULE_MABANG_DIRECT_CREATE_RETURN",
        trigger_mode: str = "manual",
        force_retry: bool = False,
        policy: Optional[Dict[str, Any]] = None,
        source_system: str = "MABANG_SALES"
    ) -> Dict[str, Any]:
        """
        批量对马帮销售订单直接创建退货单
        """
        success_count = 0
        failed_count = 0
        skipped_count = 0
        results = []

        for p_id in platform_order_ids:
            if not p_id or not p_id.strip():
                continue
            res = self.compensate_mabang_order_direct(
                platform_order_id=p_id.strip(),
                rule_code=rule_code,
                trigger_mode=trigger_mode,
                force_retry=force_retry,
                policy=policy,
                source_system=source_system
            )
            if res.get("success"):
                success_count += 1
            elif res.get("skipped"):
                skipped_count += 1
            else:
                failed_count += 1

            results.append({
                "platform_order_id": p_id.strip(),
                "res": res
            })

        return {
            "success": True,
            "total": len(platform_order_ids),
            "success_count": success_count,
            "failed_count": failed_count,
            "skipped_count": skipped_count,
            "results": results
        }

    def get_rejects_warehouse_name(self, platform_order_id: str, stock_sku: str) -> Optional[str]:
        """
        根据马帮销售订单明细中的发货仓库，反查仓库主档获取对应的不良品仓库名称
        链路:
          1. 查询 mabang_order_items 中该订单 SKU 对应的 stock_warehouse_id / stock_warehouse_name
          2. 从 mabang_warehouse_master 表中读取该发货仓的 rejects_warehouse_id
          3. 根据 rejects_warehouse_id 反查主档得到不良品仓库的 name
          4. 兜底策略: 若主档未配置 ID，则匹配 '不良品仓(发货仓名称)' 或 '不良品仓-发货仓名称'
        """
        try:
            # 1. 查询订单明细
            item = self.db.execute(text("""
                SELECT stock_warehouse_id, stock_warehouse_name 
                FROM mabang_order_items 
                WHERE platform_order_id = :pid AND stock_sku = :sku
                LIMIT 1
            """), {"pid": platform_order_id, "sku": stock_sku}).first()
            
            # 兼容重发单 (带 _ 后缀)
            if not item and "_" in platform_order_id:
                orig_pid = platform_order_id.split("_")[0]
                item = self.db.execute(text("""
                    SELECT stock_warehouse_id, stock_warehouse_name 
                    FROM mabang_order_items 
                    WHERE platform_order_id = :pid AND stock_sku = :sku
                    LIMIT 1
                """), {"pid": orig_pid, "sku": stock_sku}).first()

            wh_id = item.stock_warehouse_id if item else None
            wh_name = item.stock_warehouse_name if item else None

            # 2. 如果明细中缺少仓库信息，尝试查询订单主表
            if not wh_id:
                mo = self.db.execute(text("""
                    SELECT shipping_warehouse_id, shipping_warehouse 
                    FROM mabang_orders 
                    WHERE platform_order_id = :pid
                    LIMIT 1
                """), {"pid": platform_order_id}).first()
                if mo:
                    wh_id = mo.shipping_warehouse_id
                    wh_name = mo.shipping_warehouse

            if not wh_id and not wh_name:
                return None

            # 3. 查仓库主档获取不良品仓 ID
            wm = None
            if wh_id:
                wm = self.db.execute(text("""
                    SELECT warehouse_id, name, rejects_warehouse_id, raw_data 
                    FROM mabang_warehouse_master 
                    WHERE warehouse_id = :wid
                    LIMIT 1
                """), {"wid": str(wh_id)}).first()

            if not wm and wh_name:
                wm = self.db.execute(text("""
                    SELECT warehouse_id, name, rejects_warehouse_id, raw_data 
                    FROM mabang_warehouse_master 
                    WHERE name = :wname
                    LIMIT 1
                """), {"wname": str(wh_name)}).first()

            rej_id = None
            if wm:
                raw_d = json.loads(wm.raw_data or "{}")
                rej_id = wm.rejects_warehouse_id or raw_d.get("rejects_warehouseId") or raw_d.get("rejectsWarehouseId")

            if rej_id and str(rej_id) not in ("0", "", "None"):
                rej_wm = self.db.execute(text("""
                    SELECT name FROM mabang_warehouse_master WHERE warehouse_id = :wid LIMIT 1
                """), {"wid": str(rej_id)}).first()
                if rej_wm and rej_wm.name:
                    return str(rej_wm.name).strip()

            # 4. 模糊名称兜底
            if wh_name:
                fallback_wm = self.db.execute(text("""
                    SELECT name FROM mabang_warehouse_master 
                    WHERE name = :n1 OR name = :n2
                    LIMIT 1
                """), {"n1": f"不良品仓({wh_name})", "n2": f"不良品仓-{wh_name}"}).first()
                if fallback_wm and fallback_wm.name:
                    return str(fallback_wm.name).strip()

        except Exception as e:
            logger.warning(f"Failed to resolve rejects warehouse for {platform_order_id} sku {stock_sku}: {e}")

        return None

    def inspection_warehouse_single_order(
        self,
        platform_order_id: str,
        source_return_sn: str,
        source_system: str = "YUANCANG"
    ) -> Dict[str, Any]:
        """
        单笔退货单向马帮ERP确认验货入库 (order-inspection-warehouse):
        - 良品数量 (good_shelve_quantity): 保持原逻辑 (默认订单发货仓)
        - 不良品数量 (unqualified_shelve_quantity): 根据发货仓反查对应不良品仓，赋值到 stockWarehouse 推送入库
        - 线上差额核验防重复入库，支持多 SKU / 混合品质分别精准推送
        """
        adapter = AdapterFactory.get_adapter("MABANG")
        if not hasattr(adapter, "inspection_warehouse"):
            return {"success": False, "message": "马帮适配器未提供 inspection_warehouse 接口"}

        # 1. 提取海外仓验货明细 (分别统计良品与不良品)
        good_sku_qty_map: Dict[str, int] = {}
        unqualified_sku_qty_map: Dict[str, int] = {}
        sku_warehouse_map: Dict[str, str] = {}
        norm_sys = str(source_system or "").strip().upper()
        if source_system == "YUANCANG":
            check_details = self.db.query(YuancangReturnOrderCheckDetail).filter(
                YuancangReturnOrderCheckDetail.return_order_sn == source_return_sn
            ).all()

            for cd in check_details:
                sku_code = str(cd.customer_sku or "").strip()
                if not sku_code:
                    continue
                good_qty = int(cd.good_shelve_quantity if cd.good_shelve_quantity is not None else (cd.shift_num or 0))
                unqualified_qty = int(cd.unqualified_shelve_quantity or 0)
                if good_qty > 0:
                    good_sku_qty_map[sku_code] = good_sku_qty_map.get(sku_code, 0) + good_qty
                if unqualified_qty > 0:
                    unqualified_sku_qty_map[sku_code] = unqualified_sku_qty_map.get(sku_code, 0) + unqualified_qty

        elif source_system == "ZTO_AP":
            zto_items = self.db.query(ZtoReturnOrderItem).filter(
                ZtoReturnOrderItem.return_order_no == source_return_sn
            ).all()

            for it in zto_items:
                sku_code = str(it.customer_sku or "").strip()
                if not sku_code:
                    continue
                good_qty = int(it.actual_quantity or 0)
                if good_qty > 0:
                    good_sku_qty_map[sku_code] = good_sku_qty_map.get(sku_code, 0) + good_qty

        elif norm_sys in ("MABANG", "MABANG_RETURN"):
            from models.entities import MabangReturnOrderItem
            mro_items = self.db.query(MabangReturnOrderItem).filter(
                (MabangReturnOrderItem.return_order_id == source_return_sn) |
                (MabangReturnOrderItem.refunds_order_id == source_return_sn)
            ).all()

            for it in mro_items:
                sku_code = str(it.stock_sku or "").strip()
                if not sku_code:
                    continue
                diff = max(0, int(it.quantity or 0) - int(it.quantity1 or 0))
                if diff > 0:
                    good_sku_qty_map[sku_code] = good_sku_qty_map.get(sku_code, 0) + diff
                    if it.warehouse_name:
                        sku_warehouse_map[sku_code] = str(it.warehouse_name).strip()

        if not good_sku_qty_map and not unqualified_sku_qty_map:
            return {
                "success": False,
                "message": f"退货单[{source_return_sn}]待入库数量为0，无需或无法执行验货入库",
                "skipped": True
            }

        # 2. 查询马帮线上退货单实时已入库数量与明细结构
        online_already_qty_map: Dict[str, int] = {}
        try:
            online_ret = adapter.query_return_order_list(platform_order_ids=[platform_order_id])
            online_orders = online_ret.get("data", {}).get("data", [])
            if online_orders:
                online_items = online_orders[0].get("item", [])
                for it in online_items:
                    s_sku = str(it.get("stockSku") or "").strip()
                    q1 = int(it.get("quantity1") or 0)
                    if s_sku:
                        online_already_qty_map[s_sku] = online_already_qty_map.get(s_sku, 0) + q1
        except Exception as query_err:
            logger.warning(f"Failed to pre-query online return order for {platform_order_id}: {query_err}")

        # 3. 组装待入库 returns payload (单订单多商品聚合推送)
        # 马帮 order-inspection-warehouse 标准契约:
        # {
        #     "returns": [
        #         {
        #             "platformOrderId": "订单编号",
        #             "stocks": [
        #                 {
        #                     "stockSku": "库存sku",
        #                     "quantity1": 数量,
        #                     "status": 2,
        #                     "stockWarehouse": "仓库名称"
        #                 }
        #             ]
        #         }
        #     ]
        # }
        order_stocks = []
        
        # 3.1 良品入库项 (默认发货仓或指定入库仓)
        for sku, total_good_qty in good_sku_qty_map.items():
            if norm_sys in ("MABANG", "MABANG_RETURN"):
                diff_qty = total_good_qty
            else:
                already_in = online_already_qty_map.get(sku, 0)
                diff_qty = total_good_qty - already_in
            if diff_qty > 0:
                stock_item = {
                    "stockSku": sku,
                    "quantity1": int(diff_qty),
                    "status": 2
                }
                if norm_sys in ("MABANG", "MABANG_RETURN") and sku in sku_warehouse_map and sku_warehouse_map[sku]:
                    stock_item["stockWarehouse"] = sku_warehouse_map[sku]
                order_stocks.append(stock_item)

        # 3.2 不良品入库项 (统一作为验货入库 status=2 归入不良品仓库 stockWarehouse + quantity1)
        for sku, total_unq_qty in unqualified_sku_qty_map.items():
            if total_unq_qty <= 0:
                continue
            if norm_sys not in ("MABANG", "MABANG_RETURN"):
                already_in = online_already_qty_map.get(sku, 0)
                exp_good = good_sku_qty_map.get(sku, 0)
                already_for_unq = max(0, already_in - exp_good)
                diff_unq = total_unq_qty - already_for_unq
            else:
                diff_unq = total_unq_qty

            if diff_unq > 0:
                rej_wh_name = self.get_rejects_warehouse_name(platform_order_id, sku)
                stock_item = {
                    "stockSku": sku,
                    "quantity1": int(diff_unq),
                    "status": 2
                }
                if rej_wh_name:
                    stock_item["stockWarehouse"] = rej_wh_name
                order_stocks.append(stock_item)

        returns_payload = []
        if order_stocks:
            order_payload = {
                "platformOrderId": platform_order_id,
                "stocks": order_stocks
            }
            if source_return_sn and str(source_return_sn).strip().startswith("THD"):
                order_payload["returnOrderId"] = str(source_return_sn).strip()
            returns_payload.append(order_payload)

        # 构造快照信息 (记录良品与不良品)
        snapshot_items = []
        for sku, g_qty in good_sku_qty_map.items():
            snapshot_items.append({"stockSku": sku, "type": "good", "quantity": g_qty, "warehouse": "DEFAULT"})
        for sku, u_qty in unqualified_sku_qty_map.items():
            rej_wh = self.get_rejects_warehouse_name(platform_order_id, sku) or "DEFAULT_REJECTS"
            snapshot_items.append({"stockSku": sku, "type": "unqualified", "quantity": u_qty, "warehouse": rej_wh})
        sku_snapshot_json = json.dumps(snapshot_items, ensure_ascii=False)

        # 如果无待推送项 (且线上早已入库完成)
        if not returns_payload and online_already_qty_map:
            self._record_inspection_audit(
                platform_order_id=platform_order_id,
                source_return_sn=source_return_sn,
                source_system=source_system,
                status="SUCCESS",
                message="马帮退货单验货入库成功: success (线上核验已全部入库完成)",
                sku_snapshot=sku_snapshot_json
            )
            return {
                "success": True,
                "message": "马帮退货单验货入库成功: success (线上核验已全部入库完成)",
                "platform_order_id": platform_order_id,
                "source_return_sn": source_return_sn
            }

        # 4. 调用接口推送差额 SKU (含不良品仓)
        try:
            res = adapter.inspection_warehouse(returns_payload)
            code = res.get("code")
            msg = res.get("message") or res.get("msg") or ""
            data = res.get("data")

            if str(code) == "200":
                s_cnt = 0
                f_cnt = 0
                fail_reasons = []
                if isinstance(data, dict):
                    s_cnt = int(data.get("successCount") or 0)
                    f_cnt = int(data.get("failCount") or 0)
                    not_found = data.get("notFoundPlatformOrderIds") or []
                    if not_found and isinstance(not_found, list):
                        fail_reasons = [f"{nf.get('stockSku', '')}: {nf.get('reason', '')}" for nf in not_found if isinstance(nf, dict)]

                total_expected_skus = len(order_stocks)
                
                # 再次核验马帮线上退货单实时状态进行最终校验
                all_fulfilled = False
                try:
                    online_ret = adapter.query_return_order_list(platform_order_ids=[platform_order_id])
                    online_orders = online_ret.get("data", {}).get("data", [])
                    if online_orders:
                        online_items = online_orders[0].get("item", [])
                        online_sku_map = {}
                        for it in online_items:
                            s_sku = str(it.get("stockSku") or "").strip()
                            q1 = int(it.get("quantity1") or 0)
                            if s_sku:
                                online_sku_map[s_sku] = online_sku_map.get(s_sku, 0) + q1
                        
                        all_fulfilled = True
                        for exp_sku, exp_good in good_sku_qty_map.items():
                            exp_unq = unqualified_sku_qty_map.get(exp_sku, 0)
                            if online_sku_map.get(exp_sku, 0) < (exp_good + exp_unq):
                                all_fulfilled = False
                                break
                        if all_fulfilled:
                            for unq_sku, unq_qty in unqualified_sku_qty_map.items():
                                if unq_sku not in good_sku_qty_map:
                                    if online_sku_map.get(unq_sku, 0) < unq_qty:
                                        all_fulfilled = False
                                        break

                        # 同步刷新本地退货单明细的已入库数量
                        try:
                            from models.entities import MabangReturnOrder, MabangReturnOrderItem
                            local_mb_order = self.db.query(MabangReturnOrder).filter(
                                MabangReturnOrder.platform_order_id == platform_order_id
                            ).first()
                            if local_mb_order:
                                tot_rec = 0
                                local_items = self.db.query(MabangReturnOrderItem).filter(
                                    MabangReturnOrderItem.refunds_order_id == local_mb_order.refunds_order_id
                                ).all()
                                for itm in local_items:
                                    s_k = str(itm.stock_sku or "").strip()
                                    if s_k in online_sku_map:
                                        itm.quantity1 = online_sku_map[s_k]
                                    tot_rec += int(itm.quantity1 or 0)
                                local_mb_order.total_received_quantity = tot_rec
                                self.db.commit()
                        except Exception as update_local_err:
                            logger.warning(f"Failed to sync updated quantity1 to local return order: {update_local_err}")
                except Exception as check_err:
                    logger.warning(f"Failed to double-check online return order for {platform_order_id}: {check_err}")

                # 只有线上全部SKU均已达到良品/不良品入库时打上 SUCCESS
                if all_fulfilled or (f_cnt == 0 and len(fail_reasons) == 0 and s_cnt >= total_expected_skus):
                    self._record_inspection_audit(
                        platform_order_id=platform_order_id,
                        source_return_sn=source_return_sn,
                        source_system=source_system,
                        status="SUCCESS",
                        message=f"马帮退货单验货入库成功: {msg or 'OK'} (已全部验货入库完成)",
                        sku_snapshot=sku_snapshot_json
                    )
                    return {
                        "success": True,
                        "message": f"马帮退货单验货入库成功: {msg or 'OK'} (已全部验货入库完成)",
                        "data": data,
                        "platform_order_id": platform_order_id,
                        "source_return_sn": source_return_sn
                    }
                else:
                    fail_summary = "; ".join(fail_reasons) if fail_reasons else f"预期入库{total_expected_skus}项, 实际成功{s_cnt}个, 失败{f_cnt}个"
                    fail_msg = f"马帮验货入库存在未入库SKU: {fail_summary}"
                    self._record_inspection_audit(
                        platform_order_id=platform_order_id,
                        source_return_sn=source_return_sn,
                        source_system=source_system,
                        status="FAILED",
                        message=fail_msg,
                        sku_snapshot=sku_snapshot_json
                    )
                    return {
                        "success": False,
                        "message": fail_msg,
                        "data": data
                    }
            else:
                fail_msg = f"马帮验货入库接口返回失败(code={code}): {msg}"
                self._record_inspection_audit(
                    platform_order_id=platform_order_id,
                    source_return_sn=source_return_sn,
                    source_system=source_system,
                    status="FAILED",
                    message=fail_msg,
                    sku_snapshot=sku_snapshot_json
                )
                return {
                    "success": False,
                    "message": fail_msg,
                    "data": data
                }
        except Exception as e:
            logger.exception("Error calling mabang inspection_warehouse")
            err_msg = f"验货入库请求异常: {str(e)}"
            self._record_inspection_audit(
                platform_order_id=platform_order_id,
                source_return_sn=source_return_sn,
                source_system=source_system,
                status="FAILED",
                message=err_msg
            )
            return {"success": False, "message": err_msg}

    def _record_inspection_audit(
        self,
        platform_order_id: str,
        source_return_sn: str,
        source_system: str,
        status: str,
        message: str,
        sku_snapshot: Optional[str] = None
    ):
        """记录或更新验货入库审计流水"""
        try:
            norm_sys = str(source_system or "").strip().upper()
            if norm_sys in ("MABANG", "MABANG_RETURN"):
                sys_filters = ["MABANG", "MABANG_RETURN"]
            elif norm_sys in ("MABANG_SALES",):
                sys_filters = ["MABANG_SALES", "MABANG"]
            else:
                sys_filters = [source_system]

            rcr = self.db.query(ReturnCompensationRecord).filter(
                ReturnCompensationRecord.source_system.in_(sys_filters),
                ReturnCompensationRecord.source_return_sn == source_return_sn,
                ReturnCompensationRecord.platform_order_id == platform_order_id
            ).first()

            now = datetime.now()
            if not rcr:
                rcr = ReturnCompensationRecord(
                    rule_code="RULE_INSPECTION_WAREHOUSE",
                    source_system=source_system,
                    source_return_sn=source_return_sn,
                    platform_order_id=platform_order_id,
                    compensate_status="UNPROCESSED",
                    inspection_status=status,
                    inspection_message=message[:1000] if message else None,
                    inspection_time=now,
                    sku_details_snapshot=sku_snapshot,
                    trigger_mode="auto"
                )
                self.db.add(rcr)
            else:
                rcr.inspection_status = status
                rcr.inspection_message = message[:1000] if message else None
                rcr.inspection_time = now
                if sku_snapshot and not rcr.sku_details_snapshot:
                    rcr.sku_details_snapshot = sku_snapshot

            self.db.commit()
        except Exception as e:
            self.db.rollback()
            logger.exception(f"Failed to record inspection audit for {platform_order_id}: {e}")


    def batch_inspection_warehouse(
        self,
        orders: List[Dict[str, str]]
    ) -> Dict[str, Any]:
        """
        批量向马帮ERP确认验货入库
        """
        success_count = 0
        failed_count = 0
        skipped_count = 0
        results = []

        for item in orders:
            p_order_id = item.get("platform_order_id")
            ret_sn = item.get("source_return_sn")
            src_sys = item.get("source_system") or "YUANCANG"

            if not p_order_id or not ret_sn:
                continue

            res = self.inspection_warehouse_single_order(
                platform_order_id=p_order_id,
                source_return_sn=ret_sn,
                source_system=src_sys
            )

            if res.get("success"):
                success_count += 1
            elif res.get("skipped"):
                skipped_count += 1
            else:
                failed_count += 1

            results.append({
                "platform_order_id": p_order_id,
                "source_return_sn": ret_sn,
                "res": res
            })

        return {
            "success": True,
            "total": len(orders),
            "success_count": success_count,
            "failed_count": failed_count,
            "skipped_count": skipped_count,
            "results": results
        }

    def run_auto_scheduled_compensation(self, days_back: int = 15, rule_type: str = "CREATE_RETURN") -> Dict[str, Any]:
        """
        定时任务自动化巡检驱动补偿 (规则引擎驱动版本)：
        1. 查出 return_compensation_rules 表中所有已启用 (is_active=1) 且匹配指定业务类型 (rule_type) 的规则 (按优先级降序)；
        2. 对每个启用的规则，根据其配置的海外仓源系统、马帮订单过滤条件、海外仓过滤条件动态匹配候选单；
        3. 幂等排重后逐条执行推单补偿(CREATE_RETURN)或验货入库(INSPECTION_WAREHOUSE)，并将执行结果汇聚返回。
        """
        from models.entities import ReturnCompensationRule
        q = self.db.query(ReturnCompensationRule).filter(
            ReturnCompensationRule.is_active == 1
        )
        if rule_type:
            q = q.filter(ReturnCompensationRule.rule_type == rule_type)

        rules = q.order_by(ReturnCompensationRule.priority.desc()).all()

        if not rules:
            if rule_type == "CREATE_RETURN":
                logger.info("No active CREATE_RETURN rules found in DB. Falling back to default hardcoded rule.")
                return self._run_default_scheduled_compensation(days_back=days_back)
            else:
                logger.info(f"No active rules found for rule_type: {rule_type}")
                return {
                    "success": True,
                    "rule_type": rule_type,
                    "rule_count": 0,
                    "total_candidates": 0,
                    "total_success": 0,
                    "total_failed": 0,
                    "total_skipped": 0,
                    "rule_reports": []
                }

        overall_results = {
            "success": True,
            "rule_type": rule_type,
            "rule_count": len(rules),
            "total_candidates": 0,
            "total_success": 0,
            "total_failed": 0,
            "total_skipped": 0,
            "rule_reports": []
        }

        try:
            # 采用 READ COMMITTED 避免巡检大查询与销售订单增量同步 DML 发生间隙锁 (Next-Key Lock) 争用
            self.db.execute(text("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED;"))
            self.db.execute(text("SET SESSION innodb_lock_wait_timeout = 5;"))
        except Exception as ex:
            logger.warning(f"设置巡检会话隔离级别/锁超时失败: {ex}")

        for rule in rules:
            r_code = rule.rule_code
            r_name = rule.rule_name
            r_type = rule.rule_type or "CREATE_RETURN"
            src_sys = rule.source_system or "YUANCANG"
            rule_days = rule.days_back if rule.days_back and rule.days_back > 0 else days_back
            cutoff_date = datetime.now() - timedelta(days=rule_days)
            logger.info(f"Executing rule [{r_code} - {r_name}] (type={r_type}, source={src_sys}, days_back={rule_days})")

            # 解析规则条件
            mb_conds = {}
            if rule.mabang_conditions:
                try:
                    mb_conds = json.loads(rule.mabang_conditions) if isinstance(rule.mabang_conditions, str) else rule.mabang_conditions
                except Exception as e:
                    logger.error(f"Error parsing mabang_conditions for rule {r_code}: {e}")

            wh_conds = {}
            if rule.warehouse_conditions:
                try:
                    wh_conds = json.loads(rule.warehouse_conditions) if isinstance(rule.warehouse_conditions, str) else rule.warehouse_conditions
                except Exception as e:
                    logger.error(f"Error parsing warehouse_conditions for rule {r_code}: {e}")

            pol_cfg = {}
            if rule.compensation_policy:
                try:
                    pol_cfg = json.loads(rule.compensation_policy) if isinstance(rule.compensation_policy, str) else rule.compensation_policy
                except Exception as e:
                    logger.error(f"Error parsing compensation_policy for rule {r_code}: {e}")

            rule_res = {
                "rule_code": r_code,
                "rule_name": r_name,
                "rule_type": r_type,
                "candidates_count": 0,
                "success_count": 0,
                "failed_count": 0,
                "skipped_count": 0
            }

            norm_src = str(src_sys or "").strip().upper()
            is_branch_1 = (
                (norm_src in ("MABANG_RETURN", "MABANG") and r_type == "INSPECTION_WAREHOUSE") or
                (norm_src == "MABANG" and bool(wh_conds.get("return_order_status") or wh_conds.get("return_goods_status") or wh_conds.get("warehouse_name")))
            )

            # ----------------------------------------------------
            # 分支 1: MABANG_RETURN 来源且业务类型为 确认验货入库 (直接对马帮退货单执行验货入库)
            # ----------------------------------------------------
            if is_branch_1:
                where_clauses = [
                    "(rcr.inspection_status IS NULL OR rcr.inspection_status != 'SUCCESS')"
                ]
                params: Dict[str, Any] = {}

                # 1. 退货状态 (status)
                r_st = wh_conds.get("return_order_status") or mb_conds.get("return_order_status") or mb_conds.get("order_status")
                if r_st and str(r_st).strip():
                    raw_st = str(r_st).strip()
                    st_list = [s.strip() for s in re.split(r"[\s,，;；\n\r]+", raw_st) if s.strip()]
                    if len(st_list) == 1:
                        where_clauses.append("mro.status = :mro_status")
                        params["mro_status"] = st_list[0]
                    elif len(st_list) > 1:
                        where_clauses.append("mro.status IN :mro_statuses")
                        params["mro_statuses"] = tuple(st_list)

                # 2. 退回状态 (return_status)
                r_goods_st = wh_conds.get("return_goods_status") or mb_conds.get("return_goods_status") or wh_conds.get("return_status")
                if r_goods_st is not None and str(r_goods_st).strip() != "":
                    raw_rst = str(r_goods_st).strip()
                    rst_list = [s.strip() for s in re.split(r"[\s,，;；\n\r]+", raw_rst) if s.strip()]
                    if len(rst_list) == 1:
                        where_clauses.append("mro.return_status = :mro_ret_status")
                        params["mro_ret_status"] = rst_list[0]
                    elif len(rst_list) > 1:
                        where_clauses.append("mro.return_status IN :mro_ret_statuses")
                        params["mro_ret_statuses"] = tuple(rst_list)

                # 3. 时间维度 (update_time)
                up_start = wh_conds.get("update_time_start") or mb_conds.get("update_time_start") or wh_conds.get("finish_time_start")
                if up_start and str(up_start).strip():
                    clean_start = str(up_start).strip()
                    if len(clean_start) == 10:
                        clean_start = f"{clean_start} 00:00:00"
                    where_clauses.append("mro.update_time >= :mro_up_start")
                    params["mro_up_start"] = clean_start
                else:
                    where_clauses.append("mro.update_time >= :mro_up_start")
                    params["mro_up_start"] = cutoff_date

                up_end = wh_conds.get("update_time_end") or mb_conds.get("update_time_end") or wh_conds.get("finish_time_end")
                if up_end and str(up_end).strip():
                    clean_end = str(up_end).strip()
                    if len(clean_end) == 10:
                        clean_end = f"{clean_end} 23:59:59"
                    where_clauses.append("mro.update_time <= :mro_up_end")
                    params["mro_up_end"] = clean_end

                # 4. 入库仓库 (warehouse_name)
                wh_name = wh_conds.get("warehouse_name") or mb_conds.get("warehouse_name")
                if wh_name and str(wh_name).strip():
                    where_clauses.append("""
                        EXISTS (
                            SELECT 1 FROM mabang_return_order_item mroi_wh
                            WHERE mroi_wh.refunds_order_id = mro.refunds_order_id
                              AND mroi_wh.warehouse_name LIKE :mro_wh_name
                        )
                    """)
                    params["mro_wh_name"] = f"%{str(wh_name).strip()}%"

                where_sql = " AND ".join(where_clauses)
                sql = f"""
                    SELECT mro.platform_order_id, mro.return_order_id
                    FROM mabang_return_order mro
                    LEFT JOIN return_compensation_records rcr 
                        ON rcr.source_system IN ('MABANG_RETURN', 'MABANG')
                       AND (rcr.source_return_sn = mro.return_order_id OR rcr.source_return_sn = mro.refunds_order_id)
                       AND rcr.platform_order_id = mro.platform_order_id
                    WHERE {where_sql}
                    ORDER BY mro.id DESC
                    LIMIT 300
                """
                candidates = self.db.execute(text(sql), params).fetchall()
                logger.info(f"Rule [{r_code} - {r_name}] (Mabang Return Inspection) found {len(candidates)} candidates")

                rule_res["candidates_count"] = len(candidates)
                for cand in candidates:
                    insp_res = self.inspection_warehouse_single_order(
                        platform_order_id=cand.platform_order_id,
                        source_return_sn=cand.return_order_id,
                        source_system=src_sys if src_sys in ("MABANG_RETURN", "MABANG") else "MABANG_RETURN"
                    )
                    if insp_res.get("success"):
                        rule_res["success_count"] += 1
                    elif insp_res.get("skipped"):
                        rule_res["skipped_count"] += 1
                    else:
                        rule_res["failed_count"] += 1

            # ----------------------------------------------------
            # 分支 2: 纯马帮销售订单直推退货单 (MABANG_SALES / MABANG，无需匹配三方海外仓退货单)
            # ----------------------------------------------------
            elif norm_src in ("MABANG_SALES", "MABANG") or r_type == "MABANG_DIRECT_CREATE_RETURN" or (not wh_conds and norm_src == "NONE"):
                where_clauses = [
                    "mo.create_date >= :cutoff",
                    "rcr.id IS NULL"  # 排除已成功创建退货单的单据
                ]
                params: Dict[str, Any] = {"cutoff": cutoff_date}

                if "order_status" in mb_conds and mb_conds["order_status"]:
                    where_clauses.append("mo.order_status = :mb_order_status")
                    params["mb_order_status"] = str(mb_conds["order_status"])
                if "is_returned" in mb_conds and mb_conds["is_returned"]:
                    where_clauses.append("mo.is_returned = :mb_is_returned")
                    params["mb_is_returned"] = str(mb_conds["is_returned"])
                if "platform_order_status" in mb_conds and mb_conds["platform_order_status"]:
                    where_clauses.append("mo.platform_order_status = :mb_plat_status")
                    params["mb_plat_status"] = str(mb_conds["platform_order_status"])
                if "is_refund" in mb_conds and mb_conds["is_refund"]:
                    where_clauses.append("mo.is_refund = :mb_is_refund")
                    params["mb_is_refund"] = str(mb_conds["is_refund"])
                if "is_forecast" in mb_conds and mb_conds["is_forecast"]:
                    where_clauses.append("mo.is_forecast = :mb_forecast")
                    params["mb_forecast"] = str(mb_conds["is_forecast"])
                if "can_send" in mb_conds and mb_conds["can_send"]:
                    where_clauses.append("mo.can_send = :mb_can_send")
                    params["mb_can_send"] = str(mb_conds["can_send"])
                if "is_resend" in mb_conds and mb_conds["is_resend"]:
                    where_clauses.append("mo.is_resend = :mb_is_resend")
                    params["mb_is_resend"] = str(mb_conds["is_resend"])
                if "shop_name" in mb_conds and mb_conds["shop_name"]:
                    where_clauses.append("mo.shop_name LIKE :mb_shop_name")
                    params["mb_shop_name"] = f"%{mb_conds['shop_name']}%"
                if "my_logistics_channel_name" in mb_conds and mb_conds["my_logistics_channel_name"]:
                    chn_val = mb_conds["my_logistics_channel_name"]
                    if isinstance(chn_val, list) and chn_val:
                        where_clauses.append("mo.my_logistics_channel_name IN :mb_logistics_channels")
                        params["mb_logistics_channels"] = tuple(chn_val)
                    elif isinstance(chn_val, str) and chn_val.strip():
                        where_clauses.append("mo.my_logistics_channel_name LIKE :mb_logistics_channel")
                        params["mb_logistics_channel"] = f"%{chn_val.strip()}%"

                where_sql = " AND ".join(where_clauses)
                sql = f"""
                    SELECT mo.platform_order_id
                    FROM mabang_orders mo
                    LEFT JOIN return_compensation_records rcr 
                        ON rcr.platform_order_id = mo.platform_order_id
                       AND rcr.source_system IN ('MABANG_SALES', 'MABANG')
                       AND rcr.compensate_status = 'SUCCESS'
                    WHERE {where_sql}
                    ORDER BY mo.id DESC
                    LIMIT 300
                """
                candidates = self.db.execute(text(sql), params).fetchall()
                logger.info(f"Rule [{r_code} - {r_name}] (Mabang Direct) found {len(candidates)} candidates")

                p_ids = [c.platform_order_id for c in candidates if c.platform_order_id]
                rule_res["candidates_count"] = len(p_ids)

                if p_ids:
                    batch_res = self.batch_compensate_mabang_orders_direct(
                        platform_order_ids=p_ids,
                        rule_code=r_code,
                        trigger_mode="auto",
                        policy=pol_cfg,
                        source_system=src_sys if src_sys in ("MABANG_SALES", "MABANG") else "MABANG_SALES"
                    )
                    rule_res["success_count"] = batch_res.get("success_count", 0)
                    rule_res["failed_count"] = batch_res.get("failed_count", 0)
                    rule_res["skipped_count"] = batch_res.get("skipped_count", 0)

            # ----------------------------------------------------
            # 分支 3: 基于海外仓退货单对齐 (YUANCANG / ZTO_AP / ALL)
            # ----------------------------------------------------
            else:
                target_systems = []
                if src_sys == "ALL":
                    target_systems = ["YUANCANG", "ZTO_AP"]
                elif src_sys in ("YUANCANG", "ZTO_AP"):
                    target_systems = [src_sys]
                else:
                    target_systems = [src_sys]

                orders_to_process = []
                is_resend_match = bool(mb_conds.get("resend_match_orig", False))

                for curr_sys in target_systems:
                    is_zto_cur = (curr_sys == "ZTO_AP")
                    tbl_name = "zto_return_orders" if is_zto_cur else "yuancang_return_orders"
                    tbl_alias = "zro" if is_zto_cur else "yro"
                    sn_field = f"{tbl_alias}.return_order_no" if is_zto_cur else f"{tbl_alias}.return_order_sn"
                    time_field = f"{tbl_alias}.inbound_time" if is_zto_cur else f"{tbl_alias}.finish_time"
                    status_col = f"{tbl_alias}.order_status" if is_zto_cur else f"{tbl_alias}.return_status"
                    match_col = f"{tbl_alias}.platform_order_id"

                    where_clauses = [
                        f"{time_field} >= :cutoff"
                    ]
                    params: Dict[str, Any] = {"cutoff": cutoff_date}

                    if r_type == "INSPECTION_WAREHOUSE":
                        where_clauses.append("(rcr.inspection_status IS NULL OR rcr.inspection_status != 'SUCCESS')")
                    else:
                        where_clauses.append("rcr.id IS NULL")

                    # 海外仓条件
                    if "return_status" in wh_conds and wh_conds["return_status"]:
                        where_clauses.append(f"{status_col} = :wh_ret_status")
                        params["wh_ret_status"] = int(wh_conds["return_status"])
                    else:
                        where_clauses.append(f"{status_col} = 60")

                    # 马帮条件
                    if "order_status" in mb_conds and mb_conds["order_status"]:
                        where_clauses.append("mo.order_status = :mb_order_status")
                        params["mb_order_status"] = str(mb_conds["order_status"])
                    if "is_returned" in mb_conds and mb_conds["is_returned"]:
                        where_clauses.append("mo.is_returned = :mb_is_returned")
                        params["mb_is_returned"] = str(mb_conds["is_returned"])
                    if "platform_order_status" in mb_conds and mb_conds["platform_order_status"]:
                        where_clauses.append("mo.platform_order_status = :mb_plat_status")
                        params["mb_plat_status"] = str(mb_conds["platform_order_status"])
                    if "is_refund" in mb_conds and mb_conds["is_refund"]:
                        where_clauses.append("mo.is_refund = :mb_is_refund")
                        params["mb_is_refund"] = str(mb_conds["is_refund"])
                    if "is_forecast" in mb_conds and mb_conds["is_forecast"]:
                        where_clauses.append("mo.is_forecast = :mb_forecast")
                        params["mb_forecast"] = str(mb_conds["is_forecast"])
                    if "can_send" in mb_conds and mb_conds["can_send"]:
                        where_clauses.append("mo.can_send = :mb_can_send")
                        params["mb_can_send"] = str(mb_conds["can_send"])
                    if "is_resend" in mb_conds and mb_conds["is_resend"]:
                        where_clauses.append("mo.is_resend = :mb_is_resend")
                        params["mb_is_resend"] = str(mb_conds["is_resend"])
                    if "shop_name" in mb_conds and mb_conds["shop_name"]:
                        where_clauses.append("mo.shop_name LIKE :mb_shop_name")
                        where_clauses.append(f"({tbl_alias}.shop_name LIKE :wh_shop_name OR {tbl_alias}.shop_name IS NULL OR {tbl_alias}.shop_name = '')")
                        params["mb_shop_name"] = f"%{mb_conds['shop_name']}%"
                        params["wh_shop_name"] = f"%{mb_conds['shop_name']}%"
                    if "my_logistics_channel_name" in mb_conds and mb_conds["my_logistics_channel_name"]:
                        chn_val = mb_conds["my_logistics_channel_name"]
                        if isinstance(chn_val, list) and chn_val:
                            where_clauses.append("mo.my_logistics_channel_name IN :mb_logistics_channels")
                            params["mb_logistics_channels"] = tuple(chn_val)
                        elif isinstance(chn_val, str) and chn_val.strip():
                            where_clauses.append("mo.my_logistics_channel_name LIKE :mb_logistics_channel")
                            params["mb_logistics_channel"] = f"%{chn_val.strip()}%"

                    # 关联马帮
                    if is_resend_match:
                        join_mo_sql = f"INNER JOIN mabang_orders mo ON {match_col} = SUBSTRING_INDEX(mo.platform_order_id, '_', 1)"
                        where_clauses.append("mo.platform_order_id LIKE '%_%'")
                        where_clauses.append("mo.is_resend = '1'")
                    else:
                        join_mo_sql = f"INNER JOIN mabang_orders mo ON {match_col} = mo.platform_order_id"

                    where_sql = " AND ".join(where_clauses)
                    
                    if r_type == "INSPECTION_WAREHOUSE":
                        join_rcr = f"""
                            LEFT JOIN return_compensation_records rcr 
                                ON rcr.source_system = '{curr_sys}' 
                               AND rcr.source_return_sn = {sn_field}
                               AND rcr.platform_order_id = mo.platform_order_id
                        """
                    else:
                        join_rcr = f"""
                            LEFT JOIN return_compensation_records rcr 
                                ON rcr.source_system = '{curr_sys}' 
                               AND rcr.source_return_sn = {sn_field}
                               AND rcr.compensate_status = 'SUCCESS'
                        """

                    sql = f"""
                        SELECT {sn_field} AS return_order_sn, mo.platform_order_id AS target_platform_order_id
                        FROM {tbl_name} {tbl_alias}
                        {join_mo_sql}
                        {join_rcr}
                        WHERE {where_sql}
                        LIMIT 300
                    """
                    candidates = self.db.execute(text(sql), params).fetchall()
                    logger.info(f"Rule [{r_code} - {r_name}] ({curr_sys}) found {len(candidates)} candidates")

                    for c in candidates:
                        orders_to_process.append({
                            "platform_order_id": c.target_platform_order_id,
                            "source_return_sn": c.return_order_sn,
                            "source_system": curr_sys
                        })

                rule_res["candidates_count"] = len(orders_to_process)

                if orders_to_process:
                    if r_type == "INSPECTION_WAREHOUSE":
                        batch_res = self.batch_inspection_warehouse(orders_to_process)
                    else:
                        batch_res = self.batch_compensate(
                            orders_to_process,
                            trigger_mode="auto",
                            rule_code=r_code,
                            policy=pol_cfg
                        )

                    rule_res["success_count"] = batch_res.get("success_count", 0)
                    rule_res["failed_count"] = batch_res.get("failed_count", 0)
                    rule_res["skipped_count"] = batch_res.get("skipped_count", 0)

            overall_results["total_candidates"] += rule_res["candidates_count"]
            overall_results["total_success"] += rule_res["success_count"]
            overall_results["total_failed"] += rule_res["failed_count"]
            overall_results["total_skipped"] += rule_res["skipped_count"]
            overall_results["rule_reports"].append(rule_res)

        return overall_results

    def _run_default_scheduled_compensation(self, days_back: int = 15) -> Dict[str, Any]:
        """后备硬编码默认巡检逻辑"""
        cutoff_date = datetime.now() - timedelta(days=days_back)
        sql = """
            SELECT yro.return_order_sn, yro.platform_order_id
            FROM yuancang_return_orders yro
            INNER JOIN mabang_orders mo ON yro.platform_order_id = mo.platform_order_id
            LEFT JOIN return_compensation_records rcr 
                ON rcr.source_system = 'YUANCANG' 
               AND rcr.source_return_sn = yro.return_order_sn
               AND rcr.compensate_status = 'SUCCESS'
            WHERE yro.return_status = 60
              AND yro.finish_time >= :cutoff
              AND mo.order_status = '3'
              AND mo.is_returned = '2'
              AND mo.platform_order_status = 'CANCELLED'
              AND mo.is_forecast = '1'
              AND rcr.id IS NULL
            LIMIT 500
        """
        candidates = self.db.execute(text(sql), {"cutoff": cutoff_date}).fetchall()
        orders_to_compensate = [
            {
                "platform_order_id": c.platform_order_id,
                "source_return_sn": c.return_order_sn,
                "source_system": "YUANCANG"
            }
            for c in candidates
        ]
        if not orders_to_compensate:
            return {"success": True, "message": "未检索到待补偿候选单", "count": 0}
        return self.batch_compensate(orders_to_compensate, trigger_mode="auto")

    def audit_return_inspection_storage_differences(
        self,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        platform_order_id: Optional[str] = None,
        source_return_sn: Optional[str] = None,
        stock_sku: Optional[str] = None,
        source_system: Optional[str] = None,
        anomaly_type: str = "ALL",  # ALL, ANOMALY_ONLY, OVER_RECEIVED, WAREHOUSE_MISMATCH, UNDER_RECEIVED, MATCH
        resolve_status: str = "ALL",  # ALL, UNRESOLVED, RESOLVED, IGNORED
        page: int = 1,
        page_size: int = 50,
        is_export: bool = False,
        force_refresh: bool = False
    ) -> Dict[str, Any]:
        """
        退货验货入库单据与马帮出入库流水差异核对与排查引擎:
        核验 return_compensation_records 中验货入库成功的单据快照与 mabang_storage_logs 中的实际出入库流水，
        细分良品仓与不良品仓维度，精准识别：
        1. 真实多入 (OVER_RECEIVED): actual_total > expected_total (重复推送/多入库)
        2. 良次品仓错位 (WAREHOUSE_MISMATCH): actual_total == expected_total 但良品/不良品仓数量不匹配
        3. 少入库 (UNDER_RECEIVED): actual_total < expected_total (流水缺失或未入全)
        4. 完全一致 (MATCH): 良品与不良品入库数量完全相符

        优化机制:
        - 针对查询过滤维度 (时间/单号/SKU/系统) 自动进行内存计算结果缓存;
        - 切换分页 (page) / 每页条数 (page_size) / 异常类型筛选 / 处理状态筛选 时毫秒级从缓存中切片返回;
        - 传入 force_refresh=True 或手工点击排查时强制穿透数据库重新核查并刷新缓存。
        """
        where_clauses = ["(rcr.inspection_status = 'SUCCESS' OR rcr.inspection_status IS NOT NULL)"]
        params: Dict[str, Any] = {}

        # 1. 单号过滤 (支持平台订单号、验货单号、批量换行/逗号/分号/空格切分，并在平台单号和验货单号中多源检索)
        clean_pid = (platform_order_id or "").strip()
        clean_sn = (source_return_sn or "").strip()
        all_order_nos = []
        if clean_pid:
            all_order_nos.extend([p.strip() for p in re.split(r"[\s,，;；\n\r]+", clean_pid) if p.strip()])
        if clean_sn:
            all_order_nos.extend([s.strip() for s in re.split(r"[\s,，;；\n\r]+", clean_sn) if s.strip()])
        # 去重保持原有相对顺序
        seen_nos = set()
        order_no_list = [x for x in all_order_nos if not (x in seen_nos or seen_nos.add(x))]

        if order_no_list:
            if len(order_no_list) == 1:
                where_clauses.append("(rcr.platform_order_id LIKE :p_order_id OR rcr.source_return_sn LIKE :p_order_id)")
                params["p_order_id"] = f"%{order_no_list[0]}%"
            else:
                where_clauses.append("(rcr.platform_order_id IN :p_order_ids OR rcr.source_return_sn IN :p_order_ids)")
                params["p_order_ids"] = tuple(order_no_list)

        # 2. SKU 过滤切分 (支持单个模糊或批量精确/包含匹配，空格/逗号/分号/换行分隔)
        clean_stock_sku = (stock_sku or "").strip()
        sku_list = [s.strip() for s in re.split(r"[\s,，;；\n\r]+", clean_stock_sku) if s.strip()]
        # 在 SQL 层对快照 JSON 进行初筛 (当未指定单号时，通过 LIKE 预筛大幅提升数据库与反序列化性能)
        if sku_list and not order_no_list:
            sku_clauses = []
            for idx, s in enumerate(sku_list):
                p_name = f"sku_snap_{idx}"
                sku_clauses.append(f"rcr.sku_details_snapshot LIKE :{p_name}")
                params[p_name] = f"%{s}%"
            if sku_clauses:
                where_clauses.append(f"({' OR '.join(sku_clauses)})")

        # 3. 来源系统过滤
        if source_system and source_system.strip() and source_system.strip().upper() != "ALL":
            where_clauses.append("rcr.source_system = :src_sys")
            params["src_sys"] = source_system.strip().upper()

        # 4. 时间过滤 (如果未传单号且未传 SKU，默认近30天；若指定了单号或 SKU 且用户未指定时间，则解除 30 天限制进行全量精准追溯)
        eff_start = (start_date or "").strip()
        eff_end = (end_date or "").strip()
        if not order_no_list and not sku_list:
            if not eff_start:
                eff_start = (datetime.now() - timedelta(days=30)).strftime("%Y-%m-%d 00:00:00")
            if not eff_end:
                eff_end = datetime.now().strftime("%Y-%m-%d 23:59:59")

        if eff_start:
            if len(eff_start) == 10:
                eff_start += " 00:00:00"
            where_clauses.append("(rcr.inspection_time >= :start_time OR (rcr.inspection_time IS NULL AND rcr.created_at >= :start_time))")
            params["start_time"] = eff_start

        if eff_end:
            if len(eff_end) == 10:
                eff_end += " 23:59:59"
            where_clauses.append("(rcr.inspection_time <= :end_time OR (rcr.inspection_time IS NULL AND rcr.created_at <= :end_time))")
            params["end_time"] = eff_end

        # 检查是否命中全量核对结果缓存
        cache_key = ReturnInspectionAuditCacheManager.make_cache_key(
            start_date=eff_start,
            end_date=eff_end,
            platform_order_id=platform_order_id,
            source_return_sn=source_return_sn,
            stock_sku=stock_sku,
            source_system=source_system
        )

        cached_data = None if force_refresh else ReturnInspectionAuditCacheManager.get(cache_key)
        if cached_data is not None:
            items_all = cached_data["items_all"]
            summary_data = cached_data["summary_data"]
            from_cache = True
            cached_at = cached_data["cached_at"]
        else:
            where_sql = " AND ".join(where_clauses)
            if len(order_no_list) > 500:
                # 超过 500 个单号时分批 chunk (每批 500 个) 检索并汇总去重，避免 MySQL 绑定参数上限与 SQL 语法树过深异常
                base_clauses = [c for c in where_clauses if ":p_order_ids" not in c]
                base_where = (" AND " + " AND ".join(base_clauses)) if base_clauses else ""
                base_params = {k: v for k, v in params.items() if k != "p_order_ids"}
                rows = []
                seen_rcr_keys = set()
                chunk_size = 500
                for i in range(0, len(order_no_list), chunk_size):
                    chunk_nos = order_no_list[i : i + chunk_size]
                    chunk_params = dict(base_params)
                    chunk_params["chunk_nos"] = tuple(chunk_nos)
                    chunk_sql = f"""
                        SELECT 
                            rcr.platform_order_id,
                            rcr.source_return_sn,
                            rcr.source_system,
                            rcr.mabang_refund_order_id,
                            rcr.inspection_time,
                            rcr.created_at,
                            rcr.sku_details_snapshot
                        FROM return_compensation_records rcr
                        WHERE (rcr.platform_order_id IN :chunk_nos OR rcr.source_return_sn IN :chunk_nos)
                              {base_where}
                        ORDER BY rcr.id DESC
                    """
                    chunk_rows = self.db.execute(text(chunk_sql), chunk_params).fetchall()
                    for r in chunk_rows:
                        r_key = (str(r.platform_order_id or '').strip(), str(r.source_return_sn or '').strip())
                        if r_key not in seen_rcr_keys:
                            seen_rcr_keys.add(r_key)
                            rows.append(r)
            else:
                sql_rcr = f"""
                    SELECT 
                        rcr.platform_order_id,
                        rcr.source_return_sn,
                        rcr.source_system,
                        rcr.mabang_refund_order_id,
                        rcr.inspection_time,
                        rcr.created_at,
                        rcr.sku_details_snapshot
                    FROM return_compensation_records rcr
                    WHERE {where_sql}
                    ORDER BY rcr.id DESC
                """
                rows = self.db.execute(text(sql_rcr), params).fetchall()
            if not rows:
                summary_empty = {
                    "total_orders": 0,
                    "total_sku_rows": 0,
                    "over_received_count": 0,
                    "over_received_qty": 0,
                    "warehouse_mismatch_count": 0,
                    "under_received_count": 0,
                    "under_received_qty": 0,
                    "match_count": 0,
                    "anomaly_rate": "0.00%",
                    "unresolved_count": 0,
                    "resolved_count": 0,
                    "ignored_count": 0
                }
                ReturnInspectionAuditCacheManager.set(cache_key, [], summary_empty, 0)
                return {
                    "status": "success",
                    "summary": summary_empty,
                    "total": 0,
                    "page": page,
                    "page_size": page_size,
                    "items": [],
                    "from_cache": False,
                    "cached_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                }

            # 4. 解析单据维度的期望 SKU 快照
            # expected_records 结构: (p_order_id, sku) -> dict
            expected_records: Dict[tuple, Dict[str, Any]] = {}
            target_pids = set()

            # 统计每个平台单号关联的所有海外仓退货单号 (识别一单多流水/重复推单)
            pid_return_sns: Dict[str, set] = defaultdict(set)
            for r in rows:
                p = str(r.platform_order_id or "").strip()
                s = str(r.source_return_sn or "").strip()
                if p and s:
                    pid_return_sns[p].add(s)

            for r in rows:
                pid = str(r.platform_order_id or "").strip()
                if not pid:
                    continue
                target_pids.add(pid)
                snap_str = r.sku_details_snapshot
                snap_items = []
                if snap_str:
                    try:
                        parsed = json.loads(snap_str)
                        if isinstance(parsed, list):
                            snap_items = parsed
                    except Exception:
                        pass

                # 如果没有快照明细，尝试单品占位
                if not snap_items:
                    continue

                all_sns = sorted(list(pid_return_sns.get(pid, set())))
                is_multi_sn = len(all_sns) > 1

                for itm in snap_items:
                    raw_sku = str(itm.get("stockSku") or itm.get("sku") or "").strip()
                    if not raw_sku:
                        continue
                    qty = int(itm.get("quantity") or itm.get("quantity1") or 1)
                    item_type = str(itm.get("type") or "good").strip().lower()

                    key = (pid, raw_sku)
                    if key not in expected_records:
                        expected_records[key] = {
                            "platform_order_id": pid,
                            "stock_sku": raw_sku,
                            "source_return_sn": r.source_return_sn or "",
                            "all_return_sns": all_sns,
                            "is_multi_return_sn": is_multi_sn,
                            "multi_return_sn_count": len(all_sns),
                            "source_system": r.source_system or "",
                            "mabang_refund_order_id": r.mabang_refund_order_id or "",
                            "inspection_time": r.inspection_time.strftime("%Y-%m-%d %H:%M:%S") if r.inspection_time else (r.created_at.strftime("%Y-%m-%d %H:%M:%S") if r.created_at else ""),
                            "expected_good": 0,
                            "expected_unqualified": 0,
                            "expected_warehouses": set()
                        }

                    if item_type in ("unqualified", "reject", "rejects", "bad"):
                        expected_records[key]["expected_unqualified"] += qty
                    else:
                        expected_records[key]["expected_good"] += qty
                    if itm.get("warehouse"):
                        expected_records[key]["expected_warehouses"].add(str(itm.get("warehouse")))

            if not expected_records:
                summary_empty = {
                    "total_orders": len(target_pids),
                    "total_sku_rows": 0,
                    "over_received_count": 0,
                    "over_received_qty": 0,
                    "warehouse_mismatch_count": 0,
                    "under_received_count": 0,
                    "under_received_qty": 0,
                    "match_count": 0,
                    "anomaly_rate": "0.00%",
                    "unresolved_count": 0,
                    "resolved_count": 0,
                    "ignored_count": 0
                }
                ReturnInspectionAuditCacheManager.set(cache_key, [], summary_empty, len(target_pids))
                return {
                    "status": "success",
                    "summary": summary_empty,
                    "total": 0,
                    "page": page,
                    "page_size": page_size,
                    "items": [],
                    "from_cache": False,
                    "cached_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                }

            # 5. 批量查询关联的马帮出入库流水 (ptype=16 退货入库, ctype=1 入库)
            actual_logs: Dict[tuple, Dict[str, Any]] = {}
            pid_list_all = list(target_pids)
            chunk_size = 1000

            for i in range(0, len(pid_list_all), chunk_size):
                p_chunk = pid_list_all[i : i + chunk_size]
                sql_logs = text("""
                    SELECT 
                        order_bill_no,
                        stock_sku,
                        quantity,
                        warehouse_name,
                        storage_id,
                        time_created,
                        remark
                    FROM mabang_storage_logs
                    WHERE ptype = '16' AND ctype = '1'
                      AND order_bill_no IN :pids
                """)
                log_rows = self.db.execute(sql_logs, {"pids": tuple(p_chunk)}).fetchall()
                for l in log_rows:
                    l_pid = str(l.order_bill_no or "").strip()
                    l_sku = str(l.stock_sku or "").strip()
                    if not l_pid or not l_sku:
                        continue
                    l_key = (l_pid, l_sku)
                    if l_key not in actual_logs:
                        actual_logs[l_key] = {
                            "actual_good": 0,
                            "actual_unqualified": 0,
                            "good_warehouses": set(),
                            "unqualified_warehouses": set(),
                            "good_storage_ids": [],
                            "unqualified_storage_ids": [],
                            "latest_time": None,
                            "logs_detail": []
                        }

                    q_val = int(l.quantity or 0)
                    wh_name = str(l.warehouse_name or "").strip()
                    st_id = str(l.storage_id or "").strip()
                    t_created = l.time_created.strftime("%Y-%m-%d %H:%M:%S") if l.time_created else ""
                    
                    # 判定仓库类型: 仓库名含 不良品/次品/损耗/REJECTS/损坏 为不良品仓
                    is_unq = any(kw in wh_name for kw in ["不良品", "次品", "损耗", "REJECTS", "损坏"])
                    if is_unq:
                        actual_logs[l_key]["actual_unqualified"] += q_val
                        if wh_name:
                            actual_logs[l_key]["unqualified_warehouses"].add(wh_name)
                        if st_id:
                            actual_logs[l_key]["unqualified_storage_ids"].append(st_id)
                    else:
                        actual_logs[l_key]["actual_good"] += q_val
                        if wh_name:
                            actual_logs[l_key]["good_warehouses"].add(wh_name)
                        if st_id:
                            actual_logs[l_key]["good_storage_ids"].append(st_id)

                    if t_created:
                        cur_latest = actual_logs[l_key]["latest_time"]
                        if not cur_latest or t_created > cur_latest:
                            actual_logs[l_key]["latest_time"] = t_created

                    actual_logs[l_key]["logs_detail"].append({
                        "storage_id": st_id,
                        "id": st_id,
                        "warehouse_name": wh_name,
                        "quantity": q_val,
                        "warehouse_type": "不良品仓" if is_unq else "良品仓",
                        "is_unqualified": is_unq,
                        "ptype_name": "销退入库",
                        "time_created": t_created,
                        "create_time": t_created,
                        "remark": str(l.remark or ""),
                        "operator": str(l.remark or "-")
                    })

            # 5.5 批量查询对账排查人工处理标记 (return_inspection_audit_resolutions)
            resolutions_map: Dict[tuple, Dict[str, Any]] = {}
            if target_pids:
                pids_list = list(target_pids)
                for i in range(0, len(pids_list), 1000):
                    ch = pids_list[i : i + 1000]
                    sql_res = """
                        SELECT 
                            platform_order_id,
                            stock_sku,
                            resolve_status,
                            resolution_type,
                            resolved_qty,
                            operator,
                            remark,
                            resolved_at
                        FROM return_inspection_audit_resolutions
                        WHERE platform_order_id IN :pids
                    """
                    res_rows = self.db.execute(text(sql_res), {"pids": tuple(ch)}).fetchall()
                    for rr in res_rows:
                        r_pid = str(rr.platform_order_id or "").strip()
                        r_sku = str(rr.stock_sku or "").strip()
                        if r_pid and r_sku:
                            resolutions_map[(r_pid, r_sku)] = {
                                "resolve_status": rr.resolve_status or "RESOLVED",
                                "resolution_type": rr.resolution_type or "",
                                "resolved_qty": int(rr.resolved_qty or 0),
                                "operator": rr.operator or "",
                                "remark": rr.remark or "",
                                "resolved_at": rr.resolved_at.strftime("%Y-%m-%d %H:%M:%S") if rr.resolved_at else ""
                            }

            # 6. 对比计算与异常分类判定
            items_all = []

            total_over_received_count = 0
            total_over_received_qty = 0
            total_warehouse_mismatch_count = 0
            total_under_received_count = 0
            total_under_received_qty = 0
            total_match_count = 0

            total_unresolved_count = 0
            total_resolved_count = 0
            total_ignored_count = 0

            for key, exp in expected_records.items():
                pid, sku = key
                if sku_list:
                    sku_lower = str(sku or "").strip().lower()
                    if len(sku_list) == 1:
                        s0 = sku_list[0].lower()
                        if s0 != sku_lower and s0 not in sku_lower:
                            continue
                    else:
                        if not any(s.lower() == sku_lower or s.lower() in sku_lower for s in sku_list):
                            continue

                act = actual_logs.get(key, {
                    "actual_good": 0,
                    "actual_unqualified": 0,
                    "good_warehouses": set(),
                    "unqualified_warehouses": set(),
                    "good_storage_ids": [],
                    "unqualified_storage_ids": [],
                    "latest_time": "",
                    "logs_detail": []
                })

                exp_good = exp["expected_good"]
                exp_unq = exp["expected_unqualified"]
                exp_total = exp_good + exp_unq

                act_good = act["actual_good"]
                act_unq = act["actual_unqualified"]
                act_total = act_good + act_unq

                diff_good = act_good - exp_good
                diff_unq = act_unq - exp_unq
                diff_total = act_total - exp_total

                if act_total > exp_total:
                    a_type = "OVER_RECEIVED"
                    a_desc = "真实多入(重复推送入库)"
                    total_over_received_count += 1
                    total_over_received_qty += diff_total
                elif act_total == exp_total and (act_good != exp_good or act_unq != exp_unq):
                    a_type = "WAREHOUSE_MISMATCH"
                    a_desc = "良次品仓错位"
                    total_warehouse_mismatch_count += 1
                elif act_total < exp_total:
                    a_type = "UNDER_RECEIVED"
                    a_desc = "少入库(流水缺失/未入全)"
                    total_under_received_count += 1
                    total_under_received_qty += abs(diff_total)
                else:
                    a_type = "MATCH"
                    a_desc = "完全一致"
                    total_match_count += 1

                # 处理标记信息
                res_meta = resolutions_map.get(key)
                if res_meta:
                    res_status = res_meta.get("resolve_status", "RESOLVED")
                    res_type = res_meta.get("resolution_type") or ""
                    res_qty = res_meta.get("resolved_qty", 0)
                    res_oper = res_meta.get("operator") or ""
                    res_remark = res_meta.get("remark") or ""
                    res_at = res_meta.get("resolved_at") or ""
                else:
                    res_status = "UNRESOLVED"
                    res_type = ""
                    res_qty = 0
                    res_oper = ""
                    res_remark = ""
                    res_at = ""

                if res_status == "RESOLVED":
                    total_resolved_count += 1
                elif res_status == "IGNORED":
                    total_ignored_count += 1
                else:
                    total_unresolved_count += 1

                items_all.append({
                    "platform_order_id": pid,
                    "source_return_sn": exp["source_return_sn"],
                    "all_return_sns": exp.get("all_return_sns", [exp["source_return_sn"]]),
                    "is_multi_return_sn": exp.get("is_multi_return_sn", False),
                    "multi_return_sn_count": exp.get("multi_return_sn_count", 1),
                    "source_system": exp["source_system"],
                    "mabang_refund_order_id": exp["mabang_refund_order_id"],
                    "stock_sku": sku,
                    "sku": sku,
                    "product_name": exp.get("product_name") or "-",
                    "shop_name": exp.get("shop_name") or "-",
                    "anomaly_type": a_type,
                    "anomaly_desc": a_desc,
                    "expected_good": exp_good,
                    "actual_good": act_good,
                    "diff_good": diff_good,
                    "good_warehouses": "; ".join(sorted(act["good_warehouses"])) if act["good_warehouses"] else "-",
                    "good_storage_ids": ";".join(act["good_storage_ids"]) if act["good_storage_ids"] else "-",
                    "expected_unqualified": exp_unq,
                    "actual_unqualified": act_unq,
                    "diff_unqualified": diff_unq,
                    "unqualified_warehouses": "; ".join(sorted(act["unqualified_warehouses"])) if act["unqualified_warehouses"] else "-",
                    "unqualified_storage_ids": ";".join(act["unqualified_storage_ids"]) if act["unqualified_storage_ids"] else "-",
                    "expected_total": exp_total,
                    "actual_total": act_total,
                    "diff_total": diff_total,
                    "inspection_time": exp["inspection_time"],
                    "complete_time": exp["inspection_time"],
                    "audit_time": exp["inspection_time"],
                    "latest_storage_time": act.get("latest_time") or "-",
                    "logs_detail": act.get("logs_detail", []),
                    "storage_logs": act.get("logs_detail", []),
                    # 处理标记元数据
                    "resolve_status": res_status,
                    "resolution_type": res_type,
                    "resolved_qty": res_qty,
                    "resolve_operator": res_oper,
                    "resolve_remark": res_remark,
                    "resolved_at": res_at
                })

            total_rows = len(items_all)
            total_anomaly = total_over_received_count + total_warehouse_mismatch_count + total_under_received_count
            anomaly_rate_str = f"{(total_anomaly / total_rows * 100):.2f}%" if total_rows > 0 else "0.00%"

            summary_data = {
                "total_orders": len(target_pids),
                "total_sku_rows": total_rows,
                "over_received_count": total_over_received_count,
                "over_received_qty": total_over_received_qty,
                "warehouse_mismatch_count": total_warehouse_mismatch_count,
                "under_received_count": total_under_received_count,
                "under_received_qty": total_under_received_qty,
                "match_count": total_match_count,
                "anomaly_rate": anomaly_rate_str,
                "unresolved_count": total_unresolved_count,
                "resolved_count": total_resolved_count,
                "ignored_count": total_ignored_count
            }

            # 存入全量核对结果内存缓存 (下次切换分页、条数、异常过滤毫秒级响应)
            ReturnInspectionAuditCacheManager.set(
                key=cache_key,
                items_all=items_all,
                summary_data=summary_data,
                target_pids_count=len(target_pids)
            )
            from_cache = False
            cached_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        # 7. 根据 anomaly_type 和 resolve_status 过滤 (支持良品仓差异/多入/少入、不良品仓差异/多入/少入及多流水预警)
        filtered_items = items_all
        norm_anomaly = str(anomaly_type or "ALL").strip().upper()
        if norm_anomaly == "ANOMALY_ONLY":
            filtered_items = [it for it in filtered_items if it["anomaly_type"] != "MATCH"]
        elif norm_anomaly in ("OVER_RECEIVED", "WAREHOUSE_MISMATCH", "UNDER_RECEIVED", "MATCH"):
            filtered_items = [it for it in filtered_items if it["anomaly_type"] == norm_anomaly]
        elif norm_anomaly == "GOOD_DIFF":
            filtered_items = [it for it in filtered_items if it.get("diff_good", 0) != 0]
        elif norm_anomaly == "GOOD_OVER":
            filtered_items = [it for it in filtered_items if it.get("diff_good", 0) > 0]
        elif norm_anomaly == "GOOD_UNDER":
            filtered_items = [it for it in filtered_items if it.get("diff_good", 0) < 0]
        elif norm_anomaly in ("UNQUALIFIED_DIFF", "BAD_DIFF"):
            filtered_items = [it for it in filtered_items if it.get("diff_unqualified", 0) != 0]
        elif norm_anomaly in ("UNQUALIFIED_OVER", "BAD_OVER"):
            filtered_items = [it for it in filtered_items if it.get("diff_unqualified", 0) > 0]
        elif norm_anomaly in ("UNQUALIFIED_UNDER", "BAD_UNDER"):
            filtered_items = [it for it in filtered_items if it.get("diff_unqualified", 0) < 0]
        elif norm_anomaly in ("MULTI_RETURN_SN", "MULTI_SN", "REPEAT_SN"):
            filtered_items = [it for it in filtered_items if it.get("is_multi_return_sn")]

        norm_resolve = str(resolve_status or "ALL").strip().upper()
        if norm_resolve in ("UNRESOLVED", "RESOLVED", "IGNORED"):
            filtered_items = [it for it in filtered_items if it["resolve_status"] == norm_resolve]

        # 8. 排序优先级: 针对具体分类维度定制最直观的排序
        if norm_anomaly.startswith("GOOD"):
            # 良品仓维度: 差异绝对值降序 -> 差值降序 -> 平台单号
            filtered_items.sort(key=lambda x: (-abs(x.get("diff_good", 0)), -x.get("diff_good", 0), x["platform_order_id"]))
        elif norm_anomaly.startswith("UNQUALIFIED") or norm_anomaly.startswith("BAD"):
            # 不良品仓维度: 差异绝对值降序 -> 差值降序 -> 平台单号
            filtered_items.sort(key=lambda x: (-abs(x.get("diff_unqualified", 0)), -x.get("diff_unqualified", 0), x["platform_order_id"]))
        elif norm_anomaly in ("MULTI_RETURN_SN", "MULTI_SN", "REPEAT_SN"):
            # 多流水/重复推单维度: 流水单号数降序 -> 总差异绝对值降序 -> 平台单号
            filtered_items.sort(key=lambda x: (-x.get("multi_return_sn_count", 0), -abs(x.get("diff_total", 0)), x["platform_order_id"]))
        else:
            # 总体维度: OVER_RECEIVED (按 diff_total 降序) -> WAREHOUSE_MISMATCH -> UNDER_RECEIVED -> MATCH
            type_priority = {
                "OVER_RECEIVED": 1,
                "WAREHOUSE_MISMATCH": 2,
                "UNDER_RECEIVED": 3,
                "MATCH": 4
            }
            filtered_items.sort(key=lambda x: (type_priority.get(x["anomaly_type"], 99), -x["diff_total"], x["platform_order_id"]))

        # 9. 导出或分页返回
        if is_export:
            return {
                "status": "success",
                "summary": summary_data,
                "total": len(filtered_items),
                "items": filtered_items,
                "from_cache": from_cache,
                "cached_at": cached_at
            }

        eff_page = max(1, int(page))
        eff_page_size = max(1, min(int(page_size), 2000))
        offset = (eff_page - 1) * eff_page_size
        paged_items = filtered_items[offset : offset + eff_page_size]

        return {
            "status": "success",
            "summary": summary_data,
            "total": len(filtered_items),
            "page": eff_page,
            "page_size": eff_page_size,
            "items": paged_items,
            "from_cache": from_cache,
            "cached_at": cached_at
        }

    def resolve_audit_difference(
        self,
        platform_order_id: str,
        stock_sku: str,
        resolve_status: str = "RESOLVED",
        resolution_type: Optional[str] = None,
        resolved_qty: int = 0,
        operator: Optional[str] = None,
        remark: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        单条标记或修改退货验货流水差异排查状态:
        - RESOLVED: 已处理/已核减 (如马帮手动出库核减、作废流水)
        - IGNORED: 已忽略/免处理 (如正常损耗、无需核减)
        - UNRESOLVED: 撤销标记恢复未处理
        """
        pid = str(platform_order_id or "").strip()
        sku = str(stock_sku or "").strip()
        if not pid or not sku:
            raise ValueError("平台单号 platform_order_id 与商品 stock_sku 不能为空")

        norm_status = str(resolve_status or "RESOLVED").strip().upper()
        if norm_status not in ("RESOLVED", "IGNORED", "UNRESOLVED"):
            raise ValueError(f"不支持的处理状态: {resolve_status}，仅支持 RESOLVED, IGNORED, UNRESOLVED")

        record = self.db.query(ReturnInspectionAuditResolution).filter(
            ReturnInspectionAuditResolution.platform_order_id == pid,
            ReturnInspectionAuditResolution.stock_sku == sku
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
            record = ReturnInspectionAuditResolution(
                platform_order_id=pid,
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
        log_entry = ReturnInspectionAuditResolutionLog(
            platform_order_id=pid,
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
        # 清空核验缓存，保证后续查询立即感知最新人工处理标记
        ReturnInspectionAuditCacheManager.clear()
        return {
            "status": "success",
            "message": f"单号 {pid} SKU {sku} 状态已更新为 {norm_status}",
            "data": {
                "platform_order_id": pid,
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
        批量标记退货验货流水差异排查状态:
        items 列表元素格式: {"platform_order_id": "xxx", "stock_sku": "yyy", "resolved_qty": 1 (可选)}
        """
        if not items:
            return {"status": "success", "message": "提交列表为空", "updated_count": 0}

        norm_status = str(resolve_status or "RESOLVED").strip().upper()
        if norm_status not in ("RESOLVED", "IGNORED", "UNRESOLVED"):
            raise ValueError(f"不支持的处理状态: {resolve_status}")

        now = datetime.now()
        updated_count = 0

        for it in items:
            pid = str(it.get("platform_order_id") or "").strip()
            sku = str(it.get("stock_sku") or it.get("sku") or "").strip()
            if not pid or not sku:
                continue

            qty = it.get("resolved_qty")
            try:
                qty_val = int(qty) if qty is not None else 0
            except Exception:
                qty_val = 0

            rec = self.db.query(ReturnInspectionAuditResolution).filter(
                ReturnInspectionAuditResolution.platform_order_id == pid,
                ReturnInspectionAuditResolution.stock_sku == sku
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
                rec = ReturnInspectionAuditResolution(
                    platform_order_id=pid,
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
            log_entry = ReturnInspectionAuditResolutionLog(
                platform_order_id=pid,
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
        # 清空核验缓存，保证后续查询立即感知最新人工处理标记
        ReturnInspectionAuditCacheManager.clear()
        return {
            "status": "success",
            "message": f"成功批量标记 {updated_count} 条记录为 {norm_status}",
            "updated_count": updated_count
        }

    def get_audit_resolution_logs(
        self,
        platform_order_id: str,
        stock_sku: str
    ) -> Dict[str, Any]:
        """
        查询指定单号与SKU的人工处理历史操作流水
        """
        pid = (platform_order_id or "").strip()
        sku = (stock_sku or "").strip()
        if not pid or not sku:
            return {"status": "success", "platform_order_id": pid, "stock_sku": sku, "current": None, "total_logs": 0, "logs": []}

        logs = self.db.query(ReturnInspectionAuditResolutionLog).filter(
            ReturnInspectionAuditResolutionLog.platform_order_id == pid,
            ReturnInspectionAuditResolutionLog.stock_sku == sku
        ).order_by(ReturnInspectionAuditResolutionLog.id.desc()).all()

        STATUS_MAP = {
            "UNRESOLVED": "未处理",
            "RESOLVED": "已处理/已核减",
            "IGNORED": "已确认忽略"
        }
        TYPE_MAP = {
            "MABANG_MANUAL_OUT": "马帮手动出库核减 (其他出库/盘亏)",
            "LOG_VOIDED": "作废错误重复流水",
            "WAREHOUSE_TRANSFER": "良次品仓手工移库对齐",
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
                "platform_order_id": l.platform_order_id,
                "stock_sku": l.stock_sku,
                "action": l.action,
                "action_name": ACTION_MAP.get(l.action, l.action),
                "old_resolve_status": l.old_resolve_status,
                "old_resolve_status_name": STATUS_MAP.get(l.old_resolve_status, l.old_resolve_status or "初始/无"),
                "new_resolve_status": l.new_resolve_status,
                "new_resolve_status_name": STATUS_MAP.get(l.new_resolve_status, l.new_resolve_status),
                "resolution_type": l.resolution_type,
                "resolution_type_name": TYPE_MAP.get(l.resolution_type, l.resolution_type or "-"),
                "resolved_qty": l.resolved_qty,
                "operator": l.operator or "-",
                "remark": l.remark or "-",
                "created_at": l.created_at.strftime("%Y-%m-%d %H:%M:%S") if l.created_at else ""
            })

        current_rec = self.db.query(ReturnInspectionAuditResolution).filter(
            ReturnInspectionAuditResolution.platform_order_id == pid,
            ReturnInspectionAuditResolution.stock_sku == sku
        ).first()

        current_info = None
        if current_rec:
            current_info = {
                "resolve_status": current_rec.resolve_status,
                "resolve_status_name": STATUS_MAP.get(current_rec.resolve_status, current_rec.resolve_status),
                "resolution_type": current_rec.resolution_type,
                "resolution_type_name": TYPE_MAP.get(current_rec.resolution_type, current_rec.resolution_type or "-"),
                "resolved_qty": current_rec.resolved_qty,
                "operator": current_rec.operator,
                "remark": current_rec.remark,
                "resolved_at": current_rec.resolved_at.strftime("%Y-%m-%d %H:%M:%S") if current_rec.resolved_at else ""
            }

        return {
            "status": "success",
            "platform_order_id": pid,
            "stock_sku": sku,
            "current": current_info,
            "total_logs": len(items),
            "logs": items
        }


