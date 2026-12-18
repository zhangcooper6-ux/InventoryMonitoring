import csv
import io
import logging
import re
from datetime import datetime, timedelta
from time import perf_counter
from typing import Optional, Dict, Any, List
from pydantic import BaseModel, Field

from fastapi import APIRouter, Depends, Query, HTTPException
from fastapi.responses import StreamingResponse
from sqlalchemy.orm import Session
from sqlalchemy import or_, text

from core.database import get_db
from models.entities import (
    MabangOrder, MabangOrderItem,
    ScenarioMonitorResolution, ScenarioMonitorResolutionLog
)
from services.scenario_report_export import save_report_snapshot, load_report_snapshot

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/reports", tags=["Reports & Scenarios"])

# 订单状态映射
ORDER_STATUS_MAP = {
    "1": "待处理",
    "2": "配货中",
    "3": "已发货",
    "4": "已完成",
    "5": "已作废"
}

# 处理状态映射
RESOLVE_STATUS_MAP = {
    "UNRESOLVED": "待处理",
    "PROCESSING": "处理中",
    "RESOLVED": "已处理",
    "IGNORED": "无需处理"
}

# 请求体模型定义
class MarkScenarioResolutionRequest(BaseModel):
    scenario_id: str = Field(..., description="监控场景ID")
    business_key: str = Field(..., description="业务主键/平台单号")
    erp_order_id: Optional[str] = Field(None, description="ERP单号")
    resolve_status: str = Field(..., description="处理状态: RESOLVED/PROCESSING/IGNORED/UNRESOLVED")
    resolution_type: Optional[str] = Field("", description="处理动作类型")
    operator: Optional[str] = Field("admin", description="操作人姓名")
    remark: Optional[str] = Field("", description="处理日志/备注")

class BatchMarkScenarioResolutionRequest(BaseModel):
    scenario_id: str = Field(..., description="监控场景ID")
    business_keys: List[str] = Field(..., description="业务主键列表")
    resolve_status: str = Field(..., description="处理状态: RESOLVED/PROCESSING/IGNORED/UNRESOLVED")
    resolution_type: Optional[str] = Field("", description="处理动作类型")
    operator: Optional[str] = Field("admin", description="操作人姓名")
    remark: Optional[str] = Field("", description="处理日志/备注")


# 预设监控场景定义清单
SCENARIO_CONFIGS = [
    {
        "id": "mabang_order_multi_warehouse",
        "name": "马帮销售订单 - 明细跨多个发货仓监控",
        "category": "销售与发货异常",
        "description": "监控同一销售订单中明细商品被分派到两个或以上不同发货仓的异常情况（如跨东部/西部仓、跨香港仓与保税仓），防止分包发货失败或运费翻倍。",
        "badge": "重点监控",
        "badge_class": "bg-danger",
        "default_time_range": "3d"
    },
    {
        "id": "mabang_order_wh_mismatch",
        "name": "马帮销售订单 - 订单头与明细发货仓不一致监控",
        "category": "销售与发货异常",
        "description": "监控销售订单头部指定的发货仓与明细商品库存仓不一致的情况，防止系统面单渠道与实际出库仓库冲突。",
        "badge": "仓别校验",
        "badge_class": "bg-warning text-dark",
        "default_time_range": "7d"
    },
    {
        "id": "mabang_return_uninspected",
        "name": "马帮退货订单 - 已退回且超48小时未验货入库监控",
        "category": "退货履约异常",
        "description": "监控退回状态为已退回(2)且退货状态为待处理(1)，但在海外仓已签收超过48小时未完成确认验货入库的单据。",
        "badge": "时效监控",
        "badge_class": "bg-info text-dark",
        "default_time_range": "30d"
    }
]


def _clean_str_param(val: Any) -> Optional[str]:
    if val is None or not isinstance(val, str):
        return None
    val_s = val.strip()
    return val_s if val_s else None


def _parse_order_ids(raw_str: Optional[str], max_limit: int = 5000) -> List[str]:
    """
    解析用户输入的单个或批量单号（支持换行、空格、逗号、分号分隔）
    自动去重并剔除首尾空白，安全限制最大支持数量 (默认放宽至 5000)
    """
    if not raw_str or not isinstance(raw_str, str):
        return []
    parts = re.split(r'[\s,，;；\n\r]+', raw_str)
    seen = set()
    result = []
    for p in parts:
        clean = p.strip()
        if clean and clean not in seen:
            seen.add(clean)
            result.append(clean)
            if len(result) >= max_limit:
                break
    return result


def _validate_date_range(
    start_time: Optional[str],
    end_time: Optional[str],
    max_days: int = 31,
    scenario_desc: str = "跨多仓高维聚合"
) -> tuple[str, str]:
    """
    针对千万级大表监控场景的日期安全护栏：
    1. 默认赋值（未指定则默认近7天）
    2. 防御非法日期顺序与超长日期跨度（超31天），防止全表多维聚合打爆MySQL连接
    """
    now_dt = datetime.now()
    if not start_time:
        st_clean = (now_dt - timedelta(days=7)).strftime("%Y-%m-%d 00:00:00")
    else:
        st_clean = start_time.strip()
        if len(st_clean) == 10:
            st_clean += " 00:00:00"

    if not end_time:
        et_clean = now_dt.strftime("%Y-%m-%d 23:59:59")
    else:
        et_clean = end_time.strip()
        if len(et_clean) == 10:
            et_clean += " 23:59:59"

    try:
        s_dt = datetime.strptime(st_clean[:10], "%Y-%m-%d")
        e_dt = datetime.strptime(et_clean[:10], "%Y-%m-%d")
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"日期格式不正确，请使用 YYYY-MM-DD 格式: {str(e)}")

    if s_dt > e_dt:
        raise HTTPException(status_code=400, detail="下单起始日期不能晚于截止日期")

    diff_days = (e_dt - s_dt).days + 1
    if diff_days > max_days:
        raise HTTPException(
            status_code=400,
            detail=f"单次查询跨度超过{max_days}天（当前已选{diff_days}天）。马帮销售订单与明细数据量达数千万行，{scenario_desc}建议单次查询不超过1个月，请缩小下单日期范围或按月分批排查。"
        )

    return st_clean, et_clean


@router.get("/scenarios")
def get_scenario_list():
    """获取所有预设的数据监控场景列表"""
    return {
        "status": "success",
        "data": SCENARIO_CONFIGS
    }


@router.get("/query")
def query_scenario_report(
    scenario_id: str = Query("mabang_order_multi_warehouse", description="监控场景ID"),
    start_time: Optional[str] = Query(None, description="下单起始时间 YYYY-MM-DD HH:mm:ss 或 YYYY-MM-DD"),
    end_time: Optional[str] = Query(None, description="下单截止时间 YYYY-MM-DD HH:mm:ss 或 YYYY-MM-DD"),
    order_id: Optional[str] = Query(None, description="精准过滤平台订单号或ERP订单号"),
    shop_name: Optional[str] = Query(None, description="店铺名称筛选"),
    order_status: Optional[str] = Query(None, description="订单状态筛选"),
    resolve_status: Optional[str] = Query(None, description="处理状态筛选 (UNRESOLVED/PROCESSING/RESOLVED/IGNORED)"),
    page: int = Query(1, ge=1, description="页码"),
    page_size: int = Query(20, ge=1, le=200, description="每页行数"),
    db: Session = Depends(get_db)
):
    """
    执行日常监控报表查询。
    """
    scenario_id_val = _clean_str_param(scenario_id) or "mabang_order_multi_warehouse"
    start_time_val = _clean_str_param(start_time)
    end_time_val = _clean_str_param(end_time)
    order_id_val = _clean_str_param(order_id)
    shop_name_val = _clean_str_param(shop_name)
    order_status_val = _clean_str_param(order_status)
    resolve_status_val = _clean_str_param(resolve_status)
    page_val = int(page) if isinstance(page, (int, str)) and str(page).isdigit() else 1
    page_size_val = int(page_size) if isinstance(page_size, (int, str)) and str(page_size).isdigit() else 20

    try:
        if scenario_id_val == "mabang_order_multi_warehouse":
            return _query_mabang_order_multi_warehouse(
                db=db,
                start_time=start_time_val,
                end_time=end_time_val,
                order_id=order_id_val,
                shop_name=shop_name_val,
                order_status=order_status_val,
                resolve_status=resolve_status_val,
                page=page_val,
                page_size=page_size_val,
                capture_export=True,
            )
        elif scenario_id_val == "mabang_order_wh_mismatch":
            return _query_mabang_order_wh_mismatch(
                db=db,
                start_time=start_time_val,
                end_time=end_time_val,
                order_id=order_id_val,
                shop_name=shop_name_val,
                order_status=order_status_val,
                page=page_val,
                page_size=page_size_val,
                capture_export=True,
            )
        elif scenario_id_val == "mabang_return_uninspected":
            return _query_mabang_return_uninspected(
                db=db,
                start_time=start_time_val,
                end_time=end_time_val,
                order_id=order_id_val,
                page=page_val,
                page_size=page_size_val,
                capture_export=True,
            )
        else:
            raise HTTPException(status_code=400, detail=f"未知的监控场景ID: {scenario_id_val}")
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("日常监控报表查询发生未捕获异常: %s", str(e))
        raise HTTPException(status_code=500, detail=f"监控报表查询系统异常: {str(e)}")


def _query_mabang_order_multi_warehouse(
    db: Session,
    start_time: Optional[str],
    end_time: Optional[str],
    order_id: Optional[str],
    shop_name: Optional[str],
    order_status: Optional[str],
    resolve_status: Optional[str],
    page: int,
    page_size: int,
    capture_export: bool = False,
) -> Dict[str, Any]:
    """
    监控场景 1: 马帮销售订单 - 明细跨多个发货仓
    采用高性能两阶段流水线:
    Phase 1: 利用覆盖索引极速提取跨多仓候选 platform_order_id
    Phase 2: 回表获取订单元信息，内存聚合KPI与切片，仅对当页记录查明细商品
    """
    cand_order_ids: List[str] = []
    snapshot_rows = []
    detailed_order_ids = []
    sql_duration_ms = 0.0
    sql_query_count = 0

    def fetch_rows(statement, params):
        nonlocal sql_duration_ms, sql_query_count
        started = perf_counter()
        try:
            return db.execute(statement, params).fetchall()
        finally:
            sql_duration_ms += (perf_counter() - started) * 1000
            sql_query_count += 1

    def finish(result):
        if capture_export:
            result["export_token"] = save_report_snapshot("mabang_order_multi_warehouse", snapshot_rows, detailed_order_ids)
        return {**result, "sql_duration_ms": round(sql_duration_ms, 2), "sql_query_count": sql_query_count}

    parsed_ids = _parse_order_ids(order_id)
    if parsed_ids:
        # 批量或单个单号精准/快速匹配平台单号或ERP单号
        if len(parsed_ids) == 1:
            find_sql = text("""
                SELECT platform_order_id FROM mabang_orders 
                WHERE platform_order_id = :single_id OR erp_order_id = :single_id
                LIMIT 50
            """)
            matched_p_ids = [r[0] for r in fetch_rows(find_sql, {"single_id": parsed_ids[0]}) if r[0]]
        else:
            matched_p_ids = []
            chunk_size = 500
            for i in range(0, len(parsed_ids), chunk_size):
                p_chunk = tuple(parsed_ids[i : i + chunk_size])
                find_sql = text("""
                    SELECT platform_order_id FROM mabang_orders 
                    WHERE platform_order_id IN :chunk OR erp_order_id IN :chunk
                """)
                for r in fetch_rows(find_sql, {"chunk": p_chunk}):
                    if r[0]:
                        matched_p_ids.append(r[0])
            matched_p_ids = list(set(matched_p_ids))

        if not matched_p_ids:
            return finish({
                "status": "success",
                "code": 200,
                "scenario_id": "mabang_order_multi_warehouse",
                "total": 0,
                "page": page,
                "page_size": page_size,
                "all_business_keys": [],
                "summary": {"total_orders": 0, "total_shops": 0, "tip": f"输入了 {len(parsed_ids)} 个单号，但在销售订单库中未检索到匹配的订单。"},
                "kpi_summary": {"total_split_items": 0, "distinct_warehouses_involved": 0, "count_resolved": 0, "count_processing": 0, "count_ignored": 0, "count_unresolved": 0},
                "items": []
            })

        cand_order_ids = _active_multi_warehouse_ids(fetch_rows, matched_p_ids)

        if not cand_order_ids:
            return finish({
                "status": "success",
                "code": 200,
                "scenario_id": "mabang_order_multi_warehouse",
                "total": 0,
                "page": page,
                "page_size": page_size,
                "all_business_keys": [],
                "summary": {"total_orders": 0, "total_shops": 0, "tip": f"查询指定 {len(parsed_ids)} 个单号，找到有效订单 {len(matched_p_ids)} 笔，但这些单据明细未跨多个发货仓，属于正常单据。"},
                "kpi_summary": {"total_split_items": 0, "distinct_warehouses_involved": 0, "count_resolved": 0, "count_processing": 0, "count_ignored": 0, "count_unresolved": 0},
                "items": []
            })
    else:
        st_clean, et_clean = _validate_date_range(
            start_time=start_time,
            end_time=end_time,
            max_days=31,
            scenario_desc="明细跨多发货仓监控"
        )

        # Both sides stay covered by their date/order and order/warehouse indexes.
        # Aggregate in MySQL so normal order IDs never cross the connection.
        order_find_sql = text("""
            SELECT o.platform_order_id
            FROM mabang_orders o
            INNER JOIN mabang_order_items i ON i.platform_order_id = o.platform_order_id
            WHERE o.create_date >= :chunk_start AND o.create_date <= :chunk_end
            GROUP BY o.platform_order_id
            HAVING MIN(i.stock_warehouse_id) <> MAX(i.stock_warehouse_id)
        """)
        chunks = []
        full_end_dt = datetime.strptime(et_clean, "%Y-%m-%d %H:%M:%S")
        full_start_dt = datetime.strptime(st_clean, "%Y-%m-%d %H:%M:%S")
        curr_e = full_end_dt
        while curr_e >= full_start_dt:
            curr_s = max(curr_e.replace(hour=0, minute=0, second=0), full_start_dt)
            chunks.append((
                curr_s.strftime("%Y-%m-%d %H:%M:%S") if curr_s > full_start_dt else st_clean,
                curr_e.strftime("%Y-%m-%d %H:%M:%S") if curr_e < full_end_dt else et_clean
            ))
            curr_e = curr_s - timedelta(seconds=1)

        cand_order_id_set = set()
        cand_order_ids = []
        for c_start, c_end in chunks:
            c_params = {"chunk_start": c_start, "chunk_end": c_end}
            for row in fetch_rows(order_find_sql, c_params):
                oid = row[0]
                if oid and oid not in cand_order_id_set:
                    cand_order_id_set.add(oid)
                    cand_order_ids.append(oid)

        # Status is outside the covering index; read it only for candidates.
        cand_order_ids = _active_multi_warehouse_ids(fetch_rows, cand_order_ids)

    if not cand_order_ids:
        return finish({
            "status": "success",
            "code": 200,
            "scenario_id": "mabang_order_multi_warehouse",
            "total": 0,
            "page": page,
            "page_size": page_size,
            "all_business_keys": [],
            "summary": {"total_orders": 0, "total_shops": 0, "multi_warehouse_rate": "0.00%"},
            "kpi_summary": {"total_split_items": 0, "distinct_warehouses_involved": 0, "count_resolved": 0, "count_processing": 0, "count_ignored": 0, "count_unresolved": 0},
            "items": []
        })

    cand_params = {f"c_id_{idx}": oid for idx, oid in enumerate(cand_order_ids)}
    cand_params["scenario_id"] = "mabang_order_multi_warehouse"
    cand_placeholders = ", ".join([f":c_id_{idx}" for idx in range(len(cand_order_ids))])
    candidate_filters = []
    if not parsed_ids:
        candidate_filters.append("(o.total_item_count > 1 OR o.total_item_count IS NULL)")
    if shop_name and shop_name.strip():
        candidate_filters.append("o.shop_name = :shop_name")
        cand_params["shop_name"] = shop_name.strip()
    if order_status and order_status.strip():
        candidate_filters.append("o.order_status = :order_status")
        cand_params["order_status"] = order_status.strip()
    candidate_where = "".join(f" AND {condition}" for condition in candidate_filters)

    order_meta_sql = text(f"""
        SELECT 
            o.platform_order_id,
            o.erp_order_id,
            o.shop_name,
            o.order_status,
            o.create_date,
            o.paid_time,
            o.shipping_warehouse AS header_warehouse,
            o.shipping_warehouse_id AS header_warehouse_id,
            o.order_fee,
            o.currency_id,
            o.total_quantity,
            o.track_number,
            IFNULL(smr.resolve_status, 'UNRESOLVED') AS resolve_status,
            smr.resolution_type,
            smr.operator,
            smr.remark,
            smr.resolved_at
        FROM mabang_orders o
        LEFT JOIN scenario_monitor_resolutions smr 
            ON smr.scenario_id = :scenario_id 
            AND smr.business_key = o.platform_order_id
        WHERE o.platform_order_id IN ({cand_placeholders}){candidate_where}
        ORDER BY o.create_date DESC, o.platform_order_id DESC
    """)
    meta_rows = fetch_rows(order_meta_sql, cand_params)

    total_orders = len(meta_rows)
    all_shops = set()
    count_resolved = 0
    count_processing = 0
    count_ignored = 0
    count_unresolved = 0

    filtered_orders = []
    r_filter = (resolve_status or "").strip().upper()

    for r in meta_rows:
        shop = r[2] or ""
        if shop:
            all_shops.add(shop)
        st = r[12] or "UNRESOLVED"
        if st == "RESOLVED":
            count_resolved += 1
        elif st == "PROCESSING":
            count_processing += 1
        elif st == "IGNORED":
            count_ignored += 1
        else:
            count_unresolved += 1

        if not r_filter or r_filter == "ALL":
            filtered_orders.append(r)
        elif r_filter == "UNRESOLVED" and st == "UNRESOLVED":
            filtered_orders.append(r)
        elif r_filter == st:
            filtered_orders.append(r)

    filtered_total = len(filtered_orders)

    offset = (page - 1) * page_size
    page_orders = filtered_orders[offset : offset + page_size]
    page_order_ids = [r[0] for r in page_orders if r[0]]

    item_agg_map = _multi_warehouse_details(fetch_rows, page_order_ids)

    items = []
    total_split_items = 0
    distinct_whs = set()

    for r in page_orders:
        pid = r[0] or ""
        agg = item_agg_map.get(pid, {"wh_count": 0, "item_count": 0, "warehouses": "", "items_summary": ""})
        wh_cnt = agg["wh_count"]
        it_cnt = agg["item_count"]
        total_split_items += it_cnt
        for wn in agg["warehouses"].split("； "):
            if wn.strip():
                distinct_whs.add(wn.strip())

        items.append({**_multi_warehouse_metadata(r),
            **agg,
            "warehouse_count": wh_cnt,
            "warehouse_names": agg["warehouses"],
        })

    if capture_export:
        displayed = {item["platform_order_id"]: item for item in items}
        snapshot_rows = [displayed.get(row[0]) or _multi_warehouse_metadata(row) for row in filtered_orders]
        detailed_order_ids = page_order_ids

    return finish({
        "status": "success",
        "code": 200,
        "scenario_id": "mabang_order_multi_warehouse",
        "total": filtered_total,
        "page": page,
        "page_size": page_size,
        "all_business_keys": [r[0] for r in filtered_orders if r[0]][:5000],
        "summary": {
            "total_orders": total_orders,
            "total_shops": len(all_shops),
            "tip": ""
        },
        "kpi_summary": {
            "total_split_items": total_split_items,
            "distinct_warehouses_involved": len(distinct_whs),
            "count_resolved": count_resolved,
            "count_processing": count_processing,
            "count_ignored": count_ignored,
            "count_unresolved": count_unresolved
        },
        "items": items
    })


def _active_multi_warehouse_ids(fetch_rows, order_ids):
    result = []
    for offset in range(0, len(order_ids), 500):
        rows = fetch_rows(text("""
            SELECT platform_order_id
            FROM mabang_order_items
            WHERE platform_order_id IN :id_list
              AND (status IS NULL OR status <> '4')
            GROUP BY platform_order_id
            HAVING MIN(stock_warehouse_id) <> MAX(stock_warehouse_id)
        """), {"id_list": tuple(order_ids[offset:offset + 500])})
        result.extend(row[0] for row in rows if row[0])
    return result


def _multi_warehouse_details(fetch_rows, order_ids):
    result = {}
    for offset in range(0, len(order_ids), 200):
        ids = order_ids[offset:offset + 200]
        params = {f"p_id_{index}": order_id for index, order_id in enumerate(ids)}
        placeholders = ", ".join(f":p_id_{index}" for index in range(len(ids)))
        sql = text(f"""
            SELECT i.platform_order_id,
                COUNT(DISTINCT i.stock_warehouse_id) AS wh_count,
                COUNT(1) AS item_count,
                GROUP_CONCAT(DISTINCT CONCAT(IFNULL(i.stock_warehouse_name, '未知仓'), ' [ID:', IFNULL(i.stock_warehouse_id, '-'), ']') SEPARATOR '； ') AS warehouses,
                GROUP_CONCAT(CONCAT(i.stock_sku, ' (', IFNULL(i.stock_warehouse_name, '未知仓'), ') x', i.quantity) SEPARATOR '； ') AS items_summary
            FROM mabang_order_items i
            WHERE i.platform_order_id IN ({placeholders})
              AND (i.status IS NULL OR i.status <> '4')
            GROUP BY i.platform_order_id
        """)
        for row in fetch_rows(sql, params):
            result[row[0]] = {"wh_count": int(row[1] or 0), "item_count": int(row[2] or 0),
                              "warehouses": row[3] or "", "items_summary": row[4] or ""}
    return result


def _multi_warehouse_metadata(r):
    res_status = r[12] or "UNRESOLVED"
    return {
        "platform_order_id": r[0] or "",
        "erp_order_id": r[1] or "",
        "shop_name": r[2] or "",
        "order_status": r[3] or "",
        "order_status_desc": ORDER_STATUS_MAP.get(str(r[3]), str(r[3] or "-")),
        "create_date": r[4].strftime("%Y-%m-%d %H:%M:%S") if r[4] else "",
        "paid_time": r[5].strftime("%Y-%m-%d %H:%M:%S") if r[5] else "",
        "header_warehouse": r[6] or "",
        "header_warehouse_id": r[7] or "",
        "order_fee": str(r[8] or "0.00"),
        "currency_id": r[9] or "",
        "total_quantity": r[10] or 0,
        "track_number": r[11] or "",
        "resolve_status": res_status,
        "resolve_status_desc": RESOLVE_STATUS_MAP.get(res_status, "待处理"),
        "resolution_type": r[13] or "",
        "operator": r[14] or "",
        "latest_operator": r[14] or "",
        "remark": r[15] or "",
        "latest_remark": r[15] or "",
        "resolved_at": r[16].strftime("%Y-%m-%d %H:%M:%S") if r[16] else ""
    }


def _query_mabang_order_wh_mismatch(
    db: Session,
    start_time: Optional[str],
    end_time: Optional[str],
    order_id: Optional[str],
    shop_name: Optional[str],
    order_status: Optional[str],
    page: int,
    page_size: int,
    capture_export: bool = False,
) -> Dict[str, Any]:
    """
    监控场景 2: 马帮销售订单 - 订单头与明细发货仓不一致
    """
    bind_params: Dict[str, Any] = {}
    where_clauses: List[str] = [
        "o_sub.shipping_warehouse IS NOT NULL",
        "o_sub.shipping_warehouse != ''"
    ]

    parsed_ids = _parse_order_ids(order_id)
    if parsed_ids:
        if len(parsed_ids) == 1:
            where_clauses.append("(o_sub.platform_order_id = :single_id OR o_sub.erp_order_id = :single_id)")
            bind_params["single_id"] = parsed_ids[0]
        else:
            chunk_size = 500
            chunk_clauses = []
            for idx, i in enumerate(range(0, len(parsed_ids), chunk_size)):
                p_chunk = tuple(parsed_ids[i : i + chunk_size])
                param_key = f"id_list_{idx}"
                chunk_clauses.append(f"(o_sub.platform_order_id IN :{param_key} OR o_sub.erp_order_id IN :{param_key})")
                bind_params[param_key] = p_chunk
            where_clauses.append(f"({' OR '.join(chunk_clauses)})")
    else:
        st_clean, et_clean = _validate_date_range(
            start_time=start_time,
            end_time=end_time,
            max_days=31,
            scenario_desc="订单头与明细发货仓不一致监控"
        )
        where_clauses.append("o_sub.create_date >= :start_time")
        bind_params["start_time"] = st_clean
        where_clauses.append("o_sub.create_date <= :end_time")
        bind_params["end_time"] = et_clean

    if shop_name and shop_name.strip():
        where_clauses.append("o_sub.shop_name = :shop_name")
        bind_params["shop_name"] = shop_name.strip()

    if order_status and order_status.strip():
        where_clauses.append("o_sub.order_status = :order_status")
        bind_params["order_status"] = order_status.strip()

    # 存在明细的仓与头表仓不匹配
    where_clauses.append("""EXISTS (
        SELECT 1 FROM mabang_order_items i
        WHERE i.platform_order_id = o_sub.platform_order_id
          AND (i.status IS NULL OR i.status <> '4')
          AND i.stock_warehouse_name IS NOT NULL
          AND i.stock_warehouse_name != ''
          AND i.stock_warehouse_name != o_sub.shipping_warehouse
    )""")

    sub_where_sql = " AND ".join(where_clauses)

    count_sql = text(f"SELECT COUNT(1) FROM mabang_orders o_sub WHERE {sub_where_sql}")
    total_orders = db.execute(count_sql, bind_params).scalar() or 0

    if total_orders == 0:
        return _attach_report_export({
            "status": "success",
            "scenario_id": "mabang_order_wh_mismatch",
            "total": 0,
            "page": page,
            "page_size": page_size,
            "summary": {"total_orders": 0},
            "items": []
        }, [], capture_export)

    offset = (page - 1) * page_size
    bind_params["limit"] = page_size
    bind_params["offset"] = offset

    page_id_sql = text(f"""
        SELECT o_sub.platform_order_id
        FROM mabang_orders o_sub
        WHERE {sub_where_sql}
        ORDER BY o_sub.create_date DESC
        LIMIT :limit OFFSET :offset
    """)
    id_rows = db.execute(page_id_sql, bind_params).fetchall()
    target_order_ids = [r[0] for r in id_rows if r[0]]

    id_placeholders = ", ".join([f":id_{idx}" for idx in range(len(target_order_ids))])
    detail_params = {f"id_{idx}": oid for idx, oid in enumerate(target_order_ids)}

    data_sql = text(f"""
        SELECT 
            o.platform_order_id,
            o.erp_order_id,
            o.shop_name,
            o.order_status,
            o.create_date,
            o.shipping_warehouse AS header_warehouse,
            agg.item_warehouses
        FROM mabang_orders o
        INNER JOIN (
            SELECT 
                i.platform_order_id,
                GROUP_CONCAT(DISTINCT i.stock_warehouse_name SEPARATOR '； ') AS item_warehouses
            FROM mabang_order_items i
            WHERE i.platform_order_id IN ({id_placeholders})
              AND (i.status IS NULL OR i.status <> '4')
            GROUP BY i.platform_order_id
        ) agg ON o.platform_order_id = agg.platform_order_id
        WHERE o.platform_order_id IN ({id_placeholders})
        ORDER BY o.create_date DESC
    """)

    rows = db.execute(data_sql, detail_params).fetchall() if target_order_ids else []
    items = []
    for r in rows:
        c_date = r[4].strftime("%Y-%m-%d %H:%M:%S") if r[4] else ""
        items.append({
            "platform_order_id": r[0] or "",
            "erp_order_id": r[1] or "",
            "shop_name": r[2] or "",
            "order_status_desc": ORDER_STATUS_MAP.get(str(r[3]), str(r[3] or "-")),
            "create_date": c_date,
            "header_warehouse": r[5] or "",
            "item_warehouses": r[6] or ""
        })

    all_keys = []
    if capture_export or parsed_ids or total_orders <= 2000:
        clean_params = {k: v for k, v in bind_params.items() if k not in ('limit', 'offset')}
        limit_sql = "" if capture_export else " LIMIT 2000"
        all_key_sql = text(f"SELECT o_sub.platform_order_id FROM mabang_orders o_sub WHERE {sub_where_sql} ORDER BY o_sub.create_date DESC, o_sub.platform_order_id DESC{limit_sql}")
        all_keys = [r[0] for r in db.execute(all_key_sql, clean_params).fetchall() if r[0]]

    displayed = {item["platform_order_id"]: item for item in items}
    export_rows = [displayed.get(key) or {"platform_order_id": key} for key in all_keys]
    return _attach_report_export({
        "status": "success",
        "scenario_id": "mabang_order_wh_mismatch",
        "total": total_orders,
        "page": page,
        "page_size": page_size,
        "all_business_keys": all_keys[:2000],
        "summary": {"total_orders": total_orders},
        "items": items
    }, export_rows, capture_export, displayed)


def _query_mabang_return_uninspected(
    db: Session,
    start_time: Optional[str],
    end_time: Optional[str],
    order_id: Optional[str],
    page: int,
    page_size: int,
    capture_export: bool = False,
) -> Dict[str, Any]:
    """
    监控场景 3: 马帮退货单已退回超48小时未完成验货入库
    """
    bind_params: Dict[str, Any] = {}
    where_clauses: List[str] = [
        "return_status = '1'",     # 待处理
        "is_return = '2'",         # 已退回
        "update_time < DATE_SUB(NOW(), INTERVAL 48 HOUR)"
    ]

    parsed_ids = _parse_order_ids(order_id)
    if parsed_ids:
        if len(parsed_ids) == 1:
            where_clauses.append("(platform_order_id = :single_id OR erp_order_id = :single_id OR return_order_id = :single_id)")
            bind_params["single_id"] = parsed_ids[0]
        else:
            chunk_size = 500
            chunk_clauses = []
            for idx, i in enumerate(range(0, len(parsed_ids), chunk_size)):
                p_chunk = tuple(parsed_ids[i : i + chunk_size])
                param_key = f"id_list_{idx}"
                chunk_clauses.append(f"(platform_order_id IN :{param_key} OR erp_order_id IN :{param_key} OR return_order_id IN :{param_key})")
                bind_params[param_key] = p_chunk
            where_clauses.append(f"({' OR '.join(chunk_clauses)})")
    else:
        if start_time:
            st = start_time.strip()
            if len(st) == 10:
                st += " 00:00:00"
            where_clauses.append("update_time >= :start_time")
            bind_params["start_time"] = st
        if end_time:
            et = end_time.strip()
            if len(et) == 10:
                et += " 23:59:59"
            where_clauses.append("update_time <= :end_time")
            bind_params["end_time"] = et

    where_sql = " AND ".join(where_clauses)
    count_sql = text(f"SELECT COUNT(1) FROM mabang_return_orders WHERE {where_sql}")
    total = db.execute(count_sql, bind_params).scalar() or 0

    if total == 0:
        return _attach_report_export({
            "status": "success",
            "scenario_id": "mabang_return_uninspected",
            "total": 0,
            "page": page,
            "page_size": page_size,
            "summary": {"total_orders": 0},
            "items": []
        }, [], capture_export)

    offset = (page - 1) * page_size
    bind_params["limit"] = page_size
    bind_params["offset"] = offset

    data_sql = text(f"""
        SELECT 
            return_order_id,
            platform_order_id,
            erp_order_id,
            warehouse_name,
            express_name,
            express_id,
            TIMESTAMPDIFF(HOUR, update_time, NOW()) AS delay_hours,
            create_time,
            update_time
        FROM mabang_return_orders
        WHERE {where_sql}
        ORDER BY update_time ASC
        LIMIT :limit OFFSET :offset
    """)

    rows = db.execute(data_sql, bind_params).fetchall()
    items = []
    for r in rows:
        items.append({
            "return_order_id": r[0] or "",
            "platform_order_id": r[1] or "",
            "erp_order_id": r[2] or "",
            "warehouse_name": r[3] or "",
            "express_name": r[4] or "",
            "express_id": r[5] or "",
            "delay_hours": int(r[6] or 0),
            "create_time": r[7].strftime("%Y-%m-%d %H:%M:%S") if r[7] else "",
            "update_time": r[8].strftime("%Y-%m-%d %H:%M:%S") if r[8] else ""
        })

    all_keys = []
    if capture_export or parsed_ids or total <= 2000:
        clean_params = {k: v for k, v in bind_params.items() if k not in ('limit', 'offset')}
        limit_sql = "" if capture_export else " LIMIT 2000"
        all_key_sql = text(f"SELECT return_order_id FROM mabang_return_orders WHERE {where_sql} ORDER BY update_time, return_order_id{limit_sql}")
        all_keys = [r[0] for r in db.execute(all_key_sql, clean_params).fetchall() if r[0]]

    displayed = {item["return_order_id"]: item for item in items}
    export_rows = [displayed.get(key) or {"return_order_id": key} for key in all_keys]
    return _attach_report_export({
        "status": "success",
        "scenario_id": "mabang_return_uninspected",
        "total": total,
        "page": page,
        "page_size": page_size,
        "all_business_keys": all_keys[:2000],
        "summary": {"total_orders": total},
        "items": items
    }, export_rows, capture_export, displayed)


def _attach_report_export(result, rows, enabled, detailed_ids=()):
    if enabled:
        result["export_token"] = save_report_snapshot(result["scenario_id"], rows, detailed_ids)
    return result


@router.get("/mabang-order-items/{platform_order_id}")
def get_order_items_detail(platform_order_id: str, db: Session = Depends(get_db)):
    """
    获取某平台订单非作废明细商品及其所在仓库、储位与数量，同时富化头部信息
    """
    order = db.query(MabangOrder).filter(
        MabangOrder.platform_order_id == platform_order_id
    ).first()

    items = db.query(MabangOrderItem).filter(
        MabangOrderItem.platform_order_id == platform_order_id,
        or_(MabangOrderItem.status.is_(None), MabangOrderItem.status != '4'),
    ).all()

    res = []
    wh_map = {}
    for it in items:
        wh_id = it.stock_warehouse_id or "0"
        wh_name = it.stock_warehouse_name or "未分配仓库"
        if wh_id not in wh_map:
            wh_map[wh_id] = {
                "warehouse_id": wh_id,
                "warehouse_name": wh_name,
                "item_count": 0,
                "total_quantity": 0
            }
        wh_map[wh_id]["item_count"] += 1
        wh_map[wh_id]["total_quantity"] += (it.quantity or 0)

        res.append({
            "id": it.id,
            "platform_order_id": it.platform_order_id,
            "erp_order_id": it.erp_order_id or "",
            "stock_sku": it.stock_sku or "",
            "platform_sku": it.platform_sku or "",
            "title": it.title or it.origin_title or "",
            "stock_warehouse_id": it.stock_warehouse_id or "",
            "stock_warehouse_name": it.stock_warehouse_name or "",
            "grid_code": it.stock_grid or "",
            "quantity": it.quantity or 0,
            "item_price": it.sell_price or "0.00",
            "picture_url": it.picture_url or ""
        })

    order_info = {}
    if order:
        order_info = {
            "platform_order_id": order.platform_order_id,
            "erp_order_id": order.erp_order_id or "",
            "shop_name": order.shop_name or "",
            "order_status": order.order_status or "",
            "shipping_warehouse": order.shipping_warehouse or "",
            "shipping_warehouse_id": order.shipping_warehouse_id or "",
            "buyer_name": order.buyer_name or "",
            "track_number": order.track_number or "",
            "create_date": order.create_date.strftime("%Y-%m-%d %H:%M:%S") if order.create_date else "",
            "paid_time": order.paid_time.strftime("%Y-%m-%d %H:%M:%S") if order.paid_time else ""
        }

    return {
        "status": "success",
        "code": 200,
        "platform_order_id": platform_order_id,
        "order": order_info,
        "distinct_warehouses": list(wh_map.values()),
        "total": len(res),
        "items": res,
        "data": res
    }


@router.post("/resolution/mark")
def mark_scenario_resolution(
    req: MarkScenarioResolutionRequest,
    db: Session = Depends(get_db)
):
    """
    更新/标记单条监控异常数据的处理状态并写入历史流水日志
    """
    scenario_id = req.scenario_id.strip()
    business_key = req.business_key.strip()
    resolve_status = req.resolve_status.strip().upper()
    if resolve_status not in RESOLVE_STATUS_MAP:
        raise HTTPException(status_code=400, detail=f"非法的处理状态: {resolve_status}，可选: UNRESOLVED, PROCESSING, RESOLVED, IGNORED")

    now = datetime.now()
    operator = (req.operator or "admin").strip()
    remark = (req.remark or "").strip()
    resolution_type = (req.resolution_type or "").strip()

    # 1. 查找是否存在主记录
    record = db.query(ScenarioMonitorResolution).filter(
        ScenarioMonitorResolution.scenario_id == scenario_id,
        ScenarioMonitorResolution.business_key == business_key
    ).first()

    old_status = "UNRESOLVED"
    if record:
        old_status = record.resolve_status
        record.resolve_status = resolve_status
        if req.erp_order_id:
            record.erp_order_id = req.erp_order_id.strip()
        record.resolution_type = resolution_type
        record.operator = operator
        record.remark = remark
        record.resolved_at = now
        record.updated_at = now
    else:
        record = ScenarioMonitorResolution(
            scenario_id=scenario_id,
            business_key=business_key,
            erp_order_id=(req.erp_order_id or "").strip() or None,
            resolve_status=resolve_status,
            resolution_type=resolution_type,
            operator=operator,
            remark=remark,
            resolved_at=now,
            created_at=now,
            updated_at=now
        )
        db.add(record)

    # 2. 写入历史流水日志表
    log = ScenarioMonitorResolutionLog(
        scenario_id=scenario_id,
        business_key=business_key,
        action=resolve_status,
        old_resolve_status=old_status,
        new_resolve_status=resolve_status,
        resolution_type=resolution_type,
        operator=operator,
        remark=remark,
        created_at=now
    )
    db.add(log)
    db.commit()

    return {
        "status": "success",
        "code": 200,
        "message": f"处理状态已成功更新为[{RESOLVE_STATUS_MAP.get(resolve_status)}]并记录流水日志",
        "data": {
            "scenario_id": scenario_id,
            "business_key": business_key,
            "resolve_status": resolve_status,
            "resolve_status_desc": RESOLVE_STATUS_MAP.get(resolve_status),
            "operator": operator,
            "remark": remark,
            "resolved_at": now.strftime("%Y-%m-%d %H:%M:%S")
        }
    }


@router.post("/resolution/batch-mark")
def batch_mark_scenario_resolution(
    req: BatchMarkScenarioResolutionRequest,
    db: Session = Depends(get_db)
):
    """
    批量标记监控异常数据的处理状态
    """
    scenario_id = req.scenario_id.strip()
    resolve_status = req.resolve_status.strip().upper()
    if resolve_status not in RESOLVE_STATUS_MAP:
        raise HTTPException(status_code=400, detail=f"非法的处理状态: {resolve_status}")

    if not req.business_keys:
        raise HTTPException(status_code=400, detail="business_keys 不能为空")

    now = datetime.now()
    operator = (req.operator or "admin").strip()
    remark = (req.remark or "批量更新状态").strip()
    resolution_type = (req.resolution_type or "BATCH").strip()

    count = 0
    for b_key in req.business_keys:
        b_key_clean = str(b_key).strip()
        if not b_key_clean:
            continue

        record = db.query(ScenarioMonitorResolution).filter(
            ScenarioMonitorResolution.scenario_id == scenario_id,
            ScenarioMonitorResolution.business_key == b_key_clean
        ).first()

        old_status = "UNRESOLVED"
        if record:
            old_status = record.resolve_status
            record.resolve_status = resolve_status
            record.resolution_type = resolution_type
            record.operator = operator
            record.remark = remark
            record.resolved_at = now
            record.updated_at = now
        else:
            record = ScenarioMonitorResolution(
                scenario_id=scenario_id,
                business_key=b_key_clean,
                resolve_status=resolve_status,
                resolution_type=resolution_type,
                operator=operator,
                remark=remark,
                resolved_at=now,
                created_at=now,
                updated_at=now
            )
            db.add(record)

        log = ScenarioMonitorResolutionLog(
            scenario_id=scenario_id,
            business_key=b_key_clean,
            action=resolve_status,
            old_resolve_status=old_status,
            new_resolve_status=resolve_status,
            resolution_type=resolution_type,
            operator=operator,
            remark=remark,
            created_at=now
        )
        db.add(log)
        count += 1

    db.commit()
    return {
        "status": "success",
        "code": 200,
        "message": f"成功批量标记 {count} 条单据为[{RESOLVE_STATUS_MAP.get(resolve_status)}]",
        "count": count,
        "data": {
            "count": count,
            "success_count": count
        }
    }


@router.get("/resolution/logs")
def get_scenario_resolution_logs(
    scenario_id: str = Query(..., description="监控场景ID"),
    business_key: str = Query(..., description="业务主键/平台单号"),
    limit: int = Query(100, ge=1, le=500, description="最大返回日志条数"),
    db: Session = Depends(get_db)
):
    """
    获取某单据在当前监控场景下的所有历史处理日志流水
    """
    scen_clean = str(scenario_id).strip() if scenario_id and not isinstance(scenario_id, type(Query)) else "mabang_order_multi_warehouse"
    key_clean = str(business_key).strip() if business_key and not isinstance(business_key, type(Query)) else ""
    limit_val = int(limit) if isinstance(limit, (int, str)) and str(limit).isdigit() else 100

    # 查询当前最新标记
    current_rec = db.query(ScenarioMonitorResolution).filter(
        ScenarioMonitorResolution.scenario_id == scen_clean,
        ScenarioMonitorResolution.business_key == key_clean
    ).first()

    current_info = {
        "scenario_id": scen_clean,
        "business_key": key_clean,
        "resolve_status": current_rec.resolve_status if current_rec else "UNRESOLVED",
        "resolve_status_desc": RESOLVE_STATUS_MAP.get(current_rec.resolve_status, "待处理") if current_rec else "待处理",
        "resolution_type": current_rec.resolution_type if current_rec else "",
        "operator": current_rec.operator if current_rec else "",
        "remark": current_rec.remark if current_rec else "",
        "resolved_at": current_rec.resolved_at.strftime("%Y-%m-%d %H:%M:%S") if (current_rec and current_rec.resolved_at) else ""
    }

    logs = db.query(ScenarioMonitorResolutionLog).filter(
        ScenarioMonitorResolutionLog.scenario_id == scen_clean,
        ScenarioMonitorResolutionLog.business_key == key_clean
    ).order_by(ScenarioMonitorResolutionLog.created_at.desc()).limit(limit_val).all()

    log_list = []
    for l in logs:
        log_list.append({
            "id": l.id,
            "action": l.action,
            "old_resolve_status": l.old_resolve_status or "UNRESOLVED",
            "old_resolve_status_desc": RESOLVE_STATUS_MAP.get(l.old_resolve_status, "待处理"),
            "new_resolve_status": l.new_resolve_status,
            "new_resolve_status_desc": RESOLVE_STATUS_MAP.get(l.new_resolve_status, l.new_resolve_status),
            "resolution_type": l.resolution_type or "",
            "operator": l.operator or "admin",
            "remark": l.remark or "",
            "created_at": l.created_at.strftime("%Y-%m-%d %H:%M:%S") if l.created_at else ""
        })

    return {
        "status": "success",
        "code": 200,
        "current": current_info,
        "total": len(log_list),
        "logs": log_list,
        "data": log_list
    }


def _export_snapshot_rows(snapshot, db):
    scenario = snapshot["scenario_id"]
    key_field = "return_order_id" if scenario == "mabang_return_uninspected" else "platform_order_id"
    detailed = set(snapshot.get("detailed_order_ids", []))
    missing_ids = [row[key_field] for row in snapshot["rows"] if row[key_field] not in detailed]
    fetched = {}
    if scenario == "mabang_order_multi_warehouse":
        fetched = _multi_warehouse_details(lambda sql, params: db.execute(sql, params).fetchall(), missing_ids)
    else:
        for offset in range(0, len(missing_ids), 200):
            ids = missing_ids[offset:offset + 200]
            params = {f"id_{index}": value for index, value in enumerate(ids)}
            placeholders = ", ".join(f":{key}" for key in params)
            if scenario == "mabang_order_wh_mismatch":
                sql = text(f"""
                    SELECT o.platform_order_id, o.erp_order_id, o.shop_name, o.order_status,
                        o.create_date, o.shipping_warehouse AS header_warehouse,
                        (SELECT GROUP_CONCAT(DISTINCT i.stock_warehouse_name SEPARATOR '； ')
                         FROM mabang_order_items i WHERE i.platform_order_id=o.platform_order_id
                           AND (i.status IS NULL OR i.status <> '4')) AS item_warehouses
                    FROM mabang_orders o WHERE o.platform_order_id IN ({placeholders})
                """)
            elif scenario == "mabang_return_uninspected":
                sql = text(f"""
                    SELECT return_order_id, platform_order_id, erp_order_id, warehouse_name,
                        express_name, express_id, TIMESTAMPDIFF(HOUR, update_time, NOW()) AS delay_hours,
                        create_time, update_time
                    FROM mabang_return_orders WHERE return_order_id IN ({placeholders})
                """)
            else:
                raise HTTPException(400, "不支持的报表场景，请重新查询")
            for row in db.execute(sql, params).mappings():
                item = dict(row)
                if "order_status" in item:
                    item["order_status_desc"] = ORDER_STATUS_MAP.get(str(item["order_status"]), str(item["order_status"] or "-"))
                fetched[item[key_field]] = item
    for row in snapshot["rows"]:
        key = row[key_field]
        if key in detailed:
            yield row
        else:
            if key not in fetched:
                raise HTTPException(409, "部分订单已变更或删除，请刷新查询后再导出")
            yield {**row, **fetched[key]}


REPORT_CSV_COLUMNS = {
    "mabang_order_multi_warehouse": [
        ("平台订单号", "platform_order_id"), ("ERP订单号", "erp_order_id"), ("店铺名称", "shop_name"),
        ("订单状态", "order_status_desc"), ("下单时间", "create_date"), ("头表发货仓", "header_warehouse"),
        ("明细涉及仓库数", "wh_count"), ("明细仓库分布", "warehouses"), ("商品明细分布", "items_summary"),
        ("主运单号", "track_number"), ("处理状态", "resolve_status_desc"), ("最新处理人", "operator"),
        ("最新处理时间", "resolved_at"), ("最新处理说明/日志", "remark"),
    ],
    "mabang_order_wh_mismatch": [
        ("平台订单号", "platform_order_id"), ("ERP订单号", "erp_order_id"), ("店铺名称", "shop_name"),
        ("订单状态", "order_status_desc"), ("下单时间", "create_date"), ("头表发货仓", "header_warehouse"),
        ("明细发货仓", "item_warehouses"),
    ],
    "mabang_return_uninspected": [
        ("退货单号", "return_order_id"), ("平台订单号", "platform_order_id"), ("ERP订单号", "erp_order_id"),
        ("仓库", "warehouse_name"), ("物流公司", "express_name"), ("运单号", "express_id"),
        ("延迟小时", "delay_hours"), ("创建时间", "create_time"), ("更新时间", "update_time"),
    ],
}


@router.get("/export")
def export_scenario_report(export_token: Optional[str] = Query(None), db: Session = Depends(get_db)):
    token = _clean_str_param(export_token)
    if not token:
        raise HTTPException(400, "请先完成报表查询，再导出当前结果")
    snapshot = load_report_snapshot(token)
    columns = REPORT_CSV_COLUMNS.get(snapshot["scenario_id"])
    if not columns:
        raise HTTPException(400, "不支持的报表场景，请重新查询")
    try:
        items = list(_export_snapshot_rows(snapshot, db))
    except HTTPException:
        raise
    except Exception:
        logger.exception("Scenario snapshot detail export failed")
        raise HTTPException(503, "导出明细读取失败，请稍后重试") from None

    def cell(value):
        if isinstance(value, datetime):
            return value.strftime("%Y-%m-%d %H:%M:%S")
        if isinstance(value, str) and value.lstrip().startswith(("=", "+", "-", "@")):
            return "'" + value
        return value

    def iter_csv():
        output = io.StringIO(newline="")
        writer = csv.writer(output)
        yield '\ufeff'
        writer.writerow([label for label, _ in columns])
        yield output.getvalue()
        for item in items:
            output.seek(0)
            output.truncate(0)
            writer.writerow([cell(item.get(field, "")) for _, field in columns])
            yield output.getvalue()

    filename = f"monitor_report_{snapshot['scenario_id']}_{datetime.now():%Y%m%d%H%M%S}.csv"
    return StreamingResponse(iter_csv(), media_type="text/csv; charset=utf-8", headers={
        "Content-Disposition": f'attachment; filename="{filename}"',
    })
