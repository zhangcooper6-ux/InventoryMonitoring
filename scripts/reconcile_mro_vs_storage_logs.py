import sys, os, time, csv
from datetime import datetime
from collections import defaultdict
sys.path.insert(0, os.path.abspath('.'))

from core.database import SessionLocal
from sqlalchemy import text

db = SessionLocal()

def run_reconciliation(start_date="2026-10-01", end_date="2026-10-30", specific_sn=None, output_csv=None):
    print(f"=== 开始核对马帮退货订单收货标识 vs 商品出入库流水 ===")
    print(f"时间范围: {start_date} ~ {end_date}, 指定单号: {specific_sn or '无'}")
    t0 = time.time()
    
    # 1. 查询退货单
    where_mro = []
    params = {}
    if specific_sn:
        where_mro.append("(mro.return_order_id = :sn OR mro.refunds_order_id = :sn OR mro.platform_order_id = :sn)")
        params["sn"] = specific_sn
    else:
        where_mro.append("mro.create_date >= :start_time AND mro.create_date <= :end_time")
        params["start_time"] = f"{start_date} 00:00:00"
        params["end_time"] = f"{end_date} 23:59:59"
        
    sql_mro = f"""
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
        WHERE {' AND '.join(where_mro)}
    """
    orders = db.execute(text(sql_mro), params).fetchall()
    print(f"步骤 1: 检索到退货单 {len(orders)} 笔，耗时 {time.time() - t0:.2f}s")
    if not orders:
        print("未检索到符合条件的退货单。")
        return []
        
    order_dict = {}
    ret_ids = []
    ref_ids = []
    for o in orders:
        if o.return_order_id:
            order_dict[o.return_order_id] = o
            ret_ids.append(o.return_order_id)
        if o.refunds_order_id:
            order_dict[str(o.refunds_order_id)] = o
            ref_ids.append(str(o.refunds_order_id))

    # 2. 批量分段检索退货明细 (每批 1000 个单号)
    t1 = time.time()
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
                quantity,
                quantity1,
                warehouse_name,
                warehouse_code
            FROM mabang_return_order_item
            WHERE return_order_id IN :sub_rets OR refunds_order_id IN :sub_refs
        """
        sub_items = db.execute(text(sql_items), {"sub_rets": tuple(sub_rets), "sub_refs": tuple(sub_refs)}).fetchall()
        items.extend(sub_items)
    print(f"步骤 2: 检索到退货明细 {len(items)} 条，耗时 {time.time() - t1:.2f}s")
    
    # 汇总退货单明细: (return_order_id, sku) -> item
    mro_item_map = defaultdict(lambda: {"return_qty": 0, "received_qty": 0, "warehouse_name": "", "refunds_order_id": ""})
    for it in items:
        sn = it.return_order_id or str(it.refunds_order_id)
        sku = it.stock_sku
        mro_item_map[(sn, sku)]["return_qty"] += int(it.quantity or 0)
        mro_item_map[(sn, sku)]["received_qty"] += int(it.quantity1 or 0)
        mro_item_map[(sn, sku)]["warehouse_name"] = it.warehouse_name or ""
        mro_item_map[(sn, sku)]["refunds_order_id"] = str(it.refunds_order_id or "")

    # 3. 批量分段检索出入库流水 (code IN ret_ids, ctype='1', ptype='16')
    t2 = time.time()
    storage_logs = []
    for i in range(0, len(ret_ids), batch_size):
        sub_rets = ret_ids[i:i+batch_size]
        sql_logs = """
            SELECT 
                code,
                order_bill_no,
                stock_sku,
                quantity,
                warehouse_name,
                time_created
            FROM mabang_storage_logs
            WHERE code IN :sub_rets AND ctype = '1' AND ptype = '16'
        """
        sub_logs = db.execute(text(sql_logs), {"sub_rets": tuple(sub_rets)}).fetchall()
        storage_logs.extend(sub_logs)
    print(f"步骤 3: 检索到销退入库流水 (ptype=16) {len(storage_logs)} 条，耗时 {time.time() - t2:.2f}s")
    
    # 汇总流水: (code, sku) -> good_qty, reject_qty, warehouses, max_time
    storage_map = defaultdict(lambda: {
        "good_qty": 0.0, 
        "reject_qty": 0.0, 
        "warehouses": set(), 
        "latest_time": None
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

    # 4. 逐单据与 SKU 对账比对
    t3 = time.time()
    diff_records = []
    
    # 收集所有的 (order_sn, sku) 对
    all_keys = set(mro_item_map.keys()) | set(storage_map.keys())
    
    # 统计分类计数
    stat_summary = {
        "total_sku_audited": len(all_keys),
        "total_matched": 0,
        "total_diff": 0,
        "STORAGE_GT_RETURN": 0,     # 流水已入库，但退货单未标收货 (例如 quantity1=0 但 流水>0)
        "RETURN_GT_STORAGE": 0,     # 退货单标了已收货，但流水缺失/少于收货数
        "QTY_MISMATCH": 0,          # 数量不相等
        "WAREHOUSE_MISMATCH": 0,    # 总数相等，但良次品仓错位 (例如退货单入发货仓，实际全进不良品仓)
    }
    
    STATUS_MAP = {
        '1': '待处理', '2': '已退款', '3': '已重发', '4': '已完成', '5': '已作废'
    }
    RETURN_STATUS_MAP = {
        '0': '待退回', '1': '退回中', '2': '已退回', '3': '包裹丢失'
    }

    for (sn, sku) in all_keys:
        it = mro_item_map.get((sn, sku), {"return_qty": 0, "received_qty": 0, "warehouse_name": "", "refunds_order_id": ""})
        sl = storage_map.get((sn, sku), {"good_qty": 0.0, "reject_qty": 0.0, "warehouses": set(), "latest_time": None})
        
        o = order_dict.get(sn) or order_dict.get(it["refunds_order_id"])
        
        return_qty = it["return_qty"]
        received_qty = it["received_qty"]
        good_qty = sl["good_qty"]
        reject_qty = sl["reject_qty"]
        total_log_qty = good_qty + reject_qty
        
        diff_qty = total_log_qty - received_qty
        
        # 判断差异类型
        diff_type = None
        diff_desc = ""
        
        if total_log_qty == received_qty:
            # 数量相等，检查良次品仓
            if total_log_qty > 0 and reject_qty > 0 and good_qty == 0:
                # 实际全进不良品仓
                diff_type = "WAREHOUSE_MISMATCH"
                diff_desc = f"入库总数相符({received_qty})，但实际全部入库至不良品仓({', '.join(sl['warehouses'])})"
            elif total_log_qty > 0 and reject_qty > 0 and good_qty > 0:
                diff_type = "WAREHOUSE_MISMATCH"
                diff_desc = f"入库总数相符({received_qty})，但部分进良品({good_qty})、部分进不良品({reject_qty})"
            else:
                stat_summary["total_matched"] += 1
                continue
        elif total_log_qty > received_qty:
            if received_qty == 0:
                diff_type = "STORAGE_GT_RETURN"
                diff_desc = f"退货单收货标识为0(未收货)，但出入库流水已入库{total_log_qty}件(良品:{good_qty}, 不良品:{reject_qty})"
            else:
                diff_type = "STORAGE_GT_RETURN"
                diff_desc = f"流水入库数({total_log_qty}) > 退货单标识收货数({received_qty})，差额+{diff_qty}件"
        elif total_log_qty < received_qty:
            if total_log_qty == 0:
                diff_type = "RETURN_GT_STORAGE"
                diff_desc = f"退货单已标识收货{received_qty}件，但出入库流水完全缺失(0件)"
            else:
                diff_type = "RETURN_GT_STORAGE"
                diff_desc = f"退货单已标识收货{received_qty}件，但流水仅入库{total_log_qty}件，差额-{abs(diff_qty)}件"
        else:
            diff_type = "QTY_MISMATCH"
            diff_desc = f"收货数与流水不一致: 标识={received_qty}, 流水={total_log_qty}"
            
        stat_summary["total_diff"] += 1
        stat_summary[diff_type] = stat_summary.get(diff_type, 0) + 1
        
        diff_records.append({
            "return_order_id": sn,
            "refunds_order_id": o.refunds_order_id if o else it["refunds_order_id"],
            "platform_order_id": o.platform_order_id if o else "",
            "shop_name": o.shop_name if o else "",
            "return_order_status": STATUS_MAP.get(str(o.return_order_status), str(o.return_order_status)) if o else "",
            "return_goods_status": RETURN_STATUS_MAP.get(str(o.return_goods_status), str(o.return_goods_status)) if o else "",
            "stock_sku": sku,
            "return_qty": return_qty,
            "received_qty": received_qty,
            "good_log_qty": good_qty,
            "reject_log_qty": reject_qty,
            "total_log_qty": total_log_qty,
            "diff_qty": diff_qty,
            "diff_type": diff_type,
            "diff_desc": diff_desc,
            "return_warehouse": it["warehouse_name"],
            "log_warehouses": ", ".join(sl["warehouses"]),
            "latest_log_time": str(sl["latest_time"] or ""),
            "create_date": str(o.create_date or "") if o else "",
            "update_time": str(o.update_time or "") if o else ""
        })

    print(f"步骤 4: 对账完成！耗时 {time.time() - t3:.2f}s")
    print(f"\n==================== 核对结果汇总 ====================")
    print(f"核对 SKU 维度项总数: {stat_summary['total_sku_audited']}")
    print(f"完全相符项数: {stat_summary['total_matched']}")
    print(f"存在差异项数: {stat_summary['total_diff']}")
    print(f"  - 流水已入库但退货单未收/少标 (STORAGE_GT_RETURN): {stat_summary['STORAGE_GT_RETURN']}")
    print(f"  - 退货单已标收货但流水缺失/少入 (RETURN_GT_STORAGE): {stat_summary['RETURN_GT_STORAGE']}")
    print(f"  - 数量一致但良次品仓错位 (WAREHOUSE_MISMATCH): {stat_summary['WAREHOUSE_MISMATCH']}")
    print(f"======================================================\n")

    if output_csv:
        output_path = os.path.abspath(output_csv)
        with open(output_path, "w", newline="", encoding="utf-8-sig") as f:
            writer = csv.writer(f)
            writer.writerow([
                "退货单号", "退款单ID", "平台订单号", "店铺名称", "退货状态", "退回状态",
                "SKU", "退货申请数", "退货单标识收货数", "良品仓流水入库数", "不良品仓流水入库数",
                "出入库流水总入库数", "差异数量(流水-标识)", "差异类型", "差异详细描述",
                "退货单发货仓", "出入库流水仓库", "最近流水时间", "退货单创建时间", "退货单更新时间"
            ])
            for r in diff_records:
                writer.writerow([
                    f"\t{r['return_order_id']}",
                    f"\t{r['refunds_order_id']}",
                    f"\t{r['platform_order_id']}",
                    r["shop_name"],
                    r["return_order_status"],
                    r["return_goods_status"],
                    f"\t{r['stock_sku']}",
                    r["return_qty"],
                    r["received_qty"],
                    r["good_log_qty"],
                    r["reject_log_qty"],
                    r["total_log_qty"],
                    r["diff_qty"],
                    r["diff_type"],
                    r["diff_desc"],
                    r["return_warehouse"],
                    r["log_warehouses"],
                    r["latest_log_time"],
                    r["create_date"],
                    r["update_time"]
                ])
        print(f"差异清单已成功导出至: {output_path}")

    return diff_records

if __name__ == "__main__":
    sn = sys.argv[1] if len(sys.argv) > 1 and sys.argv[1] != "ALL" else None
    if sn:
        run_reconciliation(specific_sn=sn)
    else:
        run_reconciliation(start_date="2026-10-01", end_date="2026-10-30", output_csv="mabang_return_storage_diffs_202610.csv")
