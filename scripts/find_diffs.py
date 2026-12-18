import sys, os
sys.path.insert(0, os.path.abspath("."))
from core.database import SessionLocal
from sqlalchemy import text
from collections import defaultdict
import time

db = SessionLocal()

def find_mro_storage_diffs(limit=50, days=30):
    print(f"=== 检索马帮退货订单与出入库流水差异 (近{days}天退货单) ===")
    t0 = time.time()
    
    # 1. 捞取近 N 天有退货动作的退货单 (状态4已完成或退回状态2已退回，或者更新时间较新)
    sql_mro = """
        SELECT 
            mro.return_order_id,
            mro.refunds_order_id,
            mro.platform_order_id,
            mro.shop_name,
            mro.status AS return_order_status,
            mro.return_status AS return_goods_status,
            mro.create_date,
            mro.update_time
        FROM mabang_return_order mro
        WHERE mro.update_time >= DATE_SUB(NOW(), INTERVAL :days DAY)
          AND (mro.return_order_id IS NOT NULL AND mro.return_order_id != '')
        ORDER BY mro.update_time DESC
        LIMIT 500
    """
    orders = db.execute(text(sql_mro), {"days": days}).fetchall()
    print(f"捞取到候选退货单 {len(orders)} 笔，耗时: {time.time()-t0:.2f}s")
    
    if not orders:
        return
        
    ret_ids = [o.return_order_id for o in orders if o.return_order_id]
    ref_ids = [o.refunds_order_id for o in orders if o.refunds_order_id]
    p_ids = [o.platform_order_id for o in orders if o.platform_order_id]
    
    # 2. 批量查退货明细
    t1 = time.time()
    sql_items = """
        SELECT 
            refunds_order_id,
            return_order_id,
            stock_sku,
            quantity AS return_qty,
            quantity1 AS received_qty,
            warehouse_name
        FROM mabang_return_order_item
        WHERE return_order_id IN :ret_ids OR refunds_order_id IN :ref_ids
    """
    items = db.execute(text(sql_items), {"ret_ids": tuple(ret_ids), "ref_ids": tuple(ref_ids)}).fetchall()
    print(f"查出明细 {len(items)} 条，耗时: {time.time()-t1:.2f}s")
    
    # (return_order_id, sku) -> item info
    mro_item_map = defaultdict(dict)
    for it in items:
        key_sn = it.return_order_id or it.refunds_order_id
        mro_item_map[key_sn][it.stock_sku] = {
            "return_qty": int(it.return_qty or 0),
            "received_qty": int(it.received_qty or 0),
            "wh_name": it.warehouse_name or ""
        }
        
    # 3. 批量查出入库流水 (code IN ret_ids OR code IN ref_ids)
    t2 = time.time()
    all_codes = list(set(ret_ids + ref_ids))
    sql_logs = """
        SELECT 
            code,
            order_bill_no,
            stock_sku,
            quantity,
            warehouse_name,
            ctype,
            ptype,
            time_created
        FROM mabang_storage_logs
        WHERE code IN :codes AND ctype = '1'
    """
    logs = db.execute(text(sql_logs), {"codes": tuple(all_codes)}).fetchall()
    print(f"查出关联入库流水 {len(logs)} 条，耗时: {time.time()-t2:.2f}s")
    
    # (code, sku) -> {'good_qty': 0, 'reject_qty': 0, 'warehouses': set()}
    log_stat_map = defaultdict(lambda: {"good_qty": 0, "reject_qty": 0, "warehouses": set()})
    for l in logs:
        is_reject = ("不良" in (l.warehouse_name or ""))
        qty = float(l.quantity or 0)
        st = log_stat_map[(l.code, l.stock_sku)]
        if is_reject:
            st["reject_qty"] += qty
        else:
            st["good_qty"] += qty
        if l.warehouse_name:
            st["warehouses"].add(l.warehouse_name)
            
    # 4. 对比差异
    diff_records = []
    for o in orders:
        sn = o.return_order_id
        sku_items = mro_item_map.get(sn, {})
        if not sku_items and o.refunds_order_id:
            sku_items = mro_item_map.get(o.refunds_order_id, {})
            
        # 收集该单所有出现过的 SKU
        all_skus = set(sku_items.keys())
        for (c, sku) in log_stat_map.keys():
            if c == sn or c == o.refunds_order_id:
                all_skus.add(sku)
                
        for sku in all_skus:
            it_info = sku_items.get(sku, {"return_qty": 0, "received_qty": 0, "wh_name": ""})
            received_qty = it_info["received_qty"]
            return_qty = it_info["return_qty"]
            
            l_info = log_stat_map.get((sn, sku)) or log_stat_map.get((o.refunds_order_id, sku)) or {"good_qty": 0, "reject_qty": 0, "warehouses": set()}
            good_log = l_info["good_qty"]
            rej_log = l_info["reject_qty"]
            total_log = good_log + rej_log
            
            # 判断是否有差异
            # 差异1: 退货单收货数 != 流水总数
            # 差异2: 流水有入库，但退货单收货为0
            # 差异3: 退货单有收货，但流水为0
            if received_qty != total_log:
                diff_records.append({
                    "return_order_id": sn,
                    "refunds_order_id": o.refunds_order_id,
                    "platform_order_id": o.platform_order_id,
                    "shop_name": o.shop_name,
                    "stock_sku": sku,
                    "return_qty": return_qty,
                    "received_qty": received_qty,
                    "good_log_qty": good_log,
                    "reject_log_qty": rej_log,
                    "total_log_qty": total_log,
                    "diff_qty": total_log - received_qty,
                    "return_wh_name": it_info["wh_name"],
                    "log_warehouses": ", ".join(l_info["warehouses"]),
                    "update_time": str(o.update_time or "")
                })
                
    print(f"\n对比完成！在 500 笔抽样退货单中，共发现差异明细 {len(diff_records)} 条：")
    for d in diff_records[:15]:
        print(f"单号: {d['return_order_id']} | SKU: {d['stock_sku']} | 退货数: {d['return_qty']} | 退货单标识收货: {d['received_qty']} | 良品流水: {d['good_log_qty']} | 不良品流水: {d['reject_log_qty']} | 总流水: {d['total_log_qty']} | 差异: {d['diff_qty']} | 流水仓: {d['log_warehouses']}")

if __name__ == "__main__":
    find_mro_storage_diffs()
