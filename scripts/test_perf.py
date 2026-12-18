import sys, os
sys.path.insert(0, os.path.abspath("."))
from core.database import SessionLocal
from sqlalchemy import text
import time

db = SessionLocal()

print("统计退货流水与退货订单明细差异（基于近期数据测试）...")
t0 = time.time()

# 抽样最近 30 天的退货入库流水与退货订单明细比对
sql = """
SELECT 
    msl.code AS return_order_id,
    msl.order_bill_no AS platform_order_id,
    msl.stock_sku,
    SUM(CASE WHEN msl.warehouse_name LIKE '%不良%' THEN msl.quantity ELSE 0 END) AS reject_log_qty,
    SUM(CASE WHEN msl.warehouse_name NOT LIKE '%不良%' THEN msl.quantity ELSE 0 END) AS good_log_qty,
    SUM(msl.quantity) AS total_log_qty,
    MAX(mroi.quantity) AS return_item_qty,
    MAX(mroi.quantity1) AS received_qty,
    MAX(mroi.warehouse_name) AS return_item_wh,
    GROUP_CONCAT(DISTINCT msl.warehouse_name SEPARATOR '; ') AS log_warehouses
FROM mabang_storage_logs msl
LEFT JOIN mabang_return_order_item mroi 
    ON mroi.return_order_id = msl.code 
   AND mroi.stock_sku = msl.stock_sku
WHERE msl.ptype = '16'
  AND msl.time_created >= DATE_SUB(NOW(), INTERVAL 30 DAY)
GROUP BY msl.code, msl.order_bill_no, msl.stock_sku
HAVING (MAX(mroi.quantity1) IS NULL OR MAX(mroi.quantity1) != SUM(msl.quantity))
LIMIT 30;
"""

rows = db.execute(text(sql)).fetchall()
print(f"查询耗时: {time.time()-t0:.2f}s, 找到有差异的记录数: {len(rows)}")
for r in rows[:10]:
    print(f"退货单: {r.return_order_id} | SKU: {r.stock_sku} | 退货单收货数(quantity1): {r.received_qty} | 良品流水: {r.good_log_qty} | 不良品流水: {r.reject_log_qty} | 总流水: {r.total_log_qty} | 流水仓: {r.log_warehouses}")
