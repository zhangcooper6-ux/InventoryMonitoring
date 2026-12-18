import sys, os
sys.path.insert(0, os.path.abspath("."))
from core.database import SessionLocal
from sqlalchemy import text

db = SessionLocal()

sql = """
EXPLAIN
SELECT 
    msl.code, msl.stock_sku, SUM(msl.quantity)
FROM mabang_storage_logs msl
WHERE msl.ptype = '16'
  AND msl.time_created >= '2026-10-01 00:00:00'
GROUP BY msl.code, msl.stock_sku
"""

res = db.execute(text(sql)).fetchall()
for r in res:
    print(r)
