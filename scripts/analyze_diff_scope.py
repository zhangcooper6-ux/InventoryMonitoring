import sys, os, time
sys.path.insert(0, os.path.abspath('.'))
from core.database import SessionLocal
from sqlalchemy import text

db = SessionLocal()

print("1. 退货单按创建月份分布:")
r1 = db.execute(text("""
    SELECT 
        DATE_FORMAT(create_date, '%Y-%m') as ym,
        count(*) as cnt,
        sum(case when status = '4' then 1 else 0 end) as status_completed,
        sum(case when return_status = '2' then 1 else 0 end) as return_status_received
    FROM mabang_return_order
    GROUP BY ym
    ORDER BY ym DESC
    LIMIT 12
""")).fetchall()
for row in r1:
    print(" ", row)

print("\n2. 流水 ptype=16 按时间分布:")
r2 = db.execute(text("""
    SELECT 
        DATE_FORMAT(time_created, '%Y-%m') as ym,
        count(*) as cnt
    FROM mabang_storage_logs
    WHERE ptype = '16'
    GROUP BY ym
    ORDER BY ym DESC
    LIMIT 12
""")).fetchall()
for row in r2:
    print(" ", row)
