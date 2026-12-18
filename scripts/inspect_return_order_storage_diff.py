import sys, os
sys.path.insert(0, os.path.abspath("."))
from core.database import SessionLocal
from models.entities import MabangReturnOrder, MabangReturnOrderItem, MabangStorageLog
from sqlalchemy import text
import json

db = SessionLocal()

def inspect_single_order(ret_sn):
    print(f"=== 检查单据 {ret_sn} ===")
    mro = db.query(MabangReturnOrder).filter(
        (MabangReturnOrder.return_order_id == ret_sn) | 
        (MabangReturnOrder.refunds_order_id == ret_sn)
    ).first()
    if not mro:
        print("未找到该退货单")
        return
    print(f"退货单: refunds_order_id={mro.refunds_order_id}, return_order_id={mro.return_order_id}, platform_order_id={mro.platform_order_id}")
    print(f"状态: status={mro.status}, return_status={mro.return_status}, total_return={mro.total_return_quantity}, total_received={mro.total_received_quantity}")
    
    items = db.query(MabangReturnOrderItem).filter(
        (MabangReturnOrderItem.refunds_order_id == mro.refunds_order_id) |
        (MabangReturnOrderItem.return_order_id == mro.return_order_id)
    ).all()
    
    print("\n[马帮退货单明细 (mabang_return_order_item)]:")
    for it in items:
        print(f"  SKU: {it.stock_sku} | 退货数(quantity): {it.quantity} | 标识已收货(quantity1): {it.quantity1} | 发货仓: {it.warehouse_name}")
        if it.raw_data:
            try:
                rd = json.loads(it.raw_data)
                stock_in_item = rd.get("stockInItem", [])
                print(f"    -> raw stockInItem: {stock_in_item}")
            except:
                pass
                
    codes = [ret_sn, mro.return_order_id, mro.refunds_order_id, mro.platform_order_id]
    codes = [c for c in codes if c]
    logs = db.query(MabangStorageLog).filter(
        (MabangStorageLog.code.in_(codes)) | 
        (MabangStorageLog.order_bill_no.in_(codes))
    ).all()
    
    print("\n[关联出入库流水 (mabang_storage_logs)]:")
    for l in logs:
        print(f"  SKU: {l.stock_sku} | ctype: {l.ctype} | ptype: {l.ptype} | 变动数: {l.quantity} | 仓库: {l.warehouse_name} | 单号: {l.code} | 相关单号: {l.order_bill_no} | 时间: {l.time_created}")

if __name__ == "__main__":
    sn = sys.argv[1] if len(sys.argv) > 1 else "THD202610161745304002"
    inspect_single_order(sn)
