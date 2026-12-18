import sys
sys.path.insert(0, r"d:\InventoryMonitoring")

from datetime import datetime
from core.database import SessionLocal
from models.entities import (
    Supplier, WarehouseMapping, SkuMapping,
    MabangInventory, TargetInventory
)
from services.reconcile_service import ReconcileService

def seed_and_test():
    db = SessionLocal()
    try:
        print("1. 插入供应商数据...")
        supp = db.query(Supplier).filter(Supplier.supplier_code == "SUP_USMILE_01").first()
        if not supp:
            supp = Supplier(
                supplier_code="SUP_USMILE_01",
                supplier_name="Usmile官方旗舰供应商",
                contact_person="张经理",
                contact_phone="13800000000"
            )
            db.add(supp)
            db.commit()

        print("2. 插入仓库映射关系...")
        wh_map = db.query(WarehouseMapping).filter(
            WarehouseMapping.mabang_warehouse_id == "MB_WH_US_01",
            WarehouseMapping.supplier_code == "SUP_USMILE_01"
        ).first()
        if not wh_map:
            wh_map = WarehouseMapping(
                mabang_warehouse_id="MB_WH_US_01",
                mabang_warehouse_name="马帮美东一号仓",
                target_system="YUANCANG",
                target_warehouse_code="001",
                target_warehouse_name="元仓美东直发仓",
                supplier_code="SUP_USMILE_01",
                is_active=1
            )
            db.add(wh_map)
            db.commit()

        print("3. 插入SKU映射表...")
        sku_maps_data = [
            ("MB-ELEC-TOOTHBRUSH-P1", "YC-TB-P100", "声波电动牙刷 Pro 白色版"),
            ("MB-BRUSH-HEAD-3PACK", "YC-HD-3P", "替换刷头 3支装 极光白"),
            ("MB-FLOSSER-PORTABLE", "YC-FL-02", "便携式冲牙器 便携绿"),
            ("MB-DISCONTINUED-ITEM", "YC-OLD-ITEM", "停产老款牙刷"),
        ]
        for mb_sku, tg_sku, name in sku_maps_data:
            exist = db.query(SkuMapping).filter(
                SkuMapping.supplier_code == "SUP_USMILE_01",
                SkuMapping.mabang_sku == mb_sku
            ).first()
            if not exist:
                sm = SkuMapping(
                    supplier_code="SUP_USMILE_01",
                    mabang_sku=mb_sku,
                    target_system="YUANCANG",
                    target_sku=tg_sku,
                    sku_name=name,
                    ratio=1.0,
                    is_active=1
                )
                db.add(sm)
        db.commit()

        print("4. 模拟写入马帮与下游元仓库存快照 (构造差异与一致场景)...")
        # 清除旧测试库存
        db.query(MabangInventory).filter(MabangInventory.supplier_code == "SUP_USMILE_01").delete()
        db.query(TargetInventory).filter(TargetInventory.supplier_code == "SUP_USMILE_01").delete()
        db.commit()

        # 马帮库存数据
        mb_items = [
            # 差异场景 1: 马帮在库500，元仓在库450
            MabangInventory(supplier_code="SUP_USMILE_01", warehouse_id="MB_WH_US_01", warehouse_name="马帮美东一号仓", sku="MB-ELEC-TOOTHBRUSH-P1", sku_name="声波电动牙刷 Pro 白色版", stock_quantity=500, waiting_quantity=50, available_quantity=450),
            # 一致场景 2: 马帮与元仓库存完全一致 1200
            MabangInventory(supplier_code="SUP_USMILE_01", warehouse_id="MB_WH_US_01", warehouse_name="马帮美东一号仓", sku="MB-BRUSH-HEAD-3PACK", sku_name="替换刷头 3支装 极光白", stock_quantity=1200, waiting_quantity=100, available_quantity=1100),
            # 差异场景 3: 仅马帮有 (元仓未入库)
            MabangInventory(supplier_code="SUP_USMILE_01", warehouse_id="MB_WH_US_01", warehouse_name="马帮美东一号仓", sku="MB-FLOSSER-PORTABLE", sku_name="便携式冲牙器 便携绿", stock_quantity=200, waiting_quantity=0, available_quantity=200),
        ]
        db.add_all(mb_items)

        # 元仓库存数据
        tg_items = [
            # 对应 P1: 在库450, 可用400, 占用50
            TargetInventory(supplier_code="SUP_USMILE_01", system_code="YUANCANG", warehouse_code="001", target_sku="YC-TB-P100", sku_name="声波电动牙刷 Pro 白色版", inventory=450, available=400, occupy=50),
            # 对应 刷头: 在库1200, 可用1100, 占用100
            TargetInventory(supplier_code="SUP_USMILE_01", system_code="YUANCANG", warehouse_code="001", target_sku="YC-HD-3P", sku_name="替换刷头 3支装 极光白", inventory=1200, available=1100, occupy=100),
            # 差异场景 4: 仅元仓有 (马帮漏维护或线下直接退回仓储)
            TargetInventory(supplier_code="SUP_USMILE_01", system_code="YUANCANG", warehouse_code="001", target_sku="YC-GIFT-BAG", sku_name="海外仓赠品帆布袋", inventory=88, available=88, occupy=0),
        ]
        db.add_all(tg_items)
        db.commit()

        print("5. 运行核对引擎 (Reconciliation Engine)...")
        recon_service = ReconcileService(db)
        batch = recon_service.execute_reconciliation(trigger_type="MANUAL")
        print(f"核对完成！批次号: {batch.batch_no}")
        print(f"总SKU数: {batch.total_sku_count}, 差异SKU数: {batch.diff_sku_count}, 完全一致SKU数: {batch.match_sku_count}")

        print("\n6. 查询差异明细:")
        from models.entities import ReconciliationDetail
        details = db.query(ReconciliationDetail).filter(ReconciliationDetail.batch_no == batch.batch_no).all()
        for d in details:
            print(f"[{d.diff_status}] 马帮SKU: {d.mabang_sku:<24} ⇄ 海外仓SKU: {d.target_sku:<16} | 马帮在库: {d.mabang_stock_qty:<5} 海外在库: {d.target_inventory_qty:<5} | 差异量: {d.diff_stock_qty:<5} 差异率: {float(d.diff_stock_rate)*100:.2f}%")

    finally:
        db.close()

if __name__ == "__main__":
    seed_and_test()
