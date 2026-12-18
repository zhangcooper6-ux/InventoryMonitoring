import csv

with open('mabang_return_storage_diffs_202610.csv', encoding='utf-8-sig') as f:
    reader = csv.DictReader(f)
    print("=== 场景1: 退货单标识未收货(0件) 但出入库流水已入库明细清单 ===")
    count = 0
    for r in reader:
        rec = float(r['退货单标识收货数'] or 0)
        tot = float(r['出入库流水总入库数'] or 0)
        if rec == 0 and tot > 0:
            count += 1
            sn = r['退货单号'].strip()
            sku = r['SKU'].strip()
            req = r['退货申请数']
            rcv = r['退货单标识收货数']
            good = r['良品仓流水入库数']
            rej = r['不良品仓流水入库数']
            wh = r['出入库流水仓库']
            print(f"{count:02d}. 单号: {sn} | SKU: {sku} | 申请退货: {req} | 退货单标识收货: {rcv} | 良品流水: {good} | 不良品流水: {rej} | 流水仓: {wh}")
