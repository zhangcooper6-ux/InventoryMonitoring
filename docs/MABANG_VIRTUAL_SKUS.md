# 马帮虚拟 SKU 关联

## 数据结构

马帮库存 SKU 接口已传入 `showVirtualSku=1`，返回的 `virtualSku` 是字符串数组。
一条库存 SKU 可有多个虚拟编码，单独保存到 `mabang_virtual_skus`，原始 JSON 继续保留。

| 字段 | 含义 |
| --- | --- |
| `id` | 关联记录主键 |
| `master_id` | `mabang_sku_master.id`，外键删除级联 |
| `virtual_sku` | 虚拟编码，最长128字符，MySQL使用大小写敏感排序规则 |
| `created_at` | 首次建立关联的时间 |

`(master_id, virtual_sku)` 唯一约束防止重复，`virtual_sku` 索引支持反查。
不对虚拟编码作全局唯一限制：如果上游将同一编码关联多个主档，完整返回所有关联，
避免静默选取错误商品。关联使用主档ID，不重复存储可能变化的库存编码。

## 同步规则

- 指定SKU、历史和定时增量同步共用主档保存逻辑，主档和虚拟编码在同一事务提交。
- 先锁定主档行，再对关联执行差量增删。未变化编码保留原ID和建立时间，不重复写入。
- 编码只去除首尾空白，保留大小写、内部空格、前导零；空字符串忽略，重复编码去重。
- `virtualSku=[]` 或 `null` 表示清空；字段缺失时保留旧关联，兼容不返回虚拟编码的接口。
- 非数组、数组中非字符串或编码超过128字符时拒绝该条保存，避免误删已有关系。

## 历史补建

应用后台初始化会创建新表并从主档原始报文按ID分批补建，不请求马帮接口。
检查点记录在 `system_configs.mabang_virtual_sku_backfill_v1`，重启可续跑。
补建按主档ID顺序加锁，与实时主档保存串行，避免旧快照覆盖新关联。
每批一次加载已有关系，差量更新后连同检查点提交；原主档报文、同步时间不变。
无效报文记日志并计入 `invalid`，不清空已有关系，修复后可用 `--reset` 重扫。

```powershell
.\venv\Scripts\python.exe -m scripts.backfill_mabang_virtual_skus --batch-size 200
# 修复历史报文后重新核对全部主档
.\venv\Scripts\python.exe -m scripts.backfill_mabang_virtual_skus --reset
```

2026-11-27当前数据库补建：扫描10,504条主档，无无效报文。
原报文包含虚拟编码的主档114条，共357条虚拟编码关联。

## 查询和页面

`GET /api/reconcile/mabang-skus` 保持原字段，新增 `items[].virtual_skus` 数组。
参数 `virtual_sku` 精准反查完整编码（支持内部空格）；原 `keyword/sku_keyword` 综合搜索也包含虚拟SKU。
搜索使用 `EXISTS` 避免一个主档因多个编码重复计数；当页关联一次查询，避免N+1。
主档列表库存SKU下方、详情结构化字段中显示关联编码，新增内容做HTML转义。

独立菜单“马帮虚拟 SKU”（页签 `mabang-virtual-sku`）按每条关联显示虚拟SKU、库存SKU、
商品名称、英文名称和主档同步时间，支持三个字段组合筛选及20/50/100/200条分页。
`GET /api/reconcile/mabang-virtual-skus` 仅联查所需字段，不读取原始报文；
`GET /api/reconcile/mabang-virtual-skus/export` 使用相同筛选导出全部匹配关联，不受分页限制。
CSV含UTF-8 BOM，兼容Excel中文，公式前缀做转义。导出使用最近查询成功的筛选条件，
未提交的输入不会改变导出范围；同一虚拟编码关联多个库存SKU时保留多行。

虚拟SKU、库存SKU筛选均支持批量：以换行、逗号（中英文）、分号（中英文）或制表符分隔，
各自最多500个去重编码。保留编码内部空格和前导零；单个编码模糊查询，多个编码使用
完整编码精确匹配。同字段编码之间取并集，两个字段及名称条件之间取交集。
页面使用 `POST /api/reconcile/mabang-virtual-skus/query` 和 `POST .../export` 传JSON，
避免批量编码造成URL过长；原GET接口保留并使用相同批量解析规则。

```powershell
.\venv\Scripts\python.exe -m unittest tests.test_mabang_virtual_skus -v
```
