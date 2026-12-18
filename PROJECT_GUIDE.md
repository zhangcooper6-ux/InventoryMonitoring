# 项目实现导读与迭代定位

2026-11-13 补充：已接入 Locad 库存、商品主档、退货订单和退货增量水位线任务，独立使用 `LOCAD / SUP_LOCAD_01`。实现和验证见 [库存商品接入说明](docs/LOCAD_INTEGRATION.md) 与 [退货接入说明](docs/LOCAD_RETURNS.md)。下文其余内容保留 2026-11-11 梳理基线。

本文依据当前代码梳理，基线提交为 `b5b3831`，梳理日期为 2026-11-11。用于后续需求讨论、影响范围判断和代码定位。业务实现以代码及实际接口契约为准，README 中部分描述已经滞后。

本次未连接业务数据库、未调用外部仓储或马帮接口、未启动调度任务。下述实现说明来自代码阅读；检查结果和待核实事项分别列在文末。

## 1. 系统整体如何工作

这是一个单体库存与退货运营控制台：FastAPI 同时提供前端页面和 API，SQLAlchemy/PyMySQL 连接 MySQL，APScheduler 在 Web 进程内执行定时任务。前端为原生 HTML、Bootstrap、FontAwesome 和 JavaScript，无 Node 构建过程。

```mermaid
flowchart TD
    UI[原生 JS 多页签控制台] --> API[FastAPI 三组路由]
    JOB[APScheduler / 手工后台线程] --> SERVICE[同步 / 库存核对 / 退货补偿 / 退货对账]
    API --> SERVICE
    API --> DB[(MySQL 本地镜像、规则、审计和处理标记)]
    SERVICE --> DB
    SERVICE --> ADAPTER[AdapterFactory]
    ADAPTER --> MB[马帮 ERP API]
    ADAPTER --> YC[元仓 API]
    ADAPTER --> ZTO[中通亚太 API]
    XLSX[中通销售退仓单 XLSX] --> SERVICE
```

日常列表和库存核对主要查询本地镜像。库存同步、单据同步、元仓订单信息富化、退货推单、验货入库才会访问外部系统。部分下拉选项也会调用外部仓库接口，因此不能把所有 GET 请求都视为完全本地查询。

## 2. 入口、配置与运行方式

- `main.py`：创建应用、注册路由、挂载 `/static`，根路径返回 `static/index.html`。
- 启动生命周期创建守护线程执行 `Base.metadata.create_all()` 和 `init_db_schema()`，主线程随即初始化调度器，不等待建表完成。数据库初始化失败只记日志，Web 启动不代表数据库已经可用。
- `config/settings.py`：在导入时读取 `config/config.yaml`，通过 Pydantic 解析为全局 `settings`。文件缺失时会生成默认配置。
- YAML 保存数据库连接、外部系统配置和调度开关；MySQL 的 `system_configs` 保存同步水位线、起始基准时间和部分动态参数。
- `core/database.py`：全局连接池和 `SessionLocal`；请求通过 `get_db()` 获取会话并在结束时关闭。服务内部按业务步骤提交事务。
- 当前没有 Alembic 迁移体系。`create_all()` 创建缺失表，现有字段变更只在 `init_db_schema()` 中做了少量补丁，新模型字段和索引不会自动完整迁移到旧表。
- 当前配置端口为 `8300`，调度总开关为关闭。Windows 脚本优先使用 `venv/Scripts/python.exe`，Linux 使用 `start.sh` 管理进程。
- `main.py` 中 Uvicorn 固定使用 `reload=True`；`settings.debug` 不控制这个参数。README 中的默认端口 8000 与当前代码、脚本不同。

## 3. 代码职责分布

| 文件 / 目录 | 实际职责 |
| --- | --- |
| `adapters/base_adapter.py` | 标准库存、商品和仓库 DTO，以及库存适配器抽象接口 |
| `adapters/factory.py` | 注册并实例化 `MABANG`、`YUANCANG`、`ZTO_AP` |
| `adapters/mabang_adapter.py` | 马帮签名、库存、主档、销售/退货/盘点单、货件、流水、创建退货和验货入库 |
| `adapters/yuancang_adapter.py` | 元仓 Token、仓库、库存、商品、退货、出库订单详情、库存动态 |
| `adapters/zto_adapter.py` | 中通签名、商品、仓库和库存；退货数据由 Excel 导入 |
| `services/sync_service.py` | 各类镜像同步、批量保存、水位线、Excel 导入、信息富化和历史赠品补偿 |
| `services/reconcile_service.py` | 按仓库与 SKU 映射计算库存差异，持久化批次和明细 |
| `services/compensation_service.py` | 候选预览、规则巡检、创建退货、验货入库、验货快照与流水核对 |
| `services/mabang_return_reconcile_service.py` | 马帮退货单收货数与实际销退流水核对 |
| `api/config_routes.py` | 配置 CRUD、调度管理、各类水位线管理 |
| `api/reconcile_routes.py` | 数据列表/明细/CSV、手工同步、补偿操作、规则管理、两套退货对账接口 |
| `api/report_routes.py` | 三种场景报表、处理标记与操作日志 |
| `models/entities.py` | 全部 37 张 ORM 表、唯一约束和索引 |
| `scheduler/manager.py` | 19 类任务的包装、注册、重载及状态展示 |
| `static/index.html` | 全部页面、样式、筛选、表格、弹窗、API 调用和交互状态 |
| `scripts/` | 专项 SQL 排查、性能分析和 CSV 导出脚本；部分在导入时直接执行查询 |

路由层包含较多查询、序列化和 CSV 逻辑，并非所有业务都在 service 中。前端也不是独立组件工程，新增功能通常需要同时修改页面 HTML 和后半部分的 JS。

## 4. 数据模型与关联键

| 数据分组 | 表名 |
| --- | --- |
| 配置和映射 | `suppliers`、`warehouse_mappings`、`physical_warehouse_mappings`、`sku_mappings`、`system_configs` |
| 主档 | `mabang_warehouse_master`、`mabang_sku_master`、`target_product` |
| 库存与核对结果 | `mabang_inventory`、`target_inventory`、`reconciliation_batches`、`reconciliation_details` |
| 销售订单 | `mabang_orders`、`mabang_order_items` |
| 盘点单 | `mabang_inventory_order`、`mabang_inventory_order_item` |
| 马帮退货 | `mabang_return_order`、`mabang_return_order_item` |
| 元仓退货 | `yuancang_return_orders`、`yuancang_return_order_details`、`yuancang_return_order_check_details` |
| 中通退货和导入审计 | `zto_return_orders`、`zto_return_order_items`、`zto_return_import_logs` |
| 规则和履约审计 | `return_compensation_rules`、`return_compensation_records` |
| FBA 调拨与配送报告 | `mabang_fba_shipments`、`mabang_fba_shipment_items`、`mabang_fulfilled_shipments` |
| 库存流水 | `mabang_storage_logs`、`yuancang_stock_logs` |
| 验货核对处理记录 | `return_inspection_audit_resolutions`、`return_inspection_audit_resolution_logs` |
| 马帮退货核对处理记录 | `mabang_return_storage_audit_resolutions`、`mabang_return_storage_audit_resolution_logs` |
| 场景监控处理记录 | `scenario_monitor_resolutions`、`scenario_monitor_resolution_logs` |

关键关联约定：

- `mabang_orders.platform_order_id` 唯一，是销售单头、明细与海外仓退货匹配的主要关联键。`erp_order_id` 和 `sales_record_number` 是另外两种单号，不能混用。
- 马帮退货以 `refunds_order_id` 唯一落库，`return_order_id` 是业务退货编号，常见 `THD...`。查询和对账会使用不同编号。
- 马帮流水的 `order_bill_no` 用于关联平台订单，`code` 用于关联业务退货单；`storage_id` 是流水唯一键。
- 元仓退货以 `return_order_sn` 唯一；申请明细和验货明细是两套表。
- 中通退货以 `return_order_no` 唯一，明细按 `(return_order_no, customer_sku)` 唯一，导入文件另有 SHA256 内容哈希。
- 补偿履约按 `(source_system, source_return_sn, platform_order_id)` 唯一，建单状态和验货状态是不同字段。
- 模型关联主要依靠业务字段和手工查询，未声明实际 ORM relationship 或数据库外键关联。变更主键口径时需要追踪所有引用。

## 5. 数据同步机制

### 5.1 库存与主档

`sync_all_active_warehouses()` 的顺序是：

1. 拉取马帮当天有变动的库存，存入公共来源供应商 `SUP_MABANG`。
2. 按启用的仓库映射同步下游仓库存。
3. 补充同步元仓和中通已开通但未被映射覆盖的仓库。
4. 汇总海外仓库存 SKU、映射 SKU 和部分商品主档 SKU，每 50 个 SKU 定向补拉马帮库存，覆盖长期无变动的静态库存。

库存通过 MySQL UPSERT 更新当前镜像，不是按每次同步保留整份历史。当前未见同步后统一清除远端已消失库存记录的机制。每条记录的 `sync_time` 是判断新鲜度的重要依据。

元仓库存保留 `inWarehouse`、`inventory`、`available`、`occupy` 等不同口径。中通将不同库存状态聚合：可用为正品 `ZP`，占用为冻结 `DJ`，储位良品为 `ZP + DJ`，物理在库为所有状态之和。

马帮 SKU 主档支持指定 SKU、游标分页和每 28 天切片；商品和仓库主档同步后也用于补全库存、单据展示名称。

### 5.2 增量水位线

销售订单、马帮退货、元仓退货、马帮流水、元仓库存动态和亚马逊配送报告均有各自的水位线。核心设计是：

1. 固定任务启动时刻作为本轮同步终点。
2. 从强制起点、水位线或初始基准时间确定开始位置。
3. 实际查询起点减去安全缓冲，形成重叠窗口。
4. 按外部接口要求切片并分页抓取，通过唯一键覆盖保存。
5. 窗口报告成功后，把该切片终点写入 `system_configs`，继续下一片。

| 数据类型 | 默认切片 | 默认重叠缓冲 | 入口 |
| --- | --- | --- | --- |
| 马帮销售单 | 1 小时，可由入参/数据库/YAML 覆盖 | 600 秒 | `sync_mabang_orders_incremental_watermark` |
| 马帮退货单 | 6 小时 | 600 秒 | `sync_mabang_return_orders_incremental_watermark` |
| 元仓退货单 | 7 天 | 600 秒 | `sync_yuancang_return_orders_incremental_watermark` |
| 马帮出入库流水 | 5 天 | 1800 秒 | `sync_mabang_storage_logs_incremental_watermark` |
| 元仓库存动态 | 7 天，包含窗口分拆逻辑 | 1800 秒 | `sync_yuancang_stock_logs_incremental_watermark` |
| 亚马逊配送报告 | 12 小时 | 600 秒 | `sync_mabang_fulfilled_shipments_incremental_watermark` |

销售单窗口遍历 1 至 5 五种状态，默认 `can_send=3` 覆盖正常和异常订单；历史同步按天切片。销售单保存采用每批 200 单的小事务：批量 UPSERT 单头、查出旧明细主键后删除、批量插入新明细。遇到 MySQL 1205/1213 锁争用会重试，最后降级逐单保存。

### 5.3 退货数据与信息富化

- 元仓单头、申请明细和验货明细同步保存；明细先删除旧版本再写入新版本。
- 当前元仓良品数量取 `shiftNum`，不良品数量取 `max(0, quantity + abnormalQuantity - shiftNum)`，验货数量单独保留为 `quantity`。
- 元仓退货的店铺、平台和站点通过其出库订单详情接口补全。
- 中通退货通过上传或目录扫描 `.xlsx` 导入，优先读取“销售退仓单”工作表，否则读取工作簿当前活动工作表，按退仓单和 SKU 聚合数量。
- 目录扫描按文件修改时间从旧到新导入，已成功导入且哈希未变化的文件跳过；上传文件可保存到监控目录。
- 中通通过原销售单号关联本地马帮平台单号或交易号补全店铺等信息，当前富化实现未调用马帮远端接口。

## 6. 库存差异核对

入口为 `ReconcileService.execute_reconciliation()`：

1. 创建 `RUNNING` 批次，读取启用的仓库映射。
2. 逻辑仓直接取对应马帮库存；物理仓汇总旗下启用逻辑仓，并支持排除 `REJECTS`、`TRANSIT` 等虚拟仓类型。
3. 同一 SKU 的仓库专属映射优先于通用映射；未配置映射时尝试两端同名 SKU。
4. 海外仓数量乘 `ratio` 后四舍五入，换算到与马帮相同的计量单位。
5. 在库比较优先取海外仓 `in_warehouse`，只有该字段为 `None` 才回退 `inventory`；可用库存另算。
6. 差异量为“马帮 - 海外仓换算后数量”；差异率为 `abs(diff) / max(abs(left), abs(right))`，双零为零。
7. 分为 `MATCHED`、`DIFF`、`ONLY_MABANG`、`ONLY_TARGET`；两端在库和可用均零时视为一致。
8. 持久化核对明细和计数，批次转为 `COMPLETED`；异常时记录 `FAILED`。

待发和占用数量会展示，但当前差异状态的主要判定依据是“在库”和“可用”，不是所有库存字段。

## 7. 退货补偿与验货入库

### 7.1 规则和候选

`return_compensation_rules` 保存规则类型、来源系统、优先级、回溯天数、马帮条件、仓库条件和推单策略。条件及策略以 JSON 文本存储。

- `CREATE_RETURN`：创建退货单。
- `INSPECTION_WAREHOUSE`：对已有退货单确认验货入库。
- 来源包含 `YUANCANG`、`ZTO_AP`、`ALL`、`MABANG_SALES`、`MABANG_RETURN`；历史 `MABANG` 根据条件和类型兼容分流。
- 候选预览在 `preview_candidates()`；自动巡检在 `run_auto_scheduled_compensation()`，两处各有条件构造，新增规则字段需要同步检查。
- 海外仓模式按平台单号关联销售单；重发模式可以按下划线前的原单号匹配。
- 自动规则按优先级降序执行，通常每规则/来源最多取 300 单，并通过履约记录排除已成功项。
- 没有启用的建单规则时会执行硬编码默认规则，筛选已发货、未退货、平台取消、预报成功且元仓完成退货的单据，最多 500 单。因此“禁用全部规则”不等同于停止建单任务。

### 7.2 三条主要执行路径

| 路径 | 数量来源与动作 | 实现 |
| --- | --- | --- |
| 海外仓退货补偿建单 | 按策略取良品上架数、验货数或回退数量，聚合 SKU 后调用 `order-do-return-order` | `compensate_single_order()` |
| 马帮销售单直接建单 | 从本地销售明细提取 SKU 和订购数量，无需海外仓退货单 | `compensate_mabang_order_direct()` |
| 退货确认验货入库 | 从海外仓良品/不良品或马帮退货剩余数量构造差额，调用 `order-inspection-warehouse` | `inspection_warehouse_single_order()` |

建单策略中的 `is_sku_storage` 控制是否同时入库，`is_clear_zero` 控制未退商品清零；退货类别、业务类型和备注也可配置。代码默认数量来源是 `good_shelve_quantity`，不是 README 示例中的验货总数。

通用建单使用成功记录预检查和数据库唯一键防重，记录条件、SKU 快照、返回单号和重试信息；销售单直推成功后还会回写本地 `is_returned=1`。`force_retry` 可以绕过成功记录拦截。代码没有对所有外部写入提供事务性、跨进程的严格一次执行保证。

验货入库会先查马帮线上已入库数量，海外仓模式按差额推送；不良品通过原发货仓反查其不良品仓，并写入 `stockWarehouse`。推送后再次查询线上数量、判断逐项结果，并尝试刷新本地退货明细及单头汇总。

另有历史推广赠品补偿路径 `SyncService.compensate_single_yuancang_return_order_to_mabang()`，主要使用元仓单头上的补偿标记，未统一写入通用履约记录。迭代时要同时考虑这条路径。

## 8. 两套退货对账与处理标记

| 对账页面 | 期望值 | 实际值与关联键 |
| --- | --- | --- |
| 退货验货流水差异排查 | 履约记录的 SKU 快照，区分良品/不良品 | `mabang_storage_logs`，按 `order_bill_no = platform_order_id` 和 SKU 汇总 |
| 退货单与流水对账(良次仓) | 马帮退货明细的已收货数 `quantity1` | `mabang_storage_logs`，按 `code = return_order_id` 和 SKU 汇总 |

两套都筛选销退入库 `ptype='16'`、`ctype='1'`，但关联层级和期望口径不同，结果不能直接当作同一报表比较。良次品仓主要依赖仓库名称关键词识别。

第一套识别多入、少入、良次品仓错位和一致，也展示同一平台单关联多个退货单的情况。第二套还单独识别“退货收货标识为零但实际已有入库流水”。

对账结果各自使用进程内缓存，默认 30 分钟、最多 50 组查询；分页和异常分类在缓存结果中过滤。手工刷新强制重算，更新处理标记会清缓存，不能假设每次翻页都重新查到最新流水。

处理标记保存状态、动作类型、处理数量、操作人和备注，同时追加历史日志；支持恢复未处理和批量处理。此类操作只是本系统记录线下处理结果，不会因选择“手工出库核减”就自动调用马帮扣库存接口。

## 9. 日常场景报表

`api/report_routes.py` 当前定义三种场景：

1. 同一销售单明细包含多个发货仓。
2. 销售单头发货仓与明细发货仓不一致。
3. 退货已退回且超过 48 小时未验货入库。

第一种场景采用按天切片、分批查询候选单号、回表取元信息、仅取当页明细的流程；默认限制日期跨度不超过 31 天。输入具体单号时走定向查询。支持跨页选择结果、处理标记和操作日志。

不同场景支持程度不完全一致：处理状态过滤和完整标记信息主要落实在第一种；场景导出的完整列也仅覆盖第一种，且最多查询 3000 条。第三种 SQL 与当前 ORM 结构不一致，见下文。

## 10. 前端、接口与调度的配合

- 前端有 24 个页签定义，通过 `TAB_DEFINITIONS`、`openOrSwitchTab()`、`switchTab()` 切换已存在的 DOM 面板，调用页签加载函数。
- 前端直接 `fetch('/api/...')`，模块各自管理筛选、分页、勾选、缓存和弹窗状态，未使用统一状态管理库。
- API 分为 `/api/config`、`/api/reconcile`、`/api/reports`；很多响应结构有历史兼容差异，可能是 `items`、`list`、`data.list`，修改时需要核对具体前端消费者。
- CSV 大多通过 `StreamingResponse` 输出 UTF-8 BOM，供 Excel 打开；流式响应不代表查询和计算本身没有先加载全部结果。
- `?view=report`、`?menus=...` 配合 sessionStorage 隐藏菜单和部分操作按钮，属于前端展示隔离；当前代码未实现服务端登录及角色鉴权。
- 定时任务使用独立会话调用 service；手工“立即触发任务”启动守护线程。大量页面同步接口仍直接等待任务执行完成，不是持久化任务队列。
- 调度参数为 `coalesce=True`、`misfire_grace_time=3600`、`max_instances=3`，同一任务允许重叠。手工线程也未统一纳入任务互斥控制。
- 所有调度和缓存依附 Web 进程；扩展多 worker 时需要重新考虑重复调度、缓存一致性和外部写入防重。

## 11. 后续需求的修改位置

| 需求类型 | 通常需要检查的文件 |
| --- | --- |
| 新增列表筛选、字段或导出列 | `static/index.html`、对应 API 查询与 CSV、必要时模型和同步字段 |
| 调整库存比较口径或包装换算 | `reconcile_service.py`、适配器字段映射、SKU/仓库配置 API、前端报表 |
| 新增外部仓系统 | 适配器及工厂、settings、同步保存、调度包装、前端系统选项；退货能力需额外实现 |
| 新增退货规则条件 | 规则编辑 UI、候选请求模型、`preview_candidates()`、自动巡检各来源分支 |
| 调整退货数量或入库策略 | 元仓/中通同步取数、补偿策略、建单和验货函数、审计快照与两套对账 |
| 新增调度任务 | `JobConfig`、`SchedulerConfig`、任务函数、注册、状态元数据、手工触发/开关映射、前端 |
| 新增监控场景 | `SCENARIO_CONFIGS`、查询分派及 SQL、导出、前端列/明细、处理状态与全选逻辑 |
| 调整数据结构 | `models/entities.py`、显式迁移方案、同步和查询代码；不能只依赖 `create_all()` |

## 12. 已确认或需在迭代时核实的事项

以下用于保留当前事实，不包含本次修复：

- **同步失败传播**：`sync_mabang_orders_window()` 遇到非 200 返回只退出当前状态分页，最终仍返回 `success=True`。本次用假适配器模拟五种状态全部失败，仍得到成功结果。上层据此可能继续推进水位线。元仓退货在后续页失败时也有退出后报告成功的逻辑。
- **销售单候选 SQL**：`compensation_service.py:572` 查询 `mabang_order_item` 和 `item_name`，当前模型是 `mabang_order_items` 和 `title`。除非实际库额外提供兼容对象，否则纯马帮销售单候选预览会受影响。
- **超时退货场景 SQL**：`report_routes.py:744` 起使用 `mabang_return_orders`、`is_return`、`erp_order_id` 等字段，当前 ORM 为单数 `mabang_return_order`，对应状态字段也不同，需要实际库核验。
- **规则策略加载**：`compensate_single_order()` 使用 `ReturnCompensationRule` 时模块中未导入该名称，异常被捕获后可能退回默认策略。自动巡检直接传入 policy 的路径与手工只传 rule_code 的路径表现可能不同。
- **规则全停的回退行为**：建单巡检在没有启用规则时会执行默认规则；需要停止自动建单时应同时审视对应任务开关。
- **配置热更新**：系统设置接口重新绑定路由模块的 `settings`，其他模块此前 `from ... import settings` 的引用和已创建数据库 engine 不会随之全部替换，不能认为所有配置均立即生效。
- **并发与幂等边界**：外部请求成功但本地提交失败、已有未完成记录被并发执行、通用与赠品路径同时执行等情况，不能仅靠本地成功记录预检查保证不会重推。
- **范围与时效**：马帮退货对账取单头有 `LIMIT 15000`；两套对账有 30 分钟缓存；销售单无筛选时总数使用 MySQL 表行数估计。结果数量、实时性和“全部结果”需按具体接口判断。
- **依赖与测试**：中通 Excel 导入需要 `openpyxl`，当前虚拟环境未安装，`requirements.txt` 也未列入。`tests/test_e2e.py` 是向配置数据库写入/删除测试数据再打印结果的脚本，未形成隔离自动断言测试。
- **文档和注释差异**：默认端口、销售单切片时长、补偿数量来源及部分订单状态中文描述不一致；场景 SQL 注释引用的复合索引也没有在当前 ORM 中声明，不能从注释推断实际索引已存在。

## 13. 本次检查结果与边界

- 对 33 个 Python 文件进行了 AST 语法检查，均通过；应用导入和 OpenAPI 生成通过。
- 当前 OpenAPI 有 132 个路径、148 个操作，包含根页面；ORM 注册 37 张表。
- 对 `static/index.html` 的内联 JavaScript 使用 `node --check`，通过。
- 在未进入应用启动生命周期的 ASGI 调用中，`/`、`/openapi.json`、`/api/reports/scenarios`、`/api/config/scheduler-status` 和 Bootstrap JS 均返回 200；调度器未启动、没有注册实际运行任务。
- 使用假适配器核实了销售单窗口失败仍报告成功的行为，检查了差异率的零值、单边库存和负库存示例；均未访问网络或业务数据库。
- 未验证实际 MySQL 表结构、外部权限及数据量、线上接口响应、定时任务运行结果或浏览器完整业务流程。当前配置中的调度总开关关闭。
- 本次只新增本文档，保留原有 `config/config.yaml` 修改，未改动业务代码、配置和业务数据。
