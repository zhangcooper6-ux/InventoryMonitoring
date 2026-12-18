# Locad 退货订单

## 入口与来源

- 页面：侧栏“Locad退货订单”，页签键 `locad-return-order`。
- 任务：“Locad退货单增量同步”，配置键 `scheduler.sync_locad_return_orders`，任务 ID `locad_return_orders_sync_job`。
- 来源：`LOCAD / SUP_LOCAD_01 / Brand 3106`，已分配仓库仅接收配置白名单 `2740`。
- 尚未分仓的品牌退货单保留为“尚未分配”，后续刷新分仓信息。若之后被分配到白名单外仓库，只移除其本地镜像。

页面提供单号/运单号批量查询、SKU、仓库状态、仓库、店铺及创建/更新/完成时间筛选；支持分页、平台/仓库两类明细、原始报文、订单和明细CSV导出、增量下载、历史补拉、按单号重拉。界面、数据库时间和同步参数统一为北京时间。

“单号 / 运单号 / Locad ID”支持直接粘贴多行，或通过“批量输入”弹窗录入。换行、空白、英文/中文逗号和分号均可分隔，自动去重，每次最多200个不同编号。单个编号保留模糊匹配，多个编号对原订单号、平台退货单号、仓库退货单号/ID、运单号和Locad ID作精确匹配，混合输入取并集，再与仓库、状态、SKU、时间等条件取交集。分页、数量统计及两种CSV导出共用相同筛选。纯数字超出数据库有符号64位范围时只按文本单号查询，不转换为Locad ID。

2026-12-03批量查询验证：`tests/test_locad_returns.py` 覆盖混合字段、分隔符、去重、数量限制、精确/模糊匹配、分页统计及两种CSV；`node tests/locad_return_bulk_query.cjs` 验证前端计数、弹窗、分页传参、导出和重置。真实业务库只读抽样5个混合编号，查询5单、分页3页、汇总CSV 5行、明细CSV 14行，未修改订单和水位线。Codex Chrome界面验证因窗口控制工具无法恢复最小化窗口而未完成。

## 下载进度

网页下载改为持久化后台任务，接口立即返回任务ID。弹窗每1.2秒查询执行进度，显示真实时间片/单号进度、当前分页处理数、获取数、已提交入库数、跳过数和耗时；上游未提供总量时使用不定进度，不推算订单总量。进度条按时间片或单号计算，不能视作耗时预测。

下载中禁止重复提交，可关闭弹窗在后台继续，列表上的“查看下载进度”可重新打开。刷新页面恢复最近任务。完成后弹窗保留结果，只有全部范围成功才显示“下载完成”；达到分片上限显示“仍有范围待下载”并提供续拉，失败保留错误。同步水位线和事务规则不变。

新增表 `locad_return_downloads` 保存账户范围、请求、状态、进度、结果和时间，无需额外队列服务。执行线程每10秒独立更新心跳，进度写入不提交订单事务；心跳超过3分钟未更新时标记中断，允许幂等重试。进度查询失败时前端继续重试，不显示为完成。进程重启会中断该进程任务，已入库数据保留。

## 上游接口与限制

根据 [官方OpenAPI规范](https://developer.golocad.com/locad.yaml) 和 2026-11-13 真实账号验证：

| 用途 | 方法与路径 |
| --- | --- |
| 列表 | `GET /openapi/v2/return_orders/` |
| 完整详情 | `GET /openapi/v2/return_orders/{id}/` |

列表实际分页结构是 `data.{count,next,results}`。`start_date/end_date` 仅筛选创建时间，格式为 `YYYY-MM-DD:HH:mm:ss`；没有文档支持的更新时间过滤。按 `created_datetime,id` 升序、`limit/offset` 分页。实际传入 `warehouse=2740` 会返回HTTP 500，因此按品牌查询并校验详情仓库。只从 `next` 读取连续offset，不将token转发到返回链接。

每单均调用详情接口，保存完整 `marketplace_return_order` 与 `warehouse_return_order`。两者SKU类型与数量口径可能不同，因此明细分别保存。只有实收数量，接口没有明确的良品/次品拆分。当前功能不向Locad或马帮创建/修改业务单据。

单号重拉使用官方 `search`；纯数字优先按Locad ID读详情，404后才尝试单号搜索，规避真实接口 `search` 对部分ID查不到的情况。`search` 可能模糊匹配多个结果，页面显示实际下载数量。

## 增量水位线

1. 起点依次取当前水位线、已保存的起始基准、首次执行前7天。首次默认基准在网络请求前固定保存，后续失败不会使起点随时间滑动。
2. 固定本轮截止时间，默认24小时一个切片，每片起点向前重叠600秒。默认每轮最多20片；未追平时返回 `has_more/completed_through`，下轮继续。
3. 每页完整详情成功后事务提交；整片所有分页完成后才提交该片水位线。详情失败、分页重复/提前终止、时间窗口外数据或超页数均停止该片推进。此前成功片保留进度，失败片可幂等重试。
4. 新单下载完成后，轮转刷新最多100张未完成/未分仓旧单和50张终态旧单。完成状态包括 `COMPLETED/CANCELLED/EXPIRED`，历史完成单也会持续轮询。按最近刷新尝试时间排序，失败记录独立错误与尝试时间，避免长期阻塞队列。
5. 旧单刷新失败不会回滚已经完成的新单水位线，整轮结果标记失败并列出失败ID，下轮继续轮转重试。旧单越多，单次上限下刷新一轮所需时间越长。
6. 手动下载、定时任务和水位线修改共享进程锁及MySQL账户锁；任务 `max_instances=1`。锁、配置键与唯一键都按供应商和品牌隔离。

创建时间水位线并非更新时间水位线；历史单状态变化依赖上述轮询。首次默认仅覆盖最近7天，更早的单需要历史补拉或设置更早基准并重置。上游若延迟创建并将创建时间回填到重叠缓冲之前，需扩大缓冲或历史补拉。

默认任务每15分钟执行（`*/15 * * * *`，Asia/Shanghai）；实际运行同时要求调度总开关、任务开关和 `locad.enabled` 开启。当前配置的调度总开关保持关闭，单任务开关为开启。

同时修正原调度器从“启动时关闭”切换到“开启”时未启动的问题：重新加载任务时按需启动调度器，关闭状态不会启动或添加任务。

## 配置和存储

- 水位线面板可保存起始基准、缓冲0至7200秒、分片0至168小时（必须大于0）。修改基准不会改变已有水位线，“重置到基准”操作才会重置。
- 定时调度页的Locad任务直接显示“增量同步水位线”“当前水位线”“起始基准”及供应商/系统/品牌，时间为北京时间、按创建时间推进。可刷新或进入配置/重置；页面可见时每15秒读取实际水位线，切走后停止轮询。未保存基准时显示未设定，不将有效起点冒充起始基准。
- 历史补拉和单号重拉不修改增量水位线；历史补拉每次最多100片，未完成时界面将下次开始时间调整到实际完成处。
- 主表 `locad_return_orders`：供应商、系统、品牌、Locad ID、平台/仓库/原订单号、状态、应收/实收、源端时间、本地同步和刷新状态、原始JSON。
- 明细表 `locad_return_order_items`：按 `MARKETPLACE/WAREHOUSE` 区分，唯一键包含供应商、品牌、Locad ID、明细来源与明细ID。
- 动态配置存在 `system_configs`，键前缀 `locad_return_orders_` 加来源哈希（满足原表64字符限制），包含基准、水位线、缓冲、分片和最近结果。
- 启动自动创建新增表；`core/locad_return_schema.py` 幂等补齐早期版本缺失的刷新字段及索引。已有主档、库存、元仓和中通表不受此迁移影响。
- 继续使用原Locad环境凭据与JWT刷新/重试逻辑，见 [库存商品接入说明](LOCAD_INTEGRATION.md)。

## 本地API

| 路径 | 用途 |
| --- | --- |
| `GET /api/reconcile/locad/return-orders` | 筛选、统计、分页 |
| `GET /api/reconcile/locad/return-orders/{id}/details` | 完整镜像与两类明细 |
| `GET /api/reconcile/locad/return-orders/export?detail=true` | 根据相同筛选导出CSV |
| `POST /api/reconcile/locad/return-orders/sync` | `mode=incremental/history/orders` |
| `POST /api/reconcile/locad/return-orders/downloads` | 创建后台下载，HTTP 202返回任务快照 |
| `GET /api/reconcile/locad/return-orders/downloads/latest` | 恢复当前账户最近任务 |
| `GET /api/reconcile/locad/return-orders/downloads/{id}` | 查询持久化进度及完成结果 |
| `GET/POST /api/config/locad-return-orders/watermark` | 查询/修改基准及分片缓冲 |
| `POST /api/config/locad-return-orders/watermark/reset` | 重置到保存的基准 |

## 验证与运维

```powershell
.\venv\Scripts\python.exe -m unittest tests.test_locad tests.test_locad_returns -v
.\venv\Scripts\python.exe -m scripts.sync_locad_returns --init-tables
# 仅需要跳过本机环境HTTP代理时加 --direct
.\venv\Scripts\python.exe -m scripts.sync_locad_returns --start '2026-11-01 00:00:00' --end '2026-11-06 00:00:00'
```

2026-11-13真实联调：最近7天143张订单、709条明细；159次窗口抓取含安全重叠的重复单，唯一单号未重复。水位线追至 `2026-11-13 14:35:04`；轮转刷新59张旧单成功。按ID重复下载后主表总数和增量水位线不变。

第二轮增量从已保存水位线续传，新增8张订单，当前151张订单、739条明细；水位线追至 `2026-11-13 14:48:34`，轮转刷新67单成功。同步持锁期间另一进程网页请求返回409，验证MySQL互斥。库存商品和退货的36项单元/接口/任务测试通过。

`tests/locad_returns_ui.cjs` 使用Playwright/本机Edge访问8301预览，验证真实列表、筛选、空态、分页、详情、两种CSV、单号下载、水位线、任务和桌面/390px手机截图。截图在被Git忽略的 `data/locad_validation/`。

进度优化补充：43项测试通过，覆盖后台任务账户隔离、防重复、成功/失败/分片未完成、中断重试，以及处理数与已提交数的区别。`tests/locad_download_progress_ui.cjs` 用可控API响应验证实时进度、断线重试、刷新恢复、续拉、失败和完成反馈及桌面/手机布局。

真实账号后台下载补测在隔离SQLite库中只读重拉一单，结果为 `SUCCEEDED`，实际入库1单，持久化进度为单号完成1/1，未修改业务数据库水位线。验证时业务库另有Locad同步持锁，网页创建任务返回409，现有业务任务保持运行。

预览：`uvicorn main:app --host 127.0.0.1 --port 8301 --lifespan off`，不启动自动任务。生产服务重启后加载新路由及job；自动同步需在定时调度页面开启总开关。
