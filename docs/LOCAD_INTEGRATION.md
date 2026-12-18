# Locad 库存和商品主档接入

退货订单和独立增量任务已另行接入，见 [Locad退货接入说明](LOCAD_RETURNS.md)。

## 来源身份

- 海外仓系统：`LOCAD`。
- 供应商：`SUP_LOCAD_01`，名称 `Locad海外仓-Usmile`。
- 品牌：`3106`；当前同步范围仅仓库 `2740`，实际名称 `LOCAD Bekasi FC`，国家 `ID`。
- 身份由 `core/warehouse_sources.py` 统一提供，前端通过 `/api/config/warehouse-sources` 获取。两个查询页面双向联动系统和供应商，后端拒绝 Locad 与其他供应商的错误组合。
- 复用 `target_inventory`、`target_product`，其唯一键已包含供应商与系统；不需要新建表或迁移。成功同步时幂等注册供应商，不覆盖已有名称和状态。

## 官方接口

规范来源：[Locad OpenAPI](https://developer.golocad.com/locad.yaml)，核实日期 2026-11-13。

| 用途 | 方法和路径 |
| --- | --- |
| 获取 JWT | `POST /openapi/v2/auth/token/obtain/MERCHANT_APP/` |
| 刷新 JWT | `POST /openapi/v2/auth/token/refresh/` |
| 查询商品主档及各仓库存 | `GET /openapi/v2/products/inventory/` |
| 单商品库存查询 | `GET /openapi/v2/products/inventory/stock/{inventory_product_id}/` |

商品链接中的 Bulk Create 对应创建接口，本接入只调用查询接口。品牌由鉴权请求 `data.brand_id` 指定；响应中的品牌也会校验。`Connection ID` 保留于配置，当前 Inventory Product 接口无需 `connection-id` 请求头，该头属于文档中的 Custom Webstore 接口。

库存全量利用商品列表自带 `stocks`，避免每个商品再请求一次；缺少该字段时调用单品库存查询。使用 `limit/offset` 分页，只读取 `next` 中的 offset，不跟随其域名或 HTTP 协议。SKU 可按官方 `sku` 参数精确查询。

Token 在单个适配器实例中复用；遇到 401 刷新，refresh 失效后重新登录，原查询最多重试一次鉴权。网络异常、429 和服务端错误有限重试；分页中断、重复、提前结束和业务失败均抛出异常，不将已抓取的部分数据保存为本轮成功快照。

## 配置与部署

`config/config.yaml` 保存非敏感 Locad 配置，包括启用开关、品牌、仓库白名单、分页大小和超时。

凭据使用环境变量 `LOCAD_USERNAME`、`LOCAD_PASSWORD`。项目根目录 `.env` 自动读取且已被 Git 忽略；当前机器已配置。部署其他机器时应单独设置这两个变量，凭据不在代码和示例文档中。也兼容 `locad.username/password` 配置，但不建议将密码提交到 YAML。

继续使用已有“库存同步”“海外仓商品主档同步”调度任务，依据 `locad.enabled` 纳入 Locad。商品同步按来源独立捕获失败，其他来源异常不会跳过 Locad。没有新增自动启用的定时任务；调度总开关保持原状。

## 字段口径

| 本地库存字段 | Locad 字段 |
| --- | --- |
| `in_warehouse` | `total_quantity`；字段缺失时按 `quantity + buffer_quantity` 回退 |
| `inventory` | `quantity`，官方定义为不含缓冲、预留和锁定扣减前的可用基数 |
| `available` | `sellable_stock`；字段缺失时按 `max(0, quantity - occupy)` 回退，显式零值保留 |
| `occupy` | `reserved_quantity + locked_quantity + bulk_order_reserved_quantity` |
| `unshipped` | `reserved_quantity + bulk_order_reserved_quantity` |
| `prepare` / `wait_shelf` | 当前接口未提供，统一模型为 0；不从其他库存字段推算 |

原始库存字段完整保留在 `raw_data`，包括缓冲、锁定、批发预留和 `last_synced`。接口可能返回预留大于物理库存，保留上游真实值，不强行配平。

商品保留 Locad ID、SKU、名称、UPC、启停状态、成本、当前授权仓信息；长度由 MM/CM/MT/IN 换算为厘米，重量由 GR/GM/KG/LB 换算为克。原币种、图片、产地、海关编码等完整保留于 `raw_data`；列表和详情成本按实际币种显示，不做汇率换算。无包装尺寸或远端创建/更新时间时不虚构数据。

商品是品牌级主档，即使某商品尚无仓库库存仍同步；库存仅保存仓库白名单中的条目。`update_time_from` 兼容现有调用参数，但 Locad 官方列表无此增量过滤，因此进行全量分页。

复用现有 UPSERT 语义，远端不再返回的 SKU 不自动删除或清零；远端显式返回零库存会更新为零。需要检查本地 `sync_time`，不把远端 `last_synced` 当作本轮拉取完成时间。

## 验证

- `venv/Scripts/python.exe -B -m unittest tests.test_locad -v`：鉴权刷新、过期重登、分页、重试、字段换算、仓库/品牌/供应商隔离、失败不落部分数据及调度失败隔离。
- 真实账号验证：54 个商品、54 条仓库 2740 库存；分页大小 20 完成全量，并重复同步确认记录数量不增加。
- 两个列表 API 实际读取均为 54，错误供应商组合触发同步返回 400。
- `tests/locad_ui.cjs` 使用 Playwright/本机 Edge 检查双向联动、分页、详情、币种、桌面/手机布局及同步按钮。该脚本访问本地 8300 并真实触发 Locad 本地镜像更新。
- 截图保存在 Git 忽略的 `data/locad_validation/`。

本地预览使用 `uvicorn main:app --host 127.0.0.1 --port 8300 --lifespan off`，跳过自动建表和调度启动。正式运行仍使用原项目启动方式；其他部署环境需携带 Locad 配置和凭据。
