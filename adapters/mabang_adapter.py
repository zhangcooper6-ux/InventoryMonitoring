import time
import json
import hmac
import hashlib
import requests
from typing import List, Dict, Any, Optional, Union
from adapters.base_adapter import BaseWarehouseAdapter, StandardInventoryItem, StandardWarehouseItem
from config.settings import settings

class MabangAdapter(BaseWarehouseAdapter):
    """马帮ERP库存接口适配器"""

    def __init__(self, base_url: str = None, developer_id: str = None, secret_key: str = None):
        cfg = settings.mabang
        self.base_url = (base_url or cfg.base_url).rstrip("/")
        self.developer_id = developer_id or cfg.developer_id
        self.secret_key = secret_key or cfg.secret_key
        self.page_size = cfg.page_size

    def get_system_name(self) -> str:
        return "MABANG"

    def _send_v2_request(self, api_name: str, data_params: Dict[str, Any], timeout: int = 45) -> Dict[str, Any]:
        """
        马帮开放平台标准 v2 签名请求:
        Body 格式:
        {
            "api": "stock-get-stock-quantity",
            "appkey": "<developer_id>",
            "data": {...},
            "timestamp": "1789037257",
            "version": "1"
        }
        签名: HMAC-SHA256(secret_key, json_string_without_spaces)
        Header: Content-Type: application/json, Authorization: <sig>
        """
        timestamp = str(int(time.time()))
        payload = {
            "api": api_name,
            "appkey": str(self.developer_id),
            "data": data_params,
            "timestamp": timestamp,
            "version": "1"
        }
        body_str = json.dumps(payload, separators=(',', ':'))
        sig = hmac.new(
            self.secret_key.encode('utf-8'),
            body_str.encode('utf-8'),
            hashlib.sha256
        ).hexdigest()

        headers = {
            "Content-Type": "application/json",
            "Authorization": sig
        }

        url = f"{self.base_url}/api/v2"
        last_err = None
        for attempt in range(2):
            try:
                resp = requests.post(url, data=body_str, headers=headers, timeout=timeout)
                return resp.json()
            except Exception as e:
                last_err = e
                time.sleep(1)
        return {"code": 500, "message": f"Request failed: {str(last_err)}", "data": None}

    def query_stock_quantity(self, update_time: Optional[str] = None, stock_skus: Optional[List[str]] = None, warehouse_name: Optional[str] = None, page: int = 1) -> Dict[str, Any]:
        """
        调用马帮官方 stock-get-stock-quantity 接口:
        入参规范:
        - data.updateTime (必填，如 '2026-09-10'，以天维度查询；stockSkus填写时此参数失效)
        - data.stockSkus (多个逗号隔开)
        - data.warehouseName (仓库名称)
        - data.page (当前页)
        """
        data_params: Dict[str, Any] = {
            "page": page
        }
        if stock_skus:
            data_params["stockSkus"] = ",".join(stock_skus) if isinstance(stock_skus, list) else str(stock_skus)
        else:
            if not update_time:
                update_time = time.strftime("%Y-%m-%d")
            data_params["updateTime"] = update_time

        if warehouse_name:
            data_params["warehouseName"] = warehouse_name

        return self._send_v2_request("stock-get-stock-quantity", data_params)

    def query_sales_sku(
        self,
        sales_sku: Optional[str] = None,
        time_created_start: Optional[str] = None,
        time_created_end: Optional[str] = None,
        page: int = 1,
        rows_per_page: int = 50,
        api_type: str = "stock-do-search-sku-list-new",
        cursor: Optional[str] = None,
        time_modify_start: Optional[str] = None,
        time_modify_end: Optional[str] = None,
        stock_sku_list: Optional[Union[List[str], str]] = None,
        show_virtual_sku: int = 1
    ) -> Dict[str, Any]:
        """
        查询马帮 SKU 主档/库存SKU档案
        - stock-do-search-sku-list-new: 马帮官方查询库存SKU(新)接口。
          * 支持单个 stockSku 或 多个 stockSkuList 查询（支持传入列表或逗号分隔字符串）；
          * showVirtualSku: 1是0否返回虚拟SKU，默认传 1；
          * 游标分页模式：传入 cursor 参数翻页，返回 data.nextCursor；
          * 时间查询支持 timeCreatedStart/End 或 timeModifyStart/End (updateTimeStart/End)。
        - stock-do-search-sales-sku: 主SKU查询接口 (页码分页 page/rowsPerPage)。
        """
        import datetime

        if api_type == "stock-do-search-sku-list-new":
            params: Dict[str, Any] = {
                "showVirtualSku": show_virtual_sku
            }
            if cursor:
                params["cursor"] = cursor

            # 单个与批量 SKU 处理
            if stock_sku_list:
                if isinstance(stock_sku_list, list):
                    params["stockSkuList"] = stock_sku_list
                else:
                    # 逗号分隔或换行分隔转换成列表
                    tokens = [t.strip() for t in str(stock_sku_list).replace("\r\n", ",").replace("\n", ",").split(",") if t.strip()]
                    if len(tokens) == 1:
                        params["stockSku"] = tokens[0]
                    elif len(tokens) > 1:
                        params["stockSkuList"] = tokens
            elif sales_sku:
                # 检查传入的 sales_sku 是否包含多个（逗号或换行或空格隔开）
                tokens = [t.strip() for t in str(sales_sku).replace("\r\n", ",").replace("\n", ",").split(",") if t.strip()]
                if len(tokens) == 1:
                    params["stockSku"] = tokens[0]
                elif len(tokens) > 1:
                    params["stockSkuList"] = tokens

            if time_created_start:
                params["timeCreatedStart"] = time_created_start
            if time_created_end:
                params["timeCreatedEnd"] = time_created_end
            if time_modify_start:
                # 马帮官方 stock-do-search-sku-list-new 文档参数名为 updateTimeStart/End，同时兼容 timeModifyStart/End
                params["updateTimeStart"] = time_modify_start
                params["timeModifyStart"] = time_modify_start
            if time_modify_end:
                params["updateTimeEnd"] = time_modify_end
                params["timeModifyEnd"] = time_modify_end

            # 如果既没有传 SKU，也没有传批量 SKU，也没有传时间，默认按最近 29 天内修改过的商品（增量同步）
            has_sku = bool(params.get("stockSku") or params.get("stockSkuList"))
            if not has_sku and not time_created_start and not time_modify_start:
                now = datetime.datetime.now()
                twenty_nine_days_ago = now - datetime.timedelta(days=29)
                start_str = twenty_nine_days_ago.strftime("%Y-%m-%d 00:00:00")
                end_str = now.strftime("%Y-%m-%d 23:59:59")
                params["updateTimeStart"] = start_str
                params["updateTimeEnd"] = end_str
                params["timeModifyStart"] = start_str
                params["timeModifyEnd"] = end_str

            res = self._send_v2_request("stock-do-search-sku-list-new", params)
            res["_api_used"] = "stock-do-search-sku-list-new"
            return res

        # 默认或指定 stock-do-search-sales-sku
        data_params: Dict[str, Any] = {
            "page": page,
            "rowsPerPage": rows_per_page
        }
        if sales_sku:
            data_params["salesSku"] = sales_sku
        if time_created_start:
            data_params["timeCreatedStart"] = time_created_start
        if time_created_end:
            data_params["timeCreatedEnd"] = time_created_end

        res = self._send_v2_request("stock-do-search-sales-sku", data_params)
        res["_api_used"] = "stock-do-search-sales-sku"

        if api_type == "auto" and res.get("code") != 200 and "权限没有购买" in str(res.get("message", "")):
            fallback_params: Dict[str, Any] = {
                "showVirtualSku": show_virtual_sku
            }
            if cursor:
                fallback_params["cursor"] = cursor
            if sales_sku:
                fallback_params["stockSku"] = sales_sku
            if time_created_start:
                fallback_params["timeCreatedStart"] = time_created_start
            if time_created_end:
                fallback_params["timeCreatedEnd"] = time_created_end
            if not sales_sku and not time_created_start:
                now = datetime.datetime.now()
                twenty_nine_days_ago = now - datetime.timedelta(days=29)
                fallback_params["timeModifyStart"] = twenty_nine_days_ago.strftime("%Y-%m-%d 00:00:00")
                fallback_params["timeModifyEnd"] = now.strftime("%Y-%m-%d 23:59:59")

            fallback_res = self._send_v2_request("stock-do-search-sku-list-new", fallback_params)
            fallback_res["_fallback_used"] = True
            fallback_res["_api_used"] = "stock-do-search-sku-list-new"
            return fallback_res

        return res

    def fetch_inventory(self, warehouse_code: str, supplier_code: str, skus: Optional[List[str]] = None, **kwargs) -> List[StandardInventoryItem]:
        """
        根据官方最新 stock-get-stock-quantity 返回的数据结构解析库存:
        data: [{
            "stockSku": "商品sku",
            "stockQuantity": "库存总数",
            "warehouse": [{
                "warehouseId": "仓库编号",
                "warehouseName": "仓库名称",
                "stockQuantity": "库存总数",
                "availableStockQuantity": "可用库存量",
                "waitingQuantity": "自营订单未发货数量",
                ...
            }]
        }]
        """
        items: List[StandardInventoryItem] = []
        page = 1
        update_time = kwargs.get("update_time") or time.strftime("%Y-%m-%d")
        
        while True:
            res = self.query_stock_quantity(update_time=update_time, stock_skus=skus, page=page)
            if not res or (res.get("code") != "000" and res.get("code") != 200 and res.get("code") != "200"):
                break

            resp_data = res.get("data", {})
            if isinstance(resp_data, dict):
                data_list = resp_data.get("data", [])
                total_pages = int(resp_data.get("page", 1))
            elif isinstance(resp_data, list):
                data_list = resp_data
                total_pages = int(res.get("page", 1))
            else:
                break

            if not data_list:
                break

            for row in data_list:
                stock_sku = row.get("stockSku") or ""
                warehouse_list = row.get("warehouse", [])
                
                for wh in warehouse_list:
                    wh_id = str(wh.get("warehouseId") or "")
                    wh_name = str(wh.get("warehouseName") or "")
                    
                    # 如果指定了仓库，则按仓库过滤
                    if warehouse_code and wh_id and wh_id != warehouse_code and warehouse_code not in wh_name:
                        continue
                    
                    stock_qty = int(wh.get("stockQuantity") or 0)
                    avail_qty = int(wh.get("availableStockQuantity") or stock_qty)
                    waiting_qty = int(wh.get("waitingQuantity") or 0)
                    hwc_in_transit = int(wh.get("hwc_in_transit_quantity") or 0)
                    allot_shipping = int(wh.get("allotShippingQuantity") or 0)
                    shipping_qty = int(wh.get("shippingQuantity") or 0)
                    transit_qty = hwc_in_transit + allot_shipping + shipping_qty

                    items.append(StandardInventoryItem(
                        supplier_code=supplier_code,
                        warehouse_code=wh_id or warehouse_code,
                        warehouse_name=wh_name or f"马帮仓库-{warehouse_code}",
                        sku=stock_sku,
                        sku_name=stock_sku,
                        stock_quantity=stock_qty,
                        available_quantity=avail_qty,
                        occupy_quantity=waiting_qty,
                        transit_quantity=transit_qty,
                        raw_data=wh
                    ))

            # 翻页控制：当返回的 page > 1 持续拉取剩下所有分页
            if page >= total_pages or len(data_list) == 0:
                break
            page += 1
            if page > 100:  # 保护性上限
                break

        return items

    def create_return_order(
        self,
        platform_order_ids: List[str],
        skulist: List[Dict[str, Any]],
        register_type: int = 1,
        return_type_category: int = 2,
        business_type: int = 1,
        remark: str = "",
        return_tracknumber: str = "",
        is_sku_storage: int = 1,
        is_clear_zero: int = 1,
        source: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        创建马帮退货单接口 (order-do-return-order)
        ERP操作路径: ERP--订单--RMA管理--退货列表--新增退货单
        
        :param platform_order_ids: 输入内容数组 (订单编号/货运单号/交易号)
        :param skulist: 商品明细 [{"stockSku": "...", "quantity": "1"}]
        :param register_type: 登记方式 1:订单编号 2:货运单号 3:交易号 (默认1)
        :param return_type_category: 退包类型: 1邮局退包 2买家退包 (默认2)
        :param business_type: 业务类型: 1普通退货 2本土COD退货 3跨境COD退货 (默认1)
        :param remark: 备注信息 (如: 元仓推广赠品退货补偿)
        :param return_tracknumber: 退货运单号/跟踪号
        :param is_sku_storage: sku是否同时入库: 1是 0否
        :param is_clear_zero: 订单下sku是否清零: 1是 0否
        :param source: 退货单是否执行“售后规则”，如需执行增加参数: "201"
        :return: 接口返回的JSON字典
        """
        data_params: Dict[str, Any] = {
            "type": int(return_type_category),
            "business_type": int(business_type),
            "registertype": int(register_type),
            "platformOrderIds": platform_order_ids,
            "skulist": skulist,
            "isSkuStorage": int(is_sku_storage),
            "isClearZero": int(is_clear_zero)
        }
        if remark:
            data_params["remark"] = remark
        if return_tracknumber:
            data_params["return_tracknumber"] = return_tracknumber
        if source:
            data_params["source"] = str(source)

        return self._send_v2_request("order-do-return-order", data_params)

    def inspection_warehouse(
        self,
        returns: List[Dict[str, Any]]
    ) -> Dict[str, Any]:
        """
        退货单验货入库接口 (order-inspection-warehouse)
        ERP操作路径: ERP--订单--RMA管理--退货单--验货入库 / 确认入库
        
        :param returns: 待验货入库单据数组，结构如下:
            [
                {
                    "platformOrderId": "2608234YGT4WE3",   # 平台订单号 (与 returnOrderId 二选一)
                    "returnOrderId": "THD202609101102130706", # 退货单号 (可选)
                    "stockSku": "3000446",                 # 主SKU编码
                    "stocks": [
                        {
                            "stockSku": "3000446",         # 库存SKU
                            "quantity1": 1                 # 良品入库数量
                        }
                    ]
                }
            ]
        :return: 接口返回结果
        """
        data_params = {
            "returns": returns
        }
        return self._send_v2_request("order-inspection-warehouse", data_params)


    def query_inventory_orders_v2(
        self,
        start_time: Optional[str] = None,
        end_time: Optional[str] = None,
        inventory_no_list: Optional[List[str]] = None,
        cursor: Optional[str] = None,
        page_size: int = 100,
        time_type: str = "now"
    ) -> Dict[str, Any]:
        """
        调用马帮 get-inventory-list-v2 接口查询库存盘点列表
        :param start_time: 开始时间 YYYY-MM-DD HH:ii:ss
        :param end_time: 结束时间 YYYY-MM-DD HH:ii:ss
        :param inventory_no_list: 盘点单号列表，最多20个
        :param cursor: 游标，首次不传
        :param page_size: 每页条数 1~1000
        :param time_type: now 三个月内 / before 三个月前
        """
        data_params: Dict[str, Any] = {
            "pageSize": page_size,
            "timeType": time_type or "now"
        }
        if start_time:
            data_params["startTime"] = start_time
        if end_time:
            data_params["endTime"] = end_time
        if inventory_no_list:
            data_params["inventoryNoList"] = inventory_no_list
        if cursor:
            data_params["cursor"] = cursor

        return self._send_v2_request("get-inventory-list-v2", data_params)

    def query_return_order_list(
        self,
        create_date_start: Optional[str] = None,
        create_date_end: Optional[str] = None,
        update_date_start: Optional[str] = None,
        update_date_end: Optional[str] = None,
        return_order_ids: Optional[List[str]] = None,
        platform_order_ids: Optional[List[str]] = None,
        sales_record_numbers: Optional[str] = None,
        status: Optional[int] = None,
        receipt_status: Optional[int] = None,
        page: int = 1,
        rows_per_page: int = 50
    ) -> Dict[str, Any]:
        """
        调用马帮开放平台 order-get-return-order-list 接口查询退货订单数据
        """
        data_params: Dict[str, Any] = {
            "page": page,
            "rowsPerPage": str(rows_per_page)
        }
        if create_date_start and create_date_end:
            data_params["createDateStart"] = create_date_start
            data_params["createDateEnd"] = create_date_end
        if update_date_start and update_date_end:
            data_params["updateDateStart"] = update_date_start
            data_params["updateDateEnd"] = update_date_end
        if return_order_ids:
            data_params["returnOrderIds"] = ",".join(return_order_ids[:10]) if isinstance(return_order_ids, list) else str(return_order_ids)
        if platform_order_ids:
            data_params["platformOrderIds"] = ",".join(platform_order_ids[:10]) if isinstance(platform_order_ids, list) else str(platform_order_ids)
        if sales_record_numbers:
            data_params["salesRecordNumbers"] = str(sales_record_numbers)
        if status is not None:
            data_params["status"] = status
        if receipt_status is not None:
            data_params["receipt_status"] = receipt_status

        return self._send_v2_request("order-get-return-order-list", data_params)

    def query_order_list_new(
        self,
        update_time_start: Optional[str] = None,
        update_time_end: Optional[str] = None,
        paid_time_start: Optional[str] = None,
        paid_time_end: Optional[str] = None,
        create_date_start: Optional[str] = None,
        create_date_end: Optional[str] = None,
        express_time_start: Optional[str] = None,
        express_time_end: Optional[str] = None,
        platform_order_id: Optional[str] = None,
        status: Optional[str] = None,
        can_send: Optional[str] = "3",
        allstatus: Optional[str] = None,
        cursor: Optional[str] = None,
        page: int = 1,
        page_size: int = 100
    ) -> Dict[str, Any]:
        """
        调用马帮开放平台 order-get-order-list-new 接口查询销售订单数据
        注意:
          1. 开始与结束时间间隔最大不能超过 24 小时
          2. 该接口底层采用游标翻页机制，分页时需传入上一次响应返回的 nextCursor
          3. canSend 参数: 1.正常订单 2.异常订单 3.全部订单。马帮接口默认缺省为 1(正常订单)，因此此处默认显式传 3(全部订单)
        """
        data_params: Dict[str, Any] = {
            "page": page,
            "pageSize": page_size
        }
        if cursor:
            data_params["cursor"] = cursor
        if update_time_start and update_time_end:
            data_params["updateTimeStart"] = update_time_start
            data_params["updateTimeEnd"] = update_time_end
        elif paid_time_start and paid_time_end:
            data_params["paidtimeStart"] = paid_time_start
            data_params["paidtimeEnd"] = paid_time_end
        elif create_date_start and create_date_end:
            data_params["createDateStart"] = create_date_start
            data_params["createDateEnd"] = create_date_end
        elif express_time_start and express_time_end:
            data_params["expressTimeStart"] = express_time_start
            data_params["expressTimeEnd"] = express_time_end

        if platform_order_id:
            data_params["platformOrderIds"] = str(platform_order_id).strip()
            # 指定单个或多个订单号时，默认加上 allstatus=1 以支持全状态查询
            data_params["allstatus"] = allstatus if allstatus is not None else "1"
        elif allstatus is not None:
            data_params["allstatus"] = str(allstatus).strip()

        if status:
            data_params["status"] = status
        # 显式传递 canSend，默认传 3 (全部订单: 正常+异常)
        if can_send is not None and str(can_send).strip():
            data_params["canSend"] = str(can_send).strip()
        else:
            data_params["canSend"] = "3"

        return self._send_v2_request("order-get-order-list-new", data_params)

    def query_warehouse_list(self, page: int = 1, warehouse_type: int = 9) -> Dict[str, Any]:
        """
        调用马帮开放平台 sys-get-warehouse-list 接口查询仓库列表
        :param page: 页码
        :param warehouse_type: 仓库类型传参（默认传 9，获取自建仓、第三方仓等所有全量仓库）
        """
        data_params = {"page": page, "type": warehouse_type} if page else {"type": warehouse_type}
        return self._send_v2_request("sys-get-warehouse-list", data_params)

    def fetch_warehouses(self) -> List[StandardWarehouseItem]:
        """
        拉取马帮所有仓库主档信息并转化为 StandardWarehouseItem 标准对象列表
        """
        res = self.query_warehouse_list()
        items: List[StandardWarehouseItem] = []
        if not res or res.get("code") != 200:
            return items

        raw_list = res.get("data", {}).get("data", [])
        for w in raw_list:
            wh_id = str(w.get("id") or "").strip()
            if not wh_id:
                continue

            name = str(w.get("name") or "").strip()
            code = str(w.get("code") or "").strip() if w.get("code") else None
            status_val = 1
            try:
                status_val = int(w.get("status") or 1)
            except Exception:
                status_val = 1

            type_val = 1
            try:
                type_val = int(w.get("type") or 1)
            except Exception:
                type_val = 1

            is_default_val = 2
            try:
                is_default_val = int(w.get("isDefault") or 2)
            except Exception:
                is_default_val = 2

            # 不良品仓ID：马帮接口有时返回 0、"0" 或 None/未配置，此时应清洗为空字符串
            raw_reject_id = w.get("rejects_warehouseId")
            reject_id_str = str(raw_reject_id or "").strip()
            if reject_id_str in ("0", "", "None", "null"):
                reject_id_str = ""

            items.append(StandardWarehouseItem(
                warehouse_id=wh_id,
                name=name,
                code=code,
                status=status_val,
                type=type_val,
                is_default=is_default_val,
                country_code=w.get("countryCode") or "",
                province=w.get("province") or "",
                city=w.get("city") or "",
                area=w.get("area") or "",
                address=w.get("address") or "",
                zipcode=w.get("zipcode") or "",
                contact=w.get("contact") or "",
                telephone=w.get("telephone") or "",
                phone=w.get("phone") or "",
                finance_code=w.get("finance_code") or "",
                rejects_warehouse_id=reject_id_str,
                remark=w.get("remark") or "",
                time_created=w.get("timeCreated"),
                time_last_modified=w.get("timeLastModified"),
                raw_data=w
            ))

        return items

    def query_fba_shipment_list(
        self,
        page: int = 1,
        page_size: int = 100,
        status: Optional[str] = "",
        shipment_ids: Optional[str] = None,
        batch_noes: Optional[str] = None,
        create_time_start: Optional[str] = None,
        create_time_end: Optional[str] = None,
        time_last_modified_start: Optional[str] = None,
        time_last_modified_end: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        调用马帮开放平台 V2 接口 hwc-shippbatch-get-shipment-list (调拨发货列表 / FBA货件列表)
        :param page: 页数，默认第1页
        :param page_size: 每页条数，默认100条
        :param status: 货件状态，必填 ("1":等待发货, "2":已发货, "3":已签收, "":全部)
        :param shipment_ids: 货件编号，多个以英文逗号分隔
        :param batch_noes: 批次号，多个以英文逗号分隔
        :param create_time_start: 创建开始时间 YYYY-MM-DD HH:MM:SS
        :param create_time_end: 创建结束时间 YYYY-MM-DD HH:MM:SS
        :param time_last_modified_start: 更新开始时间 YYYY-MM-DD HH:MM:SS
        :param time_last_modified_end: 更新结束时间 YYYY-MM-DD HH:MM:SS
        """
        data_params: Dict[str, Any] = {
            "page": int(page),
            "pageSize": int(page_size),
            "status": str(status) if status is not None else ""
        }
        if shipment_ids and str(shipment_ids).strip():
            data_params["shipmentIds"] = str(shipment_ids).strip()
        if batch_noes and str(batch_noes).strip():
            data_params["batchNoes"] = str(batch_noes).strip()
        if create_time_start and create_time_end:
            data_params["createTimeStart"] = str(create_time_start).strip()
            data_params["createTimeEnd"] = str(create_time_end).strip()
        if time_last_modified_start and time_last_modified_end:
            data_params["timeLastModifiedStart"] = str(time_last_modified_start).strip()
            data_params["timeLastModifiedEnd"] = str(time_last_modified_end).strip()

        return self._send_v2_request("hwc-shippbatch-get-shipment-list", data_params)

    def query_storage_log_data(
        self,
        update_time_start: Optional[str] = None,
        update_time_end: Optional[str] = None,
        code: Optional[str] = None,
        page: int = 1,
        page_size: int = 500,
        warehouse_id: Optional[str] = None,
        stock_sku: Optional[str] = None,
        ctype: Optional[str] = None,
        ptype: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        调用马帮开放平台 V2 接口 warehouse-get-storage-log-data (商品出入库流水)
        :param update_time_start: 开始更新时间 YYYY-MM-DD HH:MM:SS (与 code 不能同时为空，且与 end 间隔不超过7天)
        :param update_time_end: 结束更新时间 YYYY-MM-DD HH:MM:SS
        :param code: 单据号/业务单号
        :param page: 页码，默认1
        :param page_size: 每页条数，最大500
        :param warehouse_id: 仓库ID (wearhouseId)
        :param stock_sku: 商品SKU (stockSku)
        :param ctype: 变动方向 (1入库 2出库)
        :param ptype: 变动类型 (如31订单出库等)
        """
        data_params: Dict[str, Any] = {
            "page": int(page),
            "pageSize": int(page_size)
        }
        if update_time_start and str(update_time_start).strip():
            data_params["updateTimeStart"] = str(update_time_start).strip()
        if update_time_end and str(update_time_end).strip():
            data_params["updateTimeEnd"] = str(update_time_end).strip()
        if code and str(code).strip():
            data_params["code"] = str(code).strip()
        if warehouse_id and str(warehouse_id).strip():
            data_params["wearhouseId"] = str(warehouse_id).strip()
        if stock_sku and str(stock_sku).strip():
            data_params["stockSku"] = str(stock_sku).strip()
        if ctype and str(ctype).strip():
            data_params["ctype"] = str(ctype).strip()
        if ptype and str(ptype).strip():
            data_params["ptype"] = str(ptype).strip()

        return self._send_v2_request("warehouse-get-storage-log-data", data_params)

    def query_fulfilled_shipments_report_list(
        self,
        start_shipment_date2: Optional[str] = None,
        end_shipment_date2: Optional[str] = None,
        start_payments_date2: Optional[str] = None,
        end_payments_date2: Optional[str] = None,
        shop_id: Optional[Union[int, str]] = None,
        page: int = 1,
        pre_page: int = 500
    ) -> Dict[str, Any]:
        """
        调用马帮开放平台 V2 接口 hwc-fulfilled-shipments-report-list (配送货件报告)
        :param start_shipment_date2: 装运开始日期 (YYYY-MM-DD HH:mm:ss 或 YYYY-MM-DD)
        :param end_shipment_date2: 装运结束日期 (YYYY-MM-DD HH:mm:ss 或 YYYY-MM-DD)
        :param start_payments_date2: 付款开始日期 (YYYY-MM-DD HH:mm:ss 或 YYYY-MM-DD)
        :param end_payments_date2: 付款结束日期 (YYYY-MM-DD HH:mm:ss 或 YYYY-MM-DD)
        :param shop_id: 店铺ID (可选)
        :param page: 当前页码，默认 1
        :param pre_page: 每页显示条数，最大 1000，推荐 500
        """
        def _normalize_dt(val: Optional[str], is_end: bool = False) -> Optional[str]:
            if not val or not str(val).strip():
                return None
            s = str(val).strip().replace("T", " ")
            if len(s) == 10:  # YYYY-MM-DD
                return f"{s} 23:59:59" if is_end else f"{s} 00:00:00"
            if len(s) == 16:  # YYYY-MM-DD HH:MM
                return f"{s}:59" if is_end else f"{s}:00"
            if len(s) >= 19:
                return s[:19]
            return s

        data_params: Dict[str, Any] = {
            "page": int(page),
            "prePage": int(pre_page)
        }
        norm_s_ship = _normalize_dt(start_shipment_date2, False)
        norm_e_ship = _normalize_dt(end_shipment_date2, True)
        norm_s_pay = _normalize_dt(start_payments_date2, False)
        norm_e_pay = _normalize_dt(end_payments_date2, True)

        if norm_s_ship:
            data_params["startShipmentDate2"] = norm_s_ship
        if norm_e_ship:
            data_params["endShipmentDate2"] = norm_e_ship
        if norm_s_pay:
            data_params["startPaymentsDate2"] = norm_s_pay
        if norm_e_pay:
            data_params["endPaymentsDate2"] = norm_e_pay
        if shop_id is not None and str(shop_id).strip():
            try:
                data_params["shopId"] = int(shop_id)
            except (ValueError, TypeError):
                data_params["shopId"] = str(shop_id).strip()

        return self._send_v2_request("hwc-fulfilled-shipments-report-list", data_params, timeout=60)



