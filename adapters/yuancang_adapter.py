import requests
import logging
from typing import List, Dict, Any, Optional
from adapters.base_adapter import BaseWarehouseAdapter, StandardInventoryItem, StandardProductItem
from config.settings import settings

logger = logging.getLogger("YuancangAdapter")

class YuancangAdapter(BaseWarehouseAdapter):
    """元仓海外仓库存接口适配器"""

    def __init__(self, base_url: str = None, bearer_token: str = None, app_key: str = None, app_secret: str = None):
        cfg = settings.yuancang
        self.base_url = (base_url or cfg.base_url).rstrip("/")
        self.bearer_token = bearer_token or cfg.bearer_token
        self.app_key = app_key or cfg.app_key
        self.app_secret = app_secret or cfg.app_secret
        self.page_size = cfg.page_size
        self._warehouse_map = {}  # 缓存 warehouseCode -> warehouseName

    def get_token(self) -> Optional[str]:
        """通过 appKey + appSecret 动态获取/刷新 Bearer Token"""
        if self.bearer_token:
            return self.bearer_token
        if not self.app_key or not self.app_secret:
            return None
        url = f"{self.base_url}/api/openPlatform/authorization/login"
        try:
            resp = requests.post(url, json={"appKey": self.app_key, "appSecret": self.app_secret}, timeout=15)
            data = resp.json()
            if data.get("state") == "000001":
                self.bearer_token = data.get("data", {}).get("token")
                return self.bearer_token
        except Exception:
            pass
        return None

    def get_customer_warehouses(self) -> List[Dict[str, Any]]:
        """获取客户开启的元仓仓库列表"""
        token = self.get_token()
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}" if not token.startswith("Bearer ") else token
        url = f"{self.base_url}/api/openPlatform/baseData/customerWarehouse"
        try:
            resp = requests.post(url, headers=headers, timeout=15)
            resp.encoding = "utf-8"
            res = resp.json()
            if res.get("state") == "000001":
                wh_list = res.get("data", [])
                for w in wh_list:
                    if w.get("code"):
                        self._warehouse_map[str(w.get("code"))] = w.get("name") or f"YC-{w.get('code')}"
                return wh_list
        except Exception:
            pass
        return []

    def get_system_name(self) -> str:
        return "YUANCANG"

    def query_stock_list(self, warehouse_code: str, customer_skus: Optional[List[str]] = None, page: int = 1, page_size: int = 100, owner_code: Optional[List[str]] = None) -> Dict[str, Any]:
        """
        调用元仓接口: /api/openPlatform/stock/list
        """
        token = self.get_token()
        headers = {
            "Content-Type": "application/json"
        }
        if token:
            headers["Authorization"] = f"Bearer {token}" if not token.startswith("Bearer ") else token

        body: Dict[str, Any] = {
            "warehouseCode": warehouse_code,
            "page": page,
            "prePage": min(page_size, 100)
        }
        if customer_skus:
            body["customerSku"] = customer_skus[:100]
        if owner_code:
            body["ownerCode"] = owner_code[:10]

        url = f"{self.base_url}/api/openPlatform/stock/list"
        try:
            resp = requests.post(url, json=body, headers=headers, timeout=15)
            resp.encoding = "utf-8"
            return resp.json()
        except Exception as e:
            return {"state": "000500", "msg": f"Request failed: {str(e)}", "data": {}}

    def fetch_inventory(self, warehouse_code: str, supplier_code: str, skus: Optional[List[str]] = None, **kwargs) -> List[StandardInventoryItem]:
        """拉取元仓库存并转为统一实体"""
        if not self._warehouse_map:
            self.get_customer_warehouses()

        items: List[StandardInventoryItem] = []
        page = 1
        
        while True:
            res = self.query_stock_list(warehouse_code=warehouse_code, customer_skus=skus, page=page, page_size=self.page_size)
            if not res or res.get("state") != "000001":
                break

            data = res.get("data", {})
            data_list = data.get("list", [])
            if not data_list:
                break

            wh_name = self._warehouse_map.get(str(warehouse_code)) or f"YC-{warehouse_code}"
            for row in data_list:
                items.append(StandardInventoryItem(
                    supplier_code=supplier_code,
                    warehouse_code=row.get("warehouseCode") or warehouse_code,
                    warehouse_name=wh_name,
                    country=row.get("siteCode") or "",
                    sku=row.get("customerSku") or "",
                    sku_name=row.get("customerSkuName") or "",
                    in_warehouse_quantity=int(row.get("inWarehouse") if row.get("inWarehouse") is not None else (row.get("inventory") or 0)),
                    stock_quantity=int(row.get("inventory") or 0),
                    available_quantity=int(row.get("available") or 0),
                    occupy_quantity=int(row.get("occupy") or 0),
                    unshipped_quantity=int(row.get("unshipped") or 0),
                    transit_quantity=int(row.get("prepare") or 0),
                    wait_shelf_quantity=int(row.get("waitShelf") or 0),
                    is_locked=row.get("isLockDes") or "正常",
                    raw_data=row
                ))

            if len(data_list) < self.page_size:
                break
            page += 1
            if page > 500:
                break

        return items

    def query_product_list(self, customer_sku: Optional[str] = None, warehouse_code: Optional[str] = None, category_id: Optional[int] = None, page: int = 1, page_size: int = 100, create_time_from: Optional[str] = None, create_time_to: Optional[str] = None, update_time_from: Optional[str] = None, update_time_to: Optional[str] = None) -> Dict[str, Any]:
        """
        调用元仓商品列表接口: /api/openPlatform/product/list
        """
        token = self.get_token()
        headers = {
            "Content-Type": "application/json"
        }
        if token:
            headers["Authorization"] = f"Bearer {token}" if not token.startswith("Bearer ") else token

        body: Dict[str, Any] = {
            "page": page,
            "prePage": min(page_size, 100)
        }
        if customer_sku:
            body["customerSku"] = customer_sku
        if warehouse_code:
            body["warehouseCode"] = warehouse_code
        if category_id is not None:
            body["categoryId"] = category_id
        if create_time_from:
            body["createTimeFrom"] = create_time_from
        if create_time_to:
            body["createTimeTo"] = create_time_to
        if update_time_from:
            body["updateTimeFrom"] = update_time_from
        if update_time_to:
            body["updateTimeTo"] = update_time_to

        url = f"{self.base_url}/api/openPlatform/product/list"
        try:
            resp = requests.post(url, json=body, headers=headers, timeout=20)
            resp.encoding = "utf-8"
            return resp.json()
        except Exception as e:
            return {"state": "000500", "msg": f"Request failed: {str(e)}", "data": {}}

    def fetch_products(self, supplier_code: str, customer_sku: Optional[str] = None, warehouse_code: Optional[str] = None, update_time_from: Optional[str] = None, max_pages: int = 200) -> List[StandardProductItem]:
        """拉取元仓商品列表并转换为统一 StandardProductItem 实体"""
        if not self._warehouse_map:
            self.get_customer_warehouses()

        items: List[StandardProductItem] = []
        page = 1
        page_size = 100

        while page <= max_pages:
            res = self.query_product_list(
                customer_sku=customer_sku,
                warehouse_code=warehouse_code,
                update_time_from=update_time_from,
                page=page,
                page_size=page_size
            )
            if not res or res.get("state") != "000001":
                break

            data = res.get("data", {})
            data_list = data.get("list", [])
            if not data_list:
                break

            for row in data_list:
                c_sku = row.get("customerSku") or row.get("productSku") or ""
                if not c_sku:
                    continue

                specs = row.get("productSpecs") or {}
                main_wh_code = row.get("mainWarehouseCode") or ""
                main_wh_name = row.get("mainWarehouseName") or self._warehouse_map.get(str(main_wh_code)) or ""

                items.append(StandardProductItem(
                    supplier_code=supplier_code,
                    system_code=self.get_system_name(),
                    product_id=str(row.get("id") or ""),
                    customer_sku=c_sku,
                    product_sku=row.get("productSku") or "",
                    product_name=row.get("productName") or "",
                    product_cn_name=row.get("productCnName") or "",
                    category_id=str(row.get("categoryId") or ""),
                    category_name=row.get("categoryName") or "",
                    brand_name=row.get("brandName") or "",
                    product_model=row.get("productModel") or "",
                    product_attr=row.get("productAttrDescription") or str(row.get("productAttr") or ""),
                    product_type=row.get("productTypeDescription") or str(row.get("productType") or ""),
                    unit=row.get("unit") or row.get("unitCode") or "",
                    status=int(row.get("status") if row.get("status") is not None else 1),
                    status_description=row.get("statusDescription") or "",
                    main_warehouse_code=main_wh_code,
                    main_warehouse_name=main_wh_name,
                    ref_cost_price=float(row.get("refCostPrice") or 0),
                    ean=row.get("ean") or "",
                    length=float(specs.get("length") or 0),
                    width=float(specs.get("width") or 0),
                    height=float(specs.get("height") or 0),
                    weight=float(specs.get("weigh") or 0),
                    package_length=float(specs.get("packageLength") or 0),
                    package_width=float(specs.get("packageWidth") or 0),
                    package_height=float(specs.get("packageHeight") or 0),
                    package_weight=float(specs.get("packageWeigh") or 0),
                    create_time=row.get("createTime"),
                    update_time=row.get("updateTime"),
                    raw_data=row
                ))

            if len(data_list) < page_size:
                break
            page += 1

        return items

    def query_return_order_list(
        self,
        return_order_sn: Optional[str] = None,
        customer_return_order_sn: Optional[str] = None,
        customer_order_sn: Optional[str] = None,
        tracking_number: Optional[str] = None,
        receive_warehouse_code: Optional[str] = None,
        return_status: Optional[int] = None,
        return_type: Optional[int] = None,
        create_time_from: Optional[str] = None,
        create_time_to: Optional[str] = None,
        update_time_from: Optional[str] = None,
        update_time_to: Optional[str] = None,
        page: int = 1,
        page_size: int = 50
    ) -> Dict[str, Any]:
        """
        元仓开放平台：退货单列表查询
        接口文档: https://docs.anestcang.com/api-49435915
        API: POST /api/openPlatform/return/list
        """
        token = self.get_token()
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}" if not token.startswith("Bearer ") else token

        payload: Dict[str, Any] = {
            "page": str(page),
            "prePage": str(min(page_size, 50))
        }
        if return_order_sn:
            payload["returnOrderSn"] = return_order_sn
        if customer_return_order_sn:
            payload["customerReturnOrderSn"] = customer_return_order_sn
        if customer_order_sn:
            payload["customerOrderSn"] = customer_order_sn
        if tracking_number:
            payload["trackingNumber"] = tracking_number
        if receive_warehouse_code:
            payload["receiveWarehouseCode"] = receive_warehouse_code
        if return_status is not None:
            payload["returnStatus"] = return_status
        if return_type is not None:
            payload["returnType"] = return_type
        if create_time_from:
            payload["createTimeFrom"] = create_time_from
        if create_time_to:
            payload["createTimeTo"] = create_time_to
        if update_time_from:
            payload["updateTimeFrom"] = update_time_from
        if update_time_to:
            payload["updateTimeTo"] = update_time_to

        url = f"{self.base_url.rstrip('/')}/api/openPlatform/return/list"
        try:
            resp = requests.post(url, json=payload, headers=headers, timeout=30)
            return resp.json()
        except Exception as e:
            logger.error(f"元仓退货单查询请求异常 [{url}]: {e}")
            return {"state": "ERROR", "msg": str(e), "data": {}}

    def query_order_details_batch(self, customer_order_sns: List[str]) -> Dict[str, Dict[str, Any]]:
        """
        批量查询元仓出库订单详情 (/api/openPlatform/order/details)
        接口文档: https://docs.anestcang.com/api-35535568
        支持单次最多 50 个单号，自动分批请求并合并。
        返回: { customerOrderSn: { 'platformCode': ..., 'shopName': ..., 'siteCode': ..., 'sysOrderSn': ..., 'status': ..., 'skuList': ... } }
        """
        if not customer_order_sns:
            return {}

        token = self.get_token()
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}" if not token.startswith("Bearer ") else token

        url = f"{self.base_url.rstrip('/')}/api/openPlatform/order/details"
        results: Dict[str, Dict[str, Any]] = {}

        # 去重并清洗空值
        unique_sns = list(dict.fromkeys([s.strip() for s in customer_order_sns if s and str(s).strip()]))
        chunk_size = 50

        for i in range(0, len(unique_sns), chunk_size):
            chunk = unique_sns[i:i + chunk_size]
            payload = {"customerOrderSn": ",".join(chunk)}
            try:
                resp = requests.post(url, json=payload, headers=headers, timeout=20)
                res = resp.json()
                if res.get("state") == "000001":
                    order_list = res.get("data") or []
                    for ord_item in order_list:
                        sn = ord_item.get("customerOrderSn")
                        if sn:
                            results[sn] = ord_item
            except Exception as e:
                logger.error(f"批量查询元仓出库单详情异常 (chunk len {len(chunk)}): {e}")

        return results

    def query_stock_logs(
        self,
        warehouse_code: str,
        operate_time_from: str,
        operate_time_to: str,
        customer_skus: Optional[List[str]] = None,
        operate_type_codes: Optional[List[str]] = None,
        page: int = 1,
        page_size: int = 100
    ) -> Dict[str, Any]:
        """
        调用元仓库存动态记录列表接口
        接口文档: https://docs.anestcang.com/api-80115358
        API: POST /api/openPlatform/stock/dynamicList
        参数说明:
        - warehouseCode: string 仓库code (必需)
        - operateTimeFrom: string 操作开始时间 (必需, 范围不能超过31天)
        - operateTimeTo: string 操作结束时间 (必需)
        - customerSku: array [string] 客户sku (可选, 1-100)
        - operateTypeCode: array [string] 操作类型代码 (可选)
        - page: integer (可选, 默认1)
        - prePage: integer (可选, 默认15, 建议100)
        """
        token = self.get_token()
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}" if not token.startswith("Bearer ") else token

        payload: Dict[str, Any] = {
            "warehouseCode": str(warehouse_code),
            "operateTimeFrom": operate_time_from,
            "operateTimeTo": operate_time_to,
            "page": page,
            "prePage": min(page_size, 100)
        }
        if customer_skus:
            payload["customerSku"] = customer_skus[:100]
        if operate_type_codes:
            payload["operateTypeCode"] = operate_type_codes

        url = f"{self.base_url.rstrip('/')}/api/openPlatform/stock/dynamicList"
        try:
            resp = requests.post(url, json=payload, headers=headers, timeout=30)
            resp.encoding = "utf-8"
            return resp.json()
        except Exception as e:
            logger.error(f"元仓库存动态记录查询请求异常 [{url}]: {e}")
            return {"state": "ERROR", "msg": str(e), "data": {}}



