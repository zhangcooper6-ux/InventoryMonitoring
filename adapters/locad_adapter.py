"""Read-only Locad v2 inventory, product and returns integration."""
import os
import time
from decimal import Decimal
from typing import Optional, List
from urllib.parse import parse_qs, urlsplit

import requests

from adapters.base_adapter import BaseWarehouseAdapter, StandardInventoryItem, StandardProductItem
from config.settings import settings


class LocadAPIError(RuntimeError):
    def __init__(self, message, status_code=None):
        super().__init__(message)
        self.status_code = status_code


class LocadAdapter(BaseWarehouseAdapter):
    def __init__(self, config=None, session=None):
        self.cfg = config or settings.locad
        self.base_url = self.cfg.base_url.rstrip("/")
        self.session = session or requests.Session()
        self._access = None
        self._refresh = None
        self._warehouse_map = {}

    def get_system_name(self):
        return "LOCAD"

    def _send(self, method, path, **kwargs):
        for attempt in range(3):
            try:
                response = self.session.request(method, self.base_url + path, timeout=self.cfg.timeout_seconds, **kwargs)
            except requests.RequestException:
                if attempt == 2:
                    raise LocadAPIError("Locad 网络请求失败，请检查连接") from None
                time.sleep(attempt + 1)
                continue
            if response.status_code == 429 or response.status_code >= 500:
                if attempt < 2:
                    retry_after = response.headers.get("Retry-After", "")
                    delay = int(retry_after) if retry_after.isdigit() else attempt + 1
                    time.sleep(min(10, max(1, delay)))
                    continue
            return response

    @staticmethod
    def _decode(response):
        if not 200 <= response.status_code < 300:
            raise LocadAPIError(f"Locad 接口失败 (HTTP {response.status_code})", status_code=response.status_code)
        try:
            payload = response.json()
        except ValueError:
            raise LocadAPIError("Locad 返回非 JSON 数据") from None
        if not isinstance(payload, dict) or payload.get("success") is not True or "data" not in payload:
            raise LocadAPIError("Locad 接口返回失败或数据格式异常")
        return payload["data"]

    def _authenticate(self, refresh=False):
        if not self.cfg.enabled:
            raise LocadAPIError("Locad 对接未启用")
        if refresh and self._refresh:
            response = self._send("POST", "/openapi/v2/auth/token/refresh/", json={"refresh": self._refresh})
            if response.status_code == 200:
                data = self._decode(response)
                if isinstance(data, dict) and data.get("access"):
                    self._access = data["access"]
                    self._refresh = data.get("refresh", self._refresh)
                    return
        username = os.environ.get("LOCAD_USERNAME") or self.cfg.username
        password = os.environ.get("LOCAD_PASSWORD") or self.cfg.password
        if not username or not password:
            raise LocadAPIError("请配置 LOCAD_USERNAME / LOCAD_PASSWORD 或 locad 账号密码")
        data = self._decode(self._send("POST", "/openapi/v2/auth/token/obtain/MERCHANT_APP/", json={
            "username": username, "password": password, "data": {"brand_id": self.cfg.brand_id},
        }))
        if not isinstance(data, dict) or not data.get("access"):
            raise LocadAPIError("Locad 鉴权未返回 access token")
        self._access, self._refresh = data["access"], data.get("refresh")

    def _get(self, path, params=None):
        if not self._access:
            self._authenticate()
        for attempt in range(2):
            response = self._send("GET", path, params=params, headers={"Authorization": f"Bearer {self._access}"})
            if response.status_code == 401 and attempt == 0:
                self._authenticate(refresh=True)
                continue
            return self._decode(response)

    def get_customer_warehouses(self):
        return [{"code": str(code), "name": self._warehouse_map.get(str(code), f"LOCAD-{code}"), "country": ""}
                for code in self.cfg.warehouses]

    def _warehouse(self, code):
        code = str(code or "").strip()
        if code not in {str(w) for w in self.cfg.warehouses}:
            raise ValueError(f"Locad 仓库 {code} 未配置授权同步范围")
        return code

    def _products(self, sku=None, max_pages=10000):
        offset, seen = 0, set()
        for _ in range(max_pages):
            params = {"limit": self.cfg.page_size, "offset": offset}
            if sku:
                params["sku"] = sku
            data = self._get("/openapi/v2/products/inventory/", params=params)
            if not isinstance(data, dict) or not isinstance(data.get("results"), list):
                raise LocadAPIError("Locad 商品分页格式异常")
            rows = data["results"]
            for row in rows:
                if not isinstance(row, dict) or not row.get("id") or not row.get("sku"):
                    raise LocadAPIError("Locad 商品缺少 ID 或 SKU")
                if row.get("brand") is not None and str(row["brand"]) != str(self.cfg.brand_id):
                    raise LocadAPIError("Locad 返回其他品牌的商品，已停止同步")
                if str(row["id"]) in seen:
                    raise LocadAPIError("Locad 商品分页重复，已停止同步")
                seen.add(str(row["id"]))
                yield row
            next_url = data.get("next")
            if not next_url:
                if data.get("count") is not None and offset + len(rows) < int(data["count"]):
                    raise LocadAPIError("Locad 商品分页提前结束")
                return
            if not rows:
                raise LocadAPIError("Locad 返回空分页但仍有下一页")
            # Only consume the offset, never forward credentials to a response URL.
            if not isinstance(next_url, str):
                raise LocadAPIError("Locad 下一页链接格式异常")
            next_offset = parse_qs(urlsplit(next_url).query).get("offset", [None])[0]
            if next_offset is None or not str(next_offset).isdigit() or int(next_offset) != offset + len(rows):
                raise LocadAPIError("Locad 下一页 offset 无效")
            offset = int(next_offset)
        raise LocadAPIError("Locad 商品同步超过分页上限")

    def query_product_stock(self, product_id):
        data = self._get(f"/openapi/v2/products/inventory/stock/{int(product_id)}/")
        if not isinstance(data, list):
            raise LocadAPIError("Locad 库存响应格式异常")
        return data

    def iter_return_orders(self, start_date, end_date, search=None, max_pages=1000, on_page=None):
        offset, seen = 0, set()
        for _ in range(max_pages):
            params = {"limit": min(self.cfg.page_size, 100), "offset": offset, "ordering": "created_datetime,id"}
            if start_date:
                params["start_date"] = start_date
            if end_date:
                params["end_date"] = end_date
            if search:
                params["search"] = search
            # Locad currently returns HTTP 500 for the documented warehouse filter.
            # Fetch the brand-scoped list and validate warehouse ownership on details.
            data = self._get("/openapi/v2/return_orders/", params)
            if not isinstance(data, dict) or not isinstance(data.get("results"), list):
                raise LocadAPIError("Locad 退货分页格式异常")
            rows = data["results"]
            for row in rows:
                if not isinstance(row, dict) or not str(row.get("id") or "").isdigit():
                    raise LocadAPIError("Locad 退货单缺少有效 ID")
                if str(row["id"]) in seen:
                    raise LocadAPIError("Locad 退货分页重复，已停止同步")
                seen.add(str(row["id"]))
            if on_page:
                on_page({"window_total": data.get("count"), "page_number": _ + 1, "page_offset": offset})
            yield rows
            if not data.get("next"):
                if data.get("count") is not None and offset + len(rows) < int(data["count"]):
                    raise LocadAPIError("Locad 退货分页提前结束")
                return
            next_url = data["next"]
            if not isinstance(next_url, str) or not rows:
                raise LocadAPIError("Locad 退货下一页格式异常")
            value = parse_qs(urlsplit(next_url).query).get("offset", [None])[0]
            if value is None or not str(value).isdigit() or int(value) != offset + len(rows):
                raise LocadAPIError("Locad 退货下一页 offset 无效")
            offset = int(value)
        raise LocadAPIError("Locad 退货超过分页上限，水位线未推进")

    def get_return_order(self, order_id):
        data = self._get(f"/openapi/v2/return_orders/{int(order_id)}/")
        if not isinstance(data, dict) or str(data.get("id")) != str(order_id):
            raise LocadAPIError("Locad 退货详情 ID 不匹配")
        return data

    def fetch_inventory(self, warehouse_code: str, supplier_code: str, skus: Optional[List[str]] = None, **kwargs):
        warehouse_code = self._warehouse(warehouse_code)
        items = []
        for product in self._products(",".join(skus) if skus else None):
            stocks = product.get("stocks")
            if stocks is None:
                stocks = self.query_product_stock(product["id"])
            if not isinstance(stocks, list):
                raise LocadAPIError("Locad 商品 stocks 格式异常")
            for stock in stocks:
                if not isinstance(stock, dict):
                    raise LocadAPIError("Locad 库存条目格式异常")
                if str(stock.get("warehouse_id")) != warehouse_code:
                    continue
                name = stock.get("warehouse_name") or f"LOCAD-{warehouse_code}"
                self._warehouse_map[warehouse_code] = name
                quantity = int(stock.get("quantity") or 0)
                buffer = int(stock.get("buffer_quantity") or 0)
                reserved = sum(int(stock.get(k) or 0) for k in ("reserved_quantity", "locked_quantity", "bulk_order_reserved_quantity"))
                items.append(StandardInventoryItem(
                    supplier_code=supplier_code, warehouse_code=warehouse_code, warehouse_name=name,
                    country=self._country(stock.get("country")), sku=product["sku"], sku_name=product.get("name") or "",
                    in_warehouse_quantity=int(stock["total_quantity"]) if stock.get("total_quantity") is not None else quantity + buffer,
                    stock_quantity=quantity,
                    available_quantity=int(stock["sellable_stock"]) if stock.get("sellable_stock") is not None else max(0, quantity - reserved),
                    occupy_quantity=reserved, unshipped_quantity=int(stock.get("reserved_quantity") or 0) + int(stock.get("bulk_order_reserved_quantity") or 0),
                    is_locked="锁定" if int(stock.get("locked_quantity") or 0) else "正常",
                    raw_data={"product_id": product["id"], "sku": product["sku"], "name": product.get("name"), **stock},
                ))
        return items

    @staticmethod
    def _country(country):
        return {"Philippines": "PH", "Malaysia": "MY", "Singapore": "SG", "Indonesia": "ID", "Thailand": "TH", "Vietnam": "VN", "United States": "US", "Australia": "AU"}.get(country, country or "")

    @staticmethod
    def _measure(value, unit, factors):
        if value is None or value == "":
            return 0
        factor = factors.get((unit or "").upper())
        if factor is None:
            raise LocadAPIError(f"Locad 未知计量单位: {unit}")
        return float(Decimal(str(value)) * Decimal(str(factor)))

    def fetch_products(self, supplier_code, customer_sku=None, warehouse_code=None, update_time_from=None, max_pages=10000):
        if warehouse_code:
            self._warehouse(warehouse_code)
        items = []
        for row in self._products(customer_sku, max_pages):
            stocks = row.get("stocks") or []
            if not isinstance(stocks, list) or any(not isinstance(s, dict) for s in stocks):
                raise LocadAPIError("Locad 商品 stocks 格式异常")
            matching = [s for s in stocks if str(s.get("warehouse_id")) in {str(w) for w in self.cfg.warehouses}]
            main = next((s for s in matching if str(s.get("warehouse_id")) == str(warehouse_code)), None) if warehouse_code else next(iter(matching), None)
            main = main or {}
            dimension = {k: self._measure(row.get("dimension_" + k), row.get("dimension_unit") or "CM", {"MM": .1, "CM": 1, "MT": 100, "IN": 2.54}) for k in ("length", "width", "height")}
            items.append(StandardProductItem(
                supplier_code=supplier_code, system_code="LOCAD", product_id=str(row["id"]), customer_sku=row["sku"], product_sku=row["sku"],
                product_name=row.get("name") or "", ean=row.get("upc") or "", status=1 if row.get("active", True) else 2,
                status_description="正常" if row.get("active", True) else "停售", ref_cost_price=float(row.get("cost_price") or 0),
                main_warehouse_code=str(main.get("warehouse_id") or ""), main_warehouse_name=main.get("warehouse_name") or "",
                weight=self._measure(row.get("weight"), row.get("weight_unit") or "GR", {"GR": 1, "GM": 1, "KG": 1000, "LB": 453.59237}),
                **dimension, raw_data=row,
            ))
        return items
