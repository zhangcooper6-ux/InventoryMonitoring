import hashlib
import json
import time
import logging
import requests
from datetime import datetime, timezone, timedelta
from typing import List, Dict, Any, Optional

from adapters.base_adapter import BaseWarehouseAdapter, StandardInventoryItem, StandardProductItem
from config.settings import settings

logger = logging.getLogger(__name__)

TZ_UTC8 = timezone(timedelta(hours=8))


class ZtoApAdapter(BaseWarehouseAdapter):
    """
    中通亚太海外仓开放平台接口适配器 (V2.0)
    生产环境域名: https://openapi.blueorigin.cc
    系统标识: ZTO_AP
    """

    # 4.4 仓库编码官方字典 (仓库编码 -> 仓库名称、国家二字码)
    ZTO_WAREHOUSE_DICT: Dict[str, Dict[str, str]] = {
        "MY01KL": {"name": "马来西亚巴生仓", "country": "MY"},
        "TH01BKK": {"name": "泰国曼谷仓", "country": "TH"},
        "ID03TGR": {"name": "印尼坦格朗仓", "country": "ID"},
        "ID01JKT": {"name": "印尼雅加达仓", "country": "ID"},
        "ID02JKT": {"name": "印尼雅加达三仓", "country": "ID"},
        "PH01MNL": {"name": "菲律宾马尼拉仓", "country": "PH"},
        "PH02MNL": {"name": "菲律宾马尼拉二仓", "country": "PH"},
        "PH03BY": {"name": "菲律宾布拉干仓", "country": "PH"},
        "SG01SIN": {"name": "新加坡仓", "country": "SG"},
        "VN01HAN": {"name": "越南河内仓", "country": "VN"},
        "VN01BN": {"name": "越南北宁仓", "country": "VN"},
        "VN02SGN": {"name": "越南胡志明仓", "country": "VN"},
        "AE01DXB": {"name": "迪拜一仓", "country": "AE"},
        "JP01TYO": {"name": "日本东京仓", "country": "JP"},
        "US01LAX": {"name": "美西洛杉矶仓", "country": "US"},
        "US02NYC": {"name": "美东纽约仓", "country": "US"},
        "MX01MEX": {"name": "墨西哥城一仓", "country": "MX"},
        "DE01FRA": {"name": "德国法兰克福仓", "country": "DE"},
        "GB01LON": {"name": "英国伦敦仓", "country": "GB"},
        "ES01MAD": {"name": "西班牙马德里仓", "country": "ES"},
        "CN01DG": {"name": "中国东莞仓", "country": "CN"},
        "HK01HKG": {"name": "中国香港仓", "country": "HK"},
        "TW01TPE": {"name": "中国台湾桃园仓", "country": "TW"},
    }

    def __init__(
        self,
        base_url: str = None,
        app_key: str = None,
        app_secret: str = None,
        supplier_code: str = None,
    ):
        cfg = getattr(settings, "zto_ap", None)
        self.base_url = (base_url or (cfg.base_url if cfg else "https://openapi.blueorigin.cc")).rstrip("/")
        self.app_key = app_key or (cfg.app_key if cfg else "")
        self.app_secret = app_secret or (cfg.app_secret if cfg else "")
        self.default_supplier_code = supplier_code or (cfg.supplier_code if cfg else "SUP_ZTO_AP_01")
        self.owner_code = getattr(cfg, "owner_code", "CS260375") if cfg else "CS260375"
        self.page_size = cfg.page_size if cfg else 100
        self.warehouses = list(getattr(cfg, "warehouses", None) or ["MY01KL", "TH01BKK", "ID03TGR"])

    def get_system_name(self) -> str:
        return "ZTO_AP"

    @staticmethod
    def generate_signature(
        app_key: str,
        app_secret: str,
        body_str: Optional[str],
        timestamp: str,
        url_params: Optional[Dict[str, Any]] = None,
    ) -> str:
        """
        中通亚太开放平台 2.3 签名算法:
        1. URL参数按key字母升序排列，拼接为 keyvaluekeyvalue
        2. 拼接 AppKey + AppSecret + Timestamp
        3. 若有 JSON 请求体，对请求体 UTF-8 字节做一次 MD5 (hex小写) 并拼接在末尾
        4. 对整个待签名字符串做 MD5 (hex小写) 得到 Sign
        """
        sb: List[str] = []
        if url_params:
            for k in sorted(url_params.keys()):
                val = url_params[k]
                if val is not None:
                    sb.append(f"{k}{val}")
        sb.append(app_key)
        sb.append(app_secret)
        sb.append(str(timestamp))
        if body_str is not None:
            body_md5 = hashlib.md5(body_str.encode("utf-8")).hexdigest()
            sb.append(body_md5)
        raw = "".join(sb)
        return hashlib.md5(raw.encode("utf-8")).hexdigest()

    def _post(self, path: str, payload: Dict[str, Any], url_params: Optional[Dict[str, Any]] = None, timeout: int = 20) -> Dict[str, Any]:
        """统一发送带中通亚太签名头的 POST JSON 请求"""
        url = f"{self.base_url}/{path.lstrip('/')}"
        body_str = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
        timestamp = str(int(time.time() * 1000))
        sign = self.generate_signature(
            app_key=self.app_key,
            app_secret=self.app_secret,
            body_str=body_str,
            timestamp=timestamp,
            url_params=url_params,
        )
        headers = {
            "Content-Type": "application/json",
            "AppKey": self.app_key,
            "Timestamp": timestamp,
            "Sign": sign,
        }
        try:
            resp = requests.post(
                url,
                params=url_params,
                data=body_str.encode("utf-8"),
                headers=headers,
                timeout=timeout,
            )
            resp.encoding = "utf-8"
            return resp.json()
        except Exception as e:
            logger.error(f"[ZtoApAdapter] POST {url} failed: {e}")
            return {"success": False, "code": "500", "msg": f"Request failed: {str(e)}", "data": {}}

    @staticmethod
    def _parse_iso_time(val: Optional[str]) -> Optional[str]:
        """将中通亚太返回的 ISO 时间 (如 2026-09-30T02:46:15.000+00:00) 转为本地北京时间字符串 YYYY-MM-DD HH:MM:SS"""
        if not val:
            return None
        s = str(val).strip()
        try:
            if "T" in s:
                dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
                if dt.tzinfo is not None:
                    dt = dt.astimezone(TZ_UTC8)
                return dt.strftime("%Y-%m-%d %H:%M:%S")
            return s[:19]
        except Exception:
            return s.replace("T", " ")[:19]

    @staticmethod
    def _mm_to_cm(val: Any) -> float:
        """中通亚太尺寸单位为 mm (毫米)，转换为系统主档统一的 cm (厘米)"""
        if val is None or val == "":
            return 0.0
        try:
            return round(float(val) / 10.0, 3)
        except Exception:
            return 0.0

    def query_goods_page_detail(
        self,
        current_page: int = 1,
        page_size: int = 100,
        sku_id: Optional[str] = None,
        sku_id_list: Optional[List[str]] = None,
        external_sku_id: Optional[str] = None,
        external_sku_id_list: Optional[List[str]] = None,
        barcode: Optional[str] = None,
        barcode_list: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """
        调用中通亚太 2.2 商品分页查询接口: [POST] /api/erp/goods/pageDetail
        """
        payload: Dict[str, Any] = {
            "currentPage": max(1, int(current_page)),
            "pageSize": min(max(1, int(page_size)), 200),
        }
        if sku_id:
            payload["skuId"] = sku_id
        if sku_id_list:
            payload["skuIdList"] = sku_id_list[:500]
        if external_sku_id:
            payload["externalSkuId"] = external_sku_id
        if external_sku_id_list:
            payload["externalSkuIdList"] = external_sku_id_list[:500]
        if barcode:
            payload["barcode"] = barcode
        if barcode_list:
            payload["barcodeList"] = barcode_list[:500]

        return self._post("/api/erp/goods/pageDetail", payload)

    def fetch_products(
        self,
        supplier_code: str = None,
        customer_sku: Optional[str] = None,
        warehouse_code: Optional[str] = None,
        update_time_from: Optional[str] = None,
        max_pages: int = 200,
    ) -> List[StandardProductItem]:
        """
        拉取中通亚太海外仓商品主档并转换为统一 StandardProductItem 实体列表
        """
        target_supplier = supplier_code or self.default_supplier_code or "SUP_ZTO_AP_01"
        # 若调用方未显式改掉元仓默认供应商 SUP_USMILE_01，在中通亚太适配器中自动区分使用 SUP_ZTO_AP_01
        if not target_supplier or target_supplier == "SUP_USMILE_01":
            target_supplier = self.default_supplier_code or "SUP_ZTO_AP_01"

        ext_sku_single: Optional[str] = None
        ext_sku_list: Optional[List[str]] = None
        if customer_sku:
            tokens = [t.strip() for t in customer_sku.replace(",", " ").split() if t.strip()]
            if len(tokens) == 1:
                ext_sku_single = tokens[0]
            elif len(tokens) > 1:
                ext_sku_list = tokens[:500]

        items: List[StandardProductItem] = []
        current_page = 1
        page_size = min(self.page_size or 100, 200)

        while current_page <= max_pages:
            res = self.query_goods_page_detail(
                current_page=current_page,
                page_size=page_size,
                external_sku_id=ext_sku_single,
                external_sku_id_list=ext_sku_list,
            )
            if not res or not res.get("success"):
                logger.warning(f"[ZtoApAdapter] query_goods_page_detail failed on page {current_page}: {res}")
                break

            page_data = res.get("data") or {}
            data_list = page_data.get("data") or []
            total_count = int(page_data.get("total") or 0)

            if not data_list:
                break

            for row in data_list:
                goods = row.get("goods") or row
                ext_sku = str(goods.get("externalSkuId") or "").strip()
                sys_sku = str(goods.get("skuId") or "").strip()
                c_sku = ext_sku or sys_sku
                if not c_sku:
                    continue

                approval_status = str(goods.get("approvalStatus") or "").strip()
                is_deleted = bool(goods.get("deleted") or row.get("deleted"))
                is_ban = bool(goods.get("isBanPurchase"))

                if is_deleted or is_ban:
                    status_val = 2
                elif approval_status in ("COMPLETED", "APPROVED", "NORMAL", ""):
                    status_val = 1
                else:
                    status_val = 1

                status_desc_map = {
                    "COMPLETED": "正常(备案完成)",
                    "PENDING": "待审核",
                    "REJECTED": "审核驳回",
                }
                status_desc = status_desc_map.get(approval_status, approval_status or "正常")
                if is_deleted:
                    status_desc = "已删除"

                phys_attrs = goods.get("physicalAttrs")
                if isinstance(phys_attrs, list):
                    attr_str = ",".join(str(x) for x in phys_attrs if x is not None)
                else:
                    attr_str = str(phys_attrs or "")

                type_parts = []
                if goods.get("ownerCode"):
                    type_parts.append(f"货主:{goods.get('ownerCode')}")
                if goods.get("isElectricalDevice") is True:
                    type_parts.append("带电")
                if goods.get("isMedicalDevice") is True:
                    type_parts.append("医疗器械")
                product_type_str = ",".join(type_parts)

                items.append(
                    StandardProductItem(
                        supplier_code=target_supplier,
                        system_code=self.get_system_name(),
                        product_id=str(goods.get("id") or row.get("id") or ""),
                        customer_sku=c_sku,
                        product_sku=sys_sku,
                        product_name=str(goods.get("nameEn") or goods.get("name") or ""),
                        product_cn_name=str(goods.get("name") or goods.get("nameEn") or ""),
                        category_id=str(goods.get("categoryLevel1") or ""),
                        category_name=str(goods.get("categoryLevel1Name") or ""),
                        brand_name=str(goods.get("brand") or goods.get("ownerName") or ""),
                        product_model=str(goods.get("modelNumber") or goods.get("specification") or ""),
                        product_attr=attr_str,
                        product_type=product_type_str,
                        unit=str(goods.get("basicUnit") or ""),
                        status=status_val,
                        status_description=status_desc,
                        main_warehouse_code=str(warehouse_code or goods.get("ownerCode") or ""),
                        main_warehouse_name=str(goods.get("ownerName") or ""),
                        ref_cost_price=0.0,
                        ean=str(goods.get("barcode") or ""),
                        length=self._mm_to_cm(goods.get("length")),
                        width=self._mm_to_cm(goods.get("width")),
                        height=self._mm_to_cm(goods.get("height")),
                        weight=float(goods.get("grossWeight") or goods.get("netWeight") or 0.0),
                        package_length=self._mm_to_cm(goods.get("boxLength")),
                        package_width=self._mm_to_cm(goods.get("boxWidth")),
                        package_height=self._mm_to_cm(goods.get("boxHeight")),
                        package_weight=float(goods.get("boxWeight") or goods.get("grossWeight") or 0.0),
                        create_time=self._parse_iso_time(goods.get("createTime") or row.get("createTime")),
                        update_time=self._parse_iso_time(goods.get("updateTime") or row.get("updateTime")),
                        raw_data=row,
                    )
                )

            if len(data_list) < page_size or (total_count > 0 and len(items) >= total_count):
                break
            current_page += 1

        return items

    def get_customer_warehouses(self) -> List[Dict[str, Any]]:
        """
        返回中通亚太已开通/配置的目标海外仓列表
        每项格式与元仓适配器对齐: {"code": "MY01KL", "name": "马来西亚巴生仓", "country": "MY"}
        """
        result: List[Dict[str, Any]] = []
        for wh_code in self.warehouses:
            code = str(wh_code).strip().upper()
            if not code:
                continue
            meta = self.ZTO_WAREHOUSE_DICT.get(code, {})
            result.append({
                "code": code,
                "name": meta.get("name") or f"中通亚太-{code}",
                "country": meta.get("country") or code[:2],
            })
        return result

    def query_inventory(
        self,
        warehouse_code: str,
        page: int = 1,
        page_size: int = 500,
    ) -> Dict[str, Any]:
        """
        调用中通亚太 2.7 库存查询接口: [POST] /api/erp/inventory/query
        请求参数:
          - warehouseCode (String, 必填): 仓库编码
          - page (Integer, 必填): 当前页码
          - pageSize (Integer, 必填): 每页条目数量，最大 500
        """
        payload: Dict[str, Any] = {
            "warehouseCode": str(warehouse_code).strip(),
            "page": max(1, int(page)),
            "pageSize": min(max(1, int(page_size)), 500),
        }
        return self._post("/api/erp/inventory/query", payload)

    def _fetch_single_warehouse_inventory(
        self,
        warehouse_code: str,
        target_supplier: str,
        sku_filter_set: Optional[set] = None,
    ) -> List[StandardInventoryItem]:
        """
        分页拉取单个中通亚太仓库的全部库存行，并按 skuId 聚合多库存状态类型:
          - ZP: 正常/正品 -> available_quantity (可用库存)
          - DJ: 冻结 -> occupy_quantity (占用/冻结库存)
          - CC: 不良品
          - GQ: 过期
          - LX: 临期
          - JQ: 近期
        """
        wh_code = str(warehouse_code).strip().upper()
        if not wh_code:
            return []

        wh_meta = self.ZTO_WAREHOUSE_DICT.get(wh_code, {})
        wh_name = wh_meta.get("name") or f"中通亚太-{wh_code}"
        country_code = wh_meta.get("country") or wh_code[:2]

        page = 1
        page_size = 500
        max_pages = 200
        fetched_rows = 0
        owner_code = self.owner_code

        # 按 skuId 聚合: {skuId: {"types": {"ZP": 0, ...}, "records": [...]}}
        sku_agg: Dict[str, Dict[str, Any]] = {}

        while page <= max_pages:
            res = self.query_inventory(warehouse_code=wh_code, page=page, page_size=page_size)
            if not res or not res.get("success"):
                logger.warning(f"[ZtoApAdapter] query_inventory failed for WH={wh_code} page={page}: {res}")
                break

            data_obj = res.get("data") or {}
            if not isinstance(data_obj, dict):
                break

            if data_obj.get("ownerCode"):
                owner_code = str(data_obj.get("ownerCode"))
            total_rows = int(data_obj.get("total") or 0)
            goods_list = data_obj.get("goodsList") or []

            if not goods_list:
                break

            for row in goods_list:
                sku_id = str(row.get("skuId") or "").strip()
                if not sku_id:
                    continue
                if sku_filter_set and sku_id not in sku_filter_set:
                    continue

                inv_type = str(row.get("inventoryType") or "ZP").strip().upper()
                try:
                    qty = int(float(row.get("goodsNum") or 0))
                except Exception:
                    qty = 0

                if sku_id not in sku_agg:
                    sku_agg[sku_id] = {
                        "types": {"ZP": 0, "DJ": 0, "CC": 0, "GQ": 0, "LX": 0, "JQ": 0},
                        "records": [],
                    }
                sku_agg[sku_id]["types"][inv_type] = sku_agg[sku_id]["types"].get(inv_type, 0) + qty
                sku_agg[sku_id]["records"].append(row)

            fetched_rows += len(goods_list)
            if len(goods_list) < page_size or (total_rows > 0 and fetched_rows >= total_rows):
                break
            page += 1

        items: List[StandardInventoryItem] = []
        for sku_id, agg in sku_agg.items():
            tmap = agg["types"]
            zp_qty = int(tmap.get("ZP", 0))
            dj_qty = int(tmap.get("DJ", 0))
            cc_qty = int(tmap.get("CC", 0))
            gq_qty = int(tmap.get("GQ", 0))
            lx_qty = int(tmap.get("LX", 0))
            jq_qty = int(tmap.get("JQ", 0))

            # 良品储位库存 = 正品(ZP) + 冻结(DJ)
            good_stock = zp_qty + dj_qty
            # 物理在库总库存 = 全部状态之和 (含不良品 CC、过期 GQ、临期 LX、近期 JQ)
            total_in_wh = sum(int(v) for v in tmap.values())

            extra_parts: List[str] = []
            if dj_qty > 0:
                extra_parts.append(f"冻结:{dj_qty}")
            if cc_qty > 0:
                extra_parts.append(f"不良:{cc_qty}")
            if gq_qty > 0:
                extra_parts.append(f"过期:{gq_qty}")
            if lx_qty > 0:
                extra_parts.append(f"临期:{lx_qty}")
            if jq_qty > 0:
                extra_parts.append(f"近期:{jq_qty}")

            is_locked_str = "正常" if not extra_parts else f"正常 ({', '.join(extra_parts)})"

            raw_payload = {
                "ownerCode": owner_code,
                "warehouseCode": wh_code,
                "warehouseName": wh_name,
                "country": country_code,
                "skuId": sku_id,
                "ZP_正品": zp_qty,
                "DJ_冻结": dj_qty,
                "CC_不良品": cc_qty,
                "GQ_过期": gq_qty,
                "LX_临期": lx_qty,
                "JQ_近期": jq_qty,
                "goodsList": agg["records"],
            }

            items.append(
                StandardInventoryItem(
                    supplier_code=target_supplier,
                    warehouse_code=wh_code,
                    warehouse_name=wh_name,
                    country=country_code,
                    sku=sku_id,
                    sku_name="",  # 在 SyncService.save_target_items 中关联 TargetProduct 自动补全品名
                    in_warehouse_quantity=total_in_wh,
                    stock_quantity=good_stock,
                    available_quantity=zp_qty,
                    occupy_quantity=dj_qty,
                    unshipped_quantity=0,
                    transit_quantity=0,
                    wait_shelf_quantity=0,
                    is_locked=is_locked_str,
                    raw_data=raw_payload,
                )
            )

        return items

    def fetch_inventory(
        self,
        warehouse_code: str,
        supplier_code: str,
        skus: Optional[List[str]] = None,
        **kwargs,
    ) -> List[StandardInventoryItem]:
        """
        拉取中通亚太海外仓库存 (对应 2.7 库存查询 /api/erp/inventory/query)
        严格使用供应商 SUP_ZTO_AP_01 与系统 ZTO_AP，与 YUANCANG 完全隔离。
        """
        target_supplier = supplier_code or self.default_supplier_code or "SUP_ZTO_AP_01"
        if not target_supplier or target_supplier == "SUP_USMILE_01":
            target_supplier = self.default_supplier_code or "SUP_ZTO_AP_01"

        sku_filter_set = {str(s).strip() for s in skus if str(s).strip()} if skus else None

        if warehouse_code and str(warehouse_code).strip():
            return self._fetch_single_warehouse_inventory(
                warehouse_code=str(warehouse_code).strip(),
                target_supplier=target_supplier,
                sku_filter_set=sku_filter_set,
            )

        # 未指定单个仓库时，遍历客户所有已开通的中通亚太仓库
        all_items: List[StandardInventoryItem] = []
        for wh in self.get_customer_warehouses():
            wh_code = wh.get("code")
            if not wh_code:
                continue
            wh_items = self._fetch_single_warehouse_inventory(
                warehouse_code=wh_code,
                target_supplier=target_supplier,
                sku_filter_set=sku_filter_set,
            )
            all_items.extend(wh_items)
        return all_items
