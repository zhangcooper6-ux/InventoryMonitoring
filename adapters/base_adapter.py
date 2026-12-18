from abc import ABC, abstractmethod
from typing import List, Dict, Any, Optional
from pydantic import BaseModel

class StandardInventoryItem(BaseModel):
    """通用标准化库存实体"""
    supplier_code: str
    warehouse_code: str
    warehouse_name: Optional[str] = ""
    country: Optional[str] = ""
    sku: str
    sku_name: Optional[str] = ""
    in_warehouse_quantity: int = 0 # 实际物理在库库存 (inWarehouse)
    stock_quantity: int = 0        # 储位库存 (inventory)
    available_quantity: int = 0    # 可用库存 (available)
    occupy_quantity: int = 0     # 待出库/占用/锁定库存
    unshipped_quantity: int = 0  # 未发货/待出库数量
    transit_quantity: int = 0    # 在途/调拨/备货库存
    wait_shelf_quantity: int = 0 # 待上架库存
    is_locked: Optional[str] = "正常"
    raw_data: Optional[Dict[str, Any]] = None

class StandardProductItem(BaseModel):
    """下游海外仓系统标准化商品主档实体模型"""
    supplier_code: str
    system_code: str
    product_id: Optional[str] = ""
    customer_sku: str
    product_sku: Optional[str] = ""
    product_name: Optional[str] = ""
    product_cn_name: Optional[str] = ""
    category_id: Optional[str] = ""
    category_name: Optional[str] = ""
    brand_name: Optional[str] = ""
    product_model: Optional[str] = ""
    product_attr: Optional[str] = ""
    product_type: Optional[str] = ""
    unit: Optional[str] = ""
    status: int = 1
    status_description: Optional[str] = "正常"
    main_warehouse_code: Optional[str] = ""
    main_warehouse_name: Optional[str] = ""
    ref_cost_price: float = 0.0
    ean: Optional[str] = ""
    length: float = 0.0
    width: float = 0.0
    height: float = 0.0
    weight: float = 0.0
    package_length: float = 0.0
    package_width: float = 0.0
    package_height: float = 0.0
    package_weight: float = 0.0
    create_time: Optional[str] = None
    update_time: Optional[str] = None
    raw_data: Optional[Dict[str, Any]] = None

class StandardWarehouseItem(BaseModel):
    """通用仓库主档数据传输对象"""
    warehouse_id: str
    name: str
    code: Optional[str] = ""
    status: int = 1
    type: int = 1
    is_default: int = 2
    country_code: Optional[str] = ""
    province: Optional[str] = ""
    city: Optional[str] = ""
    area: Optional[str] = ""
    address: Optional[str] = ""
    zipcode: Optional[str] = ""
    contact: Optional[str] = ""
    telephone: Optional[str] = ""
    phone: Optional[str] = ""
    finance_code: Optional[str] = ""
    rejects_warehouse_id: Optional[str] = ""
    remark: Optional[str] = ""
    time_created: Optional[str] = None
    time_last_modified: Optional[str] = None
    raw_data: Optional[Dict[str, Any]] = None

class BaseWarehouseAdapter(ABC):
    """海外仓/ERP适配器抽象基类"""
    
    @abstractmethod
    def get_system_name(self) -> str:
        """返回适配系统标识: MABANG / YUANCANG / OTHER"""
        pass

    @abstractmethod
    def fetch_inventory(self, warehouse_code: str, supplier_code: str, skus: Optional[List[str]] = None, **kwargs) -> List[StandardInventoryItem]:
        """按仓库和供应商拉取库存数据并转为标准对象列表"""
        pass
