from datetime import datetime
from sqlalchemy import (
    Column, BigInteger, Integer, String, Numeric, DateTime, 
    Text, ForeignKey, UniqueConstraint, Index
)
from sqlalchemy.dialects.mysql import LONGTEXT, DATETIME, VARCHAR
from core.database import Base

class LocadReturnDownload(Base):
    __tablename__ = "locad_return_downloads"
    id = Column(String(32), primary_key=True)
    supplier_code = Column(String(64), nullable=False)
    brand_id = Column(Integer, nullable=False)
    status = Column(String(24), nullable=False)
    request_data = Column(Text, nullable=False)
    progress_data = Column(Text, nullable=False, default="{}")
    result_data = Column(Text)
    created_at = Column(DateTime().with_variant(DATETIME(fsp=6), "mysql"), default=datetime.now, nullable=False)
    updated_at = Column(DateTime, default=datetime.now, nullable=False)
    finished_at = Column(DateTime)
    __table_args__ = (Index("idx_locad_download_source", "supplier_code", "brand_id", "created_at"),)


class LocadReturnOrder(Base):
    __tablename__ = "locad_return_orders"
    id = Column(BigInteger, primary_key=True, autoincrement=True)
    supplier_code = Column(String(64), nullable=False)
    system_code = Column(String(32), nullable=False, default="LOCAD")
    brand_id = Column(Integer, nullable=False)
    locad_id = Column(BigInteger, nullable=False)
    marketplace_return_number = Column(String(128))
    wms_order_number = Column(String(128))
    wms_order_id = Column(String(128))
    original_order_number = Column(String(128))
    original_order_id = Column(String(64))
    warehouse_id = Column(String(64), nullable=False, default="")
    warehouse_name = Column(String(150))
    marketplace = Column(String(255))
    marketplace_type = Column(String(64))
    country = Column(String(32))
    marketplace_status = Column(String(255))
    mapped_status = Column(String(64))
    warehouse_status = Column(String(64))
    tracking_numbers = Column(Text)
    return_reasons = Column(Text)
    status_reason = Column(Text)
    expected_quantity = Column(Integer, nullable=True)
    received_quantity = Column(Integer, nullable=True)
    created_datetime = Column(DateTime, nullable=False)
    updated_datetime = Column(DateTime)
    return_created_on = Column(DateTime)
    return_completed_on = Column(DateTime)
    raw_data = Column(LONGTEXT().with_variant(Text, "sqlite"))
    sync_time = Column(DateTime, default=datetime.now, nullable=False)
    refresh_attempt_time = Column(DateTime)
    refresh_error = Column(Text)
    __table_args__ = (
        UniqueConstraint("supplier_code", "brand_id", "locad_id", name="uniq_locad_return"),
        Index("idx_locad_return_created", "created_datetime"),
        Index("idx_locad_return_original", "original_order_number"),
        Index("idx_locad_return_market_no", "marketplace_return_number"),
        Index("idx_locad_return_refresh", "supplier_code", "brand_id", "sync_time"),
        Index("idx_locad_return_attempt", "supplier_code", "brand_id", "refresh_attempt_time"),
    )


class LocadReturnOrderItem(Base):
    __tablename__ = "locad_return_order_items"
    id = Column(BigInteger, primary_key=True, autoincrement=True)
    supplier_code = Column(String(64), nullable=False)
    brand_id = Column(Integer, nullable=False)
    locad_id = Column(BigInteger, nullable=False)
    detail_kind = Column(String(32), nullable=False)
    line_id = Column(String(64), nullable=False)
    sku = Column(String(255))
    sku_type = Column(String(32))
    return_quantity = Column(Numeric(16, 4))
    purchased_quantity = Column(Integer)
    received_quantity = Column(Integer)
    return_reason = Column(Text)
    status = Column(String(255))
    tracking_status = Column(String(255))
    cost_price = Column(Numeric(16, 4))
    currency = Column(String(16))
    raw_data = Column(LONGTEXT().with_variant(Text, "sqlite"))
    __table_args__ = (
        UniqueConstraint("supplier_code", "brand_id", "locad_id", "detail_kind", "line_id", name="uniq_locad_return_item"),
        Index("idx_locad_return_item_parent", "supplier_code", "brand_id", "locad_id"),
        Index("idx_locad_return_item_sku", "sku"),
    )


class Supplier(Base):
    """供应商信息表"""
    __tablename__ = "suppliers"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    supplier_code = Column(String(64), unique=True, nullable=False, comment="供应商编码")
    supplier_name = Column(String(128), nullable=False, comment="供应商名称")
    contact_person = Column(String(64), nullable=True, comment="联系人")
    contact_phone = Column(String(64), nullable=True, comment="联系电话")
    status = Column(Integer, default=1, comment="状态: 1启用 0禁用")
    created_at = Column(DateTime, default=datetime.now, comment="创建时间")
    updated_at = Column(DateTime, default=datetime.now, onupdate=datetime.now, comment="更新时间")

class WarehouseMapping(Base):
    """仓库与下游海外仓/供应商映射关系表 (支持物理实体仓与独立马帮逻辑仓两种映射模式)"""
    __tablename__ = "warehouse_mappings"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    mapping_type = Column(String(32), nullable=False, default="LOGICAL", comment="映射主体类型: PHYSICAL 物理实体仓, LOGICAL 马帮逻辑仓")
    source_warehouse_code = Column(String(64), nullable=True, comment="源端仓库编码 (物理仓时为 physical_warehouse_code，逻辑仓时同 mabang_warehouse_id)")
    mabang_warehouse_id = Column(String(64), nullable=False, comment="关联/代表的马帮仓库ID或物理仓编码")
    mabang_warehouse_name = Column(String(128), nullable=False, comment="马帮仓库名称或物理仓名称")
    exclude_virtual_types = Column(String(255), nullable=True, comment="当为物理实体仓时，排除聚合的虚拟仓类型逗号分隔 (如: REJECTS,TRANSIT)")
    target_system = Column(String(32), nullable=False, default="YUANCANG", comment="目标系统标识: YUANCANG, etc.")
    target_warehouse_code = Column(String(64), nullable=False, comment="下游三方仓仓库编码")
    target_warehouse_name = Column(String(128), nullable=True, comment="下游三方仓仓库名称")
    supplier_code = Column(String(64), nullable=False, comment="关联的供应商标识/代码")
    is_active = Column(Integer, default=1, comment="是否启用: 1是 0否")
    created_at = Column(DateTime, default=datetime.now, comment="创建时间")
    updated_at = Column(DateTime, default=datetime.now, onupdate=datetime.now, comment="更新时间")

    __table_args__ = (
        UniqueConstraint("mabang_warehouse_id", "target_system", "target_warehouse_code", "supplier_code", name="uniq_wh_map"),
        Index("idx_wh_supplier", "supplier_code"),
    )

class PhysicalWarehouseMapping(Base):
    """物理仓与逻辑虚拟仓关系映射表 (用于马帮ERP仓库主档划分物理实体仓与逻辑仓)"""
    __tablename__ = "physical_warehouse_mappings"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    physical_warehouse_code = Column(String(64), nullable=False, comment="物理仓唯一编码 (如: WH_TH_BKK)")
    physical_warehouse_name = Column(String(128), nullable=False, comment="物理实体仓名称 (如: 泰国曼谷总仓)")
    mabang_warehouse_id = Column(String(64), nullable=False, unique=True, comment="马帮逻辑仓库唯一ID (对应 mabang_warehouse_master.warehouse_id)")
    mabang_warehouse_name = Column(String(128), nullable=True, comment="马帮逻辑仓库名称")
    virtual_type = Column(String(64), default="NORMAL", comment="虚拟仓/逻辑属性: NORMAL正常仓, REJECTS不良品仓, TRANSIT在途仓, PLATFORM平台仓, SAMPLE样品仓, OTHER其他")
    country_code = Column(String(32), nullable=True, comment="国家代码 (如 CN, TH, PH, ES)")
    city = Column(String(64), nullable=True, comment="物理仓所在城市")
    address = Column(String(255), nullable=True, comment="物理实体仓详细地址")
    remark = Column(String(500), nullable=True, comment="备注说明")
    is_active = Column(Integer, default=1, comment="是否启用: 1启用 0停用")
    created_at = Column(DateTime, default=datetime.now, comment="创建时间")
    updated_at = Column(DateTime, default=datetime.now, onupdate=datetime.now, comment="更新时间")

    __table_args__ = (
        Index("idx_pwm_phys_code", "physical_warehouse_code"),
        Index("idx_pwm_mb_wh_id", "mabang_warehouse_id"),
        Index("idx_pwm_country", "country_code"),
    )

class SkuMapping(Base):
    """SKU映射关系表 (马帮SKU <=> 海外仓SKU，支持按仓库维度细化换算倍数与通用配置)"""
    __tablename__ = "sku_mappings"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    supplier_code = Column(String(64), nullable=False, comment="所属供应商编码")
    mabang_sku = Column(String(64), nullable=False, comment="马帮ERP商品SKU")
    target_system = Column(String(32), nullable=False, default="YUANCANG", comment="下游三方仓系统标识")
    target_sku = Column(String(64), nullable=False, comment="下游三方仓商品SKU")
    target_warehouse_code = Column(String(64), nullable=False, default="", comment="指定下游仓库编码(空为通用)")
    mabang_warehouse_id = Column(String(64), nullable=False, default="", comment="指定马帮仓库ID或物理仓编码(空为通用)")
    sku_name = Column(String(255), nullable=True, comment="商品中文名称")
    ratio = Column(Numeric(10, 4), default=1.0000, comment="包装换算比例(默认1:1)")
    is_active = Column(Integer, default=1, comment="是否启用: 1是 0否")
    created_at = Column(DateTime, default=datetime.now, comment="创建时间")
    updated_at = Column(DateTime, default=datetime.now, onupdate=datetime.now, comment="更新时间")

    __table_args__ = (
        UniqueConstraint("supplier_code", "target_system", "mabang_sku", "target_sku", "target_warehouse_code", "mabang_warehouse_id", name="uniq_sku_wh_map"),
        Index("idx_mabang_sku", "mabang_sku"),
        Index("idx_target_sku", "target_sku"),
        Index("idx_sm_tg_wh", "target_warehouse_code"),
        Index("idx_sm_mb_wh", "mabang_warehouse_id"),
    )

class MabangInventory(Base):
    """马帮ERP库存镜像快照表 (含供应商维度)"""
    __tablename__ = "mabang_inventory"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    supplier_code = Column(String(64), nullable=False, comment="所属供应商标识")
    warehouse_id = Column(String(64), nullable=False, comment="马帮仓库ID")
    warehouse_name = Column(String(128), nullable=True, comment="马帮仓库名称")
    sku = Column(String(64), nullable=False, comment="马帮SKU")
    sku_name = Column(String(255), nullable=True, comment="商品名称")
    
    stock_quantity = Column(Integer, default=0, comment="马帮实际在库库存")
    waiting_quantity = Column(Integer, default=0, comment="待发货库存/占用库存")
    available_quantity = Column(Integer, default=0, comment="可用库存")
    transit_quantity = Column(Integer, default=0, comment="在途/调拨库存")
    raw_data = Column(Text, nullable=True, comment="原始接口返回JSON快照")
    sync_time = Column(DateTime, default=datetime.now, comment="同步时间")
    
    __table_args__ = (
        UniqueConstraint("supplier_code", "warehouse_id", "sku", name="uniq_mabang_inv"),
        Index("idx_mb_sku", "sku"),
        Index("idx_mb_wh", "warehouse_id"),
    )

class MabangWarehouseMaster(Base):
    """马帮ERP 仓库主档数据表"""
    __tablename__ = "mabang_warehouse_master"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    warehouse_id = Column(String(64), unique=True, nullable=False, comment="马帮仓库唯一ID (id)")
    name = Column(String(128), nullable=False, comment="仓库名称 (name)")
    code = Column(String(128), nullable=True, comment="仓库自定义编码 (code)")
    status = Column(Integer, default=1, comment="状态: 1启用 2停用 (status)")
    type = Column(Integer, default=1, comment="仓库类型: 1自建仓 2第三方仓等 (type)")
    is_default = Column(Integer, default=2, comment="是否默认仓: 1是 2否 (isDefault)")
    country_code = Column(String(32), nullable=True, comment="国家代码 (countryCode)")
    province = Column(String(64), nullable=True, comment="省份 (province)")
    city = Column(String(64), nullable=True, comment="城市 (city)")
    area = Column(String(64), nullable=True, comment="区/县 (area)")
    address = Column(String(255), nullable=True, comment="详细地址 (address)")
    zipcode = Column(String(32), nullable=True, comment="邮政编码 (zipcode)")
    contact = Column(String(64), nullable=True, comment="联系人 (contact)")
    telephone = Column(String(64), nullable=True, comment="联系座机 (telephone)")
    phone = Column(String(64), nullable=True, comment="联系手机 (phone)")
    finance_code = Column(String(64), nullable=True, comment="财务编码 (finance_code)")
    rejects_warehouse_id = Column(String(64), nullable=True, comment="不良品仓ID (rejects_warehouseId)")
    remark = Column(String(500), nullable=True, comment="备注 (remark)")
    time_created = Column(DateTime, nullable=True, comment="马帮系统创建时间 (timeCreated)")
    time_last_modified = Column(DateTime, nullable=True, comment="马帮系统最后修改时间 (timeLastModified)")
    raw_data = Column(Text, nullable=True, comment="接口返回的原始完整JSON")
    sync_time = Column(DateTime, default=datetime.now, comment="本地同步时间")

    __table_args__ = (
        Index("idx_mb_wh_name", "name"),
        Index("idx_mb_wh_status", "status"),
        Index("idx_mb_wh_code", "code"),
    )

class MabangSkuMaster(Base):
    """马帮ERP SKU主档数据表 (主SKU与库存SKU档案)"""
    __tablename__ = "mabang_sku_master"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    sales_sku = Column(String(128), nullable=True, comment="主SKU (salesSku)")
    stock_sku = Column(String(128), nullable=False, unique=True, comment="库存SKU (stockSku)")
    original_sku = Column(String(128), nullable=True, comment="原厂货号/条码 (originalSku)")
    name_cn = Column(String(255), nullable=True, comment="中文名称")
    name_en = Column(String(255), nullable=True, comment="英文名称")
    picture_url = Column(String(1000), nullable=True, comment="图片地址")
    category_id = Column(String(64), nullable=True, comment="分类ID")
    category_name = Column(String(128), nullable=True, comment="分类名称")
    brand_name = Column(String(128), nullable=True, comment="品牌名称")
    length = Column(Numeric(10, 2), default=0, comment="长(cm)")
    width = Column(Numeric(10, 2), default=0, comment="宽(cm)")
    height = Column(Numeric(10, 2), default=0, comment="高(cm)")
    weight = Column(Numeric(10, 2), default=0, comment="重量(g)")
    default_cost = Column(Numeric(12, 4), default=0, comment="默认成本")
    sale_price = Column(Numeric(12, 4), default=0, comment="销售价")
    status = Column(Integer, default=1, comment="状态 (3启用等)")
    has_battery = Column(Integer, default=2, comment="带电池 1是 2否")
    is_tort = Column(Integer, default=2, comment="侵权 1是 2否")
    magnetic = Column(Integer, default=2, comment="带磁 1是 2否")
    powder = Column(Integer, default=2, comment="粉末 1是 2否")
    is_paste = Column(Integer, default=2, comment="膏体 1是 2否")
    is_flammables = Column(Integer, default=2, comment="易燃品 1是 2否")
    is_knife = Column(Integer, default=2, comment="刀具 1是 2否")
    time_created = Column(DateTime, nullable=True, comment="马帮创建时间")
    time_modify = Column(DateTime, nullable=True, comment="马帮修改时间")
    raw_data = Column(Text, nullable=True, comment="原始JSON数据")
    sync_time = Column(DateTime, default=datetime.now, comment="同步入库时间")

    __table_args__ = (
        Index("idx_sales_sku", "sales_sku"),
        Index("idx_stock_sku", "stock_sku"),
        Index("idx_time_created", "time_created"),
    )

class MabangVirtualSku(Base):
    """Virtual SKU aliases belonging to an inventory SKU master."""
    __tablename__ = "mabang_virtual_skus"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    master_id = Column(BigInteger, ForeignKey("mabang_sku_master.id", ondelete="CASCADE"), nullable=False)
    virtual_sku = Column(String(128).with_variant(VARCHAR(128, collation="utf8mb4_bin"), "mysql"), nullable=False)
    created_at = Column(DateTime, default=datetime.now, nullable=False)
    __table_args__ = (
        UniqueConstraint("master_id", "virtual_sku", name="uk_mvs_master_sku"),
        Index("idx_mvs_virtual_sku", "virtual_sku"),
    )


class TargetInventory(Base):
    """下游三方仓库存镜像快照表 (含供应商维度)"""
    __tablename__ = "target_inventory"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    supplier_code = Column(String(64), nullable=False, comment="所属供应商标识")
    system_code = Column(String(32), nullable=False, comment="海外仓系统标识: YUANCANG")
    warehouse_code = Column(String(64), nullable=False, comment="海外仓仓库代码")
    warehouse_name = Column(String(128), nullable=True, comment="海外仓仓库名称")
    country = Column(String(32), nullable=True, comment="国家代码(如ID/PH/VN等)")
    target_sku = Column(String(64), nullable=False, comment="海外仓SKU")
    sku_name = Column(String(255), nullable=True, comment="海外仓商品名称")
    
    in_warehouse = Column(Integer, default=0, comment="实际物理在库库存(inWarehouse)")
    inventory = Column(Integer, default=0, comment="储位库存(inventory)")
    available = Column(Integer, default=0, comment="海外仓可用库存(available)")
    occupy = Column(Integer, default=0, comment="占用/冻结库存(occupy)")
    unshipped = Column(Integer, default=0, comment="待出库/未发货库存(unshipped)")
    prepare = Column(Integer, default=0, comment="预报在途/备货库存")
    wait_shelf = Column(Integer, default=0, comment="待上架库存")
    is_locked = Column(String(32), nullable=True, comment="锁定状态")
    raw_data = Column(Text, nullable=True, comment="原始接口返回快照")
    sync_time = Column(DateTime, default=datetime.now, comment="同步时间")

    __table_args__ = (
        UniqueConstraint("supplier_code", "system_code", "warehouse_code", "target_sku", name="uniq_target_inv"),
        Index("idx_target_sku", "target_sku"),
        Index("idx_target_wh", "warehouse_code"),
    )

class TargetProduct(Base):
    """下游海外仓通用商品主档表 (含供应商维度)"""
    __tablename__ = "target_product"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    supplier_code = Column(String(64), nullable=False, comment="所属供应商标识")
    system_code = Column(String(32), nullable=False, comment="海外仓系统标识: YUANCANG 等")
    product_id = Column(String(64), nullable=True, comment="海外仓平台商品唯一ID")
    customer_sku = Column(String(128), nullable=False, comment="客户SKU编码")
    product_sku = Column(String(128), nullable=True, comment="海外仓平台系统SKU")
    product_name = Column(String(255), nullable=True, comment="商品名称/英文名")
    product_cn_name = Column(String(255), nullable=True, comment="商品中文名称")
    category_id = Column(String(64), nullable=True, comment="分类ID")
    category_name = Column(String(128), nullable=True, comment="分类名称")
    brand_name = Column(String(128), nullable=True, comment="品牌名称")
    product_model = Column(String(128), nullable=True, comment="商品型号/规格型号")
    product_attr = Column(String(64), nullable=True, comment="商品属性(普货/带电等)")
    product_type = Column(String(64), nullable=True, comment="商品类型(包裹等)")
    unit = Column(String(64), nullable=True, comment="计量单位")
    status = Column(Integer, default=1, comment="状态码")
    status_description = Column(String(64), nullable=True, comment="状态描述(正常/废弃等)")
    main_warehouse_code = Column(String(64), nullable=True, comment="默认/主仓库代码")
    main_warehouse_name = Column(String(128), nullable=True, comment="默认/主仓库名称")
    ref_cost_price = Column(Numeric(12, 4), default=0, comment="参考成本价")
    ean = Column(String(64), nullable=True, comment="EAN/条码")
    length = Column(Numeric(10, 2), default=0, comment="商品长(cm)")
    width = Column(Numeric(10, 2), default=0, comment="商品宽(cm)")
    height = Column(Numeric(10, 2), default=0, comment="商品高(cm)")
    weight = Column(Numeric(10, 2), default=0, comment="商品毛重(g)")
    package_length = Column(Numeric(10, 2), default=0, comment="包装长(cm)")
    package_width = Column(Numeric(10, 2), default=0, comment="包装宽(cm)")
    package_height = Column(Numeric(10, 2), default=0, comment="包装高(cm)")
    package_weight = Column(Numeric(10, 2), default=0, comment="包装重(g)")
    create_time = Column(DateTime, nullable=True, comment="海外仓系统创建时间")
    update_time = Column(DateTime, nullable=True, comment="海外仓系统更新时间")
    raw_data = Column(Text, nullable=True, comment="接口下发完整原始JSON报文")
    sync_time = Column(DateTime, default=datetime.now, comment="本地同步时间")

    __table_args__ = (
        UniqueConstraint("supplier_code", "system_code", "customer_sku", name="uniq_tp_supplier_system_sku"),
        Index("idx_tp_sku", "customer_sku"),
        Index("idx_tp_prod_sku", "product_sku"),
        Index("idx_tp_status", "status"),
    )

class ReconciliationBatch(Base):
    """核对批次记录表"""
    __tablename__ = "reconciliation_batches"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    batch_no = Column(String(64), unique=True, nullable=False, comment="核对批次号")
    trigger_type = Column(String(32), default="AUTO", comment="触发方式: AUTO自动 / MANUAL手动")
    status = Column(String(32), default="RUNNING", comment="状态: RUNNING / COMPLETED / FAILED")
    total_sku_count = Column(Integer, default=0, comment="核对总SKU条数")
    diff_sku_count = Column(Integer, default=0, comment="存在差异SKU条数")
    match_sku_count = Column(Integer, default=0, comment="完全一致SKU条数")
    remark = Column(Text, nullable=True, comment="备注说明/异常信息")
    start_time = Column(DateTime, default=datetime.now, comment="开始时间")
    end_time = Column(DateTime, nullable=True, comment="结束时间")

class ReconciliationDetail(Base):
    """SKU级别差异核对明细表 (含差异率与多状态明细)"""
    __tablename__ = "reconciliation_details"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    batch_no = Column(String(64), nullable=False, comment="对应批次号")
    supplier_code = Column(String(64), nullable=False, comment="供应商标识")
    mabang_warehouse_id = Column(String(64), nullable=False, comment="马帮仓库ID")
    mabang_warehouse_name = Column(String(128), nullable=True, comment="马帮仓库名称")
    target_system = Column(String(32), nullable=False, comment="下游系统标识")
    target_warehouse_code = Column(String(64), nullable=False, comment="下游仓库Code")
    
    mabang_sku = Column(String(64), nullable=False, comment="马帮SKU")
    target_sku = Column(String(64), nullable=False, comment="下游三方仓SKU")
    sku_name = Column(String(255), nullable=True, comment="商品名称")
    ratio = Column(Numeric(10, 4), default=1.0000, comment="包装换算倍数")
    
    # 马帮库存数据
    mabang_stock_qty = Column(Integer, default=0, comment="马帮实际在库数")
    mabang_available_qty = Column(Integer, default=0, comment="马帮可用数")
    mabang_waiting_qty = Column(Integer, default=0, comment="马帮待发数")
    
    # 海外仓库存数据 (换算后)
    target_inventory_qty = Column(Integer, default=0, comment="下游在库物理数(折算后)")
    target_available_qty = Column(Integer, default=0, comment="下游可用数(折算后)")
    target_occupy_qty = Column(Integer, default=0, comment="下游占用/待发数(折算后)")
    
    # 海外仓原始抓取数据 (换算前原始值)
    raw_target_inventory_qty = Column(Integer, default=0, comment="下游原始在库物理数")
    raw_target_available_qty = Column(Integer, default=0, comment="下游原始可用数")
    raw_target_occupy_qty = Column(Integer, default=0, comment="下游原始占用数")
    
    # 差异计算 (在库物理差异 & 可用库存差异)
    diff_stock_qty = Column(Integer, default=0, comment="在库差异量 (马帮在库 - 下游在库)")
    diff_available_qty = Column(Integer, default=0, comment="可用差异量 (马帮可用 - 下游可用)")
    diff_stock_rate = Column(Numeric(8, 4), default=0.0000, comment="在库差异率 = |差异量| / Max(马帮在库, 下游在库)")
    diff_available_rate = Column(Numeric(8, 4), default=0.0000, comment="可用差异率 = |差异量| / Max(马帮可用, 下游可用)")
    
    diff_status = Column(String(32), default="MATCHED", comment="差异状态: MATCHED一致, DIFF差异, ONLY_MABANG仅马帮有, ONLY_TARGET仅三方有")
    is_abnormal = Column(Integer, default=0, comment="是否异常告警: 1是 0否")
    created_at = Column(DateTime, default=datetime.now, comment="核对创建时间")

    __table_args__ = (
        Index("idx_rd_batch", "batch_no"),
        Index("idx_rd_sku", "mabang_sku"),
        Index("idx_rd_supplier", "supplier_code"),
        Index("idx_rd_status", "diff_status"),
    )

class SystemConfig(Base):
    """系统动态配置表"""
    __tablename__ = "system_configs"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    config_key = Column(String(64), unique=True, nullable=False, comment="配置键")
    config_value = Column(Text, nullable=False, comment="配置值")
    description = Column(String(255), nullable=True, comment="配置描述")
    updated_at = Column(DateTime, default=datetime.now, onupdate=datetime.now, comment="更新时间")

class MabangInventoryOrder(Base):
    """马帮ERP 库存盘点单主表 (get-inventory-list-v2)"""
    __tablename__ = "mabang_inventory_order"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    inventory_no = Column(String(64), unique=True, nullable=False, comment="盘点单号 (inventoryNo)")
    warehouse_code = Column(String(64), nullable=True, comment="仓库编码 (warehouseCode)")
    warehouse_name = Column(String(128), nullable=True, comment="仓库名称 (warehouseName)")
    check_status = Column(String(32), nullable=True, comment="审核状态: 已完成 / 审批中 / 未通过 (checkStatus)")
    check_oper = Column(String(128), nullable=True, comment="审核人 (checkOper)")
    operator_id = Column(String(64), nullable=True, comment="操作人 (operatorId)")
    remark = Column(String(500), nullable=True, comment="备注 (remark)")
    total_sku_count = Column(Integer, default=0, comment="盘点包含SKU款数")
    total_diff_quantity = Column(Integer, default=0, comment="盘点总差异数量")
    time_created = Column(DateTime, nullable=True, comment="马帮创建时间 (createTime)")
    raw_data = Column(Text, nullable=True, comment="接口完整JSON报文")
    sync_time = Column(DateTime, default=datetime.now, comment="同步时间")

    __table_args__ = (
        Index("idx_mio_no", "inventory_no"),
        Index("idx_mio_wh", "warehouse_code"),
        Index("idx_mio_status", "check_status"),
        Index("idx_mio_time", "time_created"),
    )

class MabangInventoryOrderItem(Base):
    """马帮ERP 库存盘点单SKU明细表 (get-inventory-list-v2 skuData)"""
    __tablename__ = "mabang_inventory_order_item"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    inventory_no = Column(String(64), nullable=False, comment="盘点单号 (inventoryNo)")
    stock_sku = Column(String(64), nullable=False, comment="商品库存SKU (stockSku)")
    stock_name = Column(String(255), nullable=True, comment="商品名称 (stockName)")
    grid_code = Column(String(64), nullable=True, comment="仓位/库位 (gridCode)")
    quantity = Column(Integer, default=0, comment="盘点数量 (quantity)")
    history_quantity = Column(Integer, default=0, comment="盘点前数量 (historyQuantity)")
    difference = Column(Integer, default=0, comment="差异数量 = quantity - historyQuantity (difference)")
    raw_data = Column(Text, nullable=True, comment="明细原始快照")
    sync_time = Column(DateTime, default=datetime.now, comment="同步时间")

    __table_args__ = (
        Index("idx_mioi_no", "inventory_no"),
        Index("idx_mioi_sku", "stock_sku"),
        Index("idx_mioi_grid", "grid_code"),
    )

class MabangReturnOrder(Base):
    """马帮ERP 退货订单头表 (order-get-return-order-list)"""
    __tablename__ = "mabang_return_order"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    refunds_order_id = Column(String(64), unique=True, nullable=False, comment="退货订单唯一ID (refundsOrderId)")
    return_order_id = Column(String(64), nullable=True, comment="退货订单编号 (returnOrderId)")
    platform_order_id = Column(String(64), nullable=True, comment="马帮订单编号 (platformOrderId)")
    sales_record_number = Column(String(64), nullable=True, comment="交易号/平台订单编号 (salesRecordNumber)")
    shop_id = Column(String(64), nullable=True, comment="店铺ID (shopId)")
    shop_name = Column(String(128), nullable=True, comment="店铺名称 (shopName)")
    status = Column(String(32), nullable=True, comment="退货状态: 1待处理 2已退款 3已重发 4已完成 5已作废")
    receipt_status = Column(String(32), nullable=True, comment="收货状态: 1待收货 2部分收货 3收货完成")
    approval_status = Column(String(32), nullable=True, comment="审核状态: 1无需审核 2审核中 3审核通过 4已驳回 5无需审核 6待审核 7重新审核")
    return_status = Column(String(32), nullable=True, comment="退回状态: 0待退回 1退回中 2已退回 3包裹丢失")
    fba_flag = Column(String(32), nullable=True, comment="FBA标识: 1非FBA 2FBA")
    order_fee = Column(String(32), nullable=True, comment="订单总金额 (orderFee)")
    currency_id = Column(String(32), nullable=True, comment="平台币种 (currencyId)")
    country_code = Column(String(32), nullable=True, comment="国家编码 (countryCode)")
    country_cn = Column(String(64), nullable=True, comment="国家中文名 (countryNameCN)")
    buyer_name = Column(String(128), nullable=True, comment="买家姓名 (buyerName)")
    buyer_user_id = Column(String(128), nullable=True, comment="买家账号 (buyerUserId)")
    return_tracknumber = Column(String(128), nullable=True, comment="退货运单号 (return_tracknumber)")
    return_type = Column(String(64), nullable=True, comment="退货快递方式 (return_type)")
    push_result = Column(String(500), nullable=True, comment="下推海外仓结果 (push_result)")
    employee_name = Column(String(64), nullable=True, comment="登记人名称 (employeeName)")
    cancel_employee_name = Column(String(64), nullable=True, comment="作废人名称 (cancelEmployeeName)")
    remark = Column(Text, nullable=True, comment="备注 (remark)")
    total_sku_count = Column(Integer, default=0, comment="退货包含SKU款数")
    total_return_quantity = Column(Integer, default=0, comment="退货总数量 (quantity汇总)")
    total_received_quantity = Column(Integer, default=0, comment="实际入库总数量 (quantity1汇总)")
    create_date = Column(DateTime, nullable=True, comment="退货创建时间 (createDate)")
    refund_time = Column(DateTime, nullable=True, comment="退款时间 (refundTime)")
    in_time = Column(DateTime, nullable=True, comment="最近一次入库时间 (inTime)")
    update_time = Column(DateTime, nullable=True, comment="马帮更新时间 (update_time)")
    raw_data = Column(Text, nullable=True, comment="完整单据JSON报文")
    sync_time = Column(DateTime, default=datetime.now, comment="本地同步时间")

    __table_args__ = (
        Index("idx_mro_return_order_id", "return_order_id"),
        Index("idx_mro_plat_order_id", "platform_order_id"),
        Index("idx_mro_sales_rec_no", "sales_record_number"),
        Index("idx_mro_status", "status"),
        Index("idx_mro_receipt_status", "receipt_status"),
        Index("idx_mro_return_status", "return_status"),
        Index("idx_mro_fba_flag", "fba_flag"),
        Index("idx_mro_create_date", "create_date"),
        Index("idx_mro_update_time", "update_time"),
    )

class MabangReturnOrderItem(Base):
    """马帮ERP 退货订单商品明细表 (order-get-return-order-list item)"""
    __tablename__ = "mabang_return_order_item"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    refunds_order_id = Column(String(64), nullable=False, comment="退货订单唯一ID (refundsOrderId)")
    return_order_id = Column(String(64), nullable=True, comment="退货订单编号 (returnOrderId)")
    detail_id = Column(String(64), nullable=True, comment="明细ID (detailId)")
    stock_sku = Column(String(64), nullable=False, comment="库存SKU (stockSku)")
    stock_name = Column(String(255), nullable=True, comment="商品名称/标题 (title)")
    warehouse_id = Column(String(64), nullable=True, comment="仓库ID (stockWarehouseId)")
    warehouse_name = Column(String(128), nullable=True, comment="仓库名称 (stockWarehouseName)")
    warehouse_code = Column(String(64), nullable=True, comment="仓库编码 (warehouseCode)")
    grid_code = Column(String(64), nullable=True, comment="仓位 (stockGrid)")
    quantity = Column(Integer, default=0, comment="退货申请数量 (quantity)")
    quantity1 = Column(Integer, default=0, comment="实际入库数量 (quantity1)")
    quantity2 = Column(Integer, default=0, comment="可退数量 (quantity2)")
    sell_price = Column(String(32), nullable=True, comment="售价 (sellPrice)")
    cost_price = Column(String(32), nullable=True, comment="成本价 (cost_price)")
    status = Column(String(32), nullable=True, comment="明细状态: 8待处理 4已删除 (status)")
    stock_type = Column(String(32), nullable=True, comment="商品形态: 1实物 2虚拟 (stock_type)")
    raw_data = Column(Text, nullable=True, comment="明细原始快照")
    sync_time = Column(DateTime, default=datetime.now, comment="本地同步时间")

    __table_args__ = (
        Index("idx_mroi_ref_id", "refunds_order_id"),
        Index("idx_mroi_ret_id", "return_order_id"),
        Index("idx_mroi_sku", "stock_sku"),
        Index("idx_mroi_wh", "warehouse_code"),
    )

class YuancangReturnOrder(Base):
    """元仓海外仓 退货订单头表 (/api/openPlatform/return/list)"""
    __tablename__ = "yuancang_return_orders"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    return_order_sn = Column(String(64), unique=True, nullable=False, comment="元仓退货单号 (returnOrderSn)")
    customer_return_order_sn = Column(String(64), nullable=True, comment="客户退货单号 (customerReturnOrderSn)")
    customer_order_sn = Column(String(64), nullable=True, comment="客户订单号 (customerOrderSn)")
    platform_code = Column(String(64), nullable=True, comment="销售平台代码 (platformCode)")
    shop_name = Column(String(128), nullable=True, comment="销售店铺名称 (shopName)")
    site_code = Column(String(64), nullable=True, comment="站点代码 (siteCode)")
    platform_order_id = Column(String(64), nullable=True, comment="平台单号 (platformOrderId)")
    tracking_number = Column(String(128), nullable=True, comment="物流单号 (trackingNumber)")
    receive_warehouse_code = Column(String(64), nullable=True, comment="收货仓库编码 (receiveWarehouseCode)")
    receive_warehouse_name = Column(String(128), nullable=True, comment="收货仓库名称 (receiveWarehouseName)")
    owner_code = Column(String(64), nullable=True, comment="货主编码 (ownerCode)")
    owner_name = Column(String(128), nullable=True, comment="货主名称 (ownerName)")
    
    delivery_type = Column(Integer, nullable=True, comment="派送方式 (deliveryType)")
    delivery_type_desc = Column(String(64), nullable=True, comment="派送方式描述 (deliveryTypeDescription)")
    return_type = Column(Integer, nullable=True, comment="退件类型: 1客户退货 2物流退货 3第三方退货 (returnType)")
    return_type_desc = Column(String(64), nullable=True, comment="退件类型描述 (returnTypeDescription)")
    return_status = Column(Integer, nullable=True, comment="退货单状态编码 (returnStatus)")
    return_status_desc = Column(String(64), nullable=True, comment="退货单状态描述 (returnStatusDescription)")
    
    return_reason = Column(Text, nullable=True, comment="退货原因 (returnReason)")
    check_remark = Column(Text, nullable=True, comment="验货备注 (checkRemark)")
    check_images = Column(Text, nullable=True, comment="验货图片列表JSON (checkImages)")

    total_sku_count = Column(Integer, default=0, comment="包含SKU种类数")
    total_apply_quantity = Column(Integer, default=0, comment="退货申请总件数")
    total_check_quantity = Column(Integer, default=0, comment="验货总件数")
    total_good_shelve_quantity = Column(Integer, default=0, comment="良品上架总件数")
    total_unqualified_quantity = Column(Integer, default=0, comment="不良品上架总件数")
    total_destruction_quantity = Column(Integer, default=0, comment="销毁总件数")
    total_send_back_quantity = Column(Integer, default=0, comment="退回总件数")
    
    sign_time = Column(DateTime, nullable=True, comment="签收时间 (signTime)")
    check_time = Column(DateTime, nullable=True, comment="验货时间 (checkTime)")
    policy_time = Column(DateTime, nullable=True, comment="保单/策略时间 (policyTime)")
    finish_time = Column(DateTime, nullable=True, comment="完成时间 (finishTime)")
    created_at = Column(DateTime, nullable=True, comment="元仓创建时间 (createTime/createdAt)")
    updated_at = Column(DateTime, nullable=True, comment="元仓更新时间 (updateTime/updatedAt)")
    
    raw_data = Column(Text, nullable=True, comment="接口完整JSON报文")
    sync_time = Column(DateTime, default=datetime.now, comment="本地同步时间")
    order_enrich_status = Column(Integer, default=0, comment="出库信息富化状态: 0未富化 1已富化 2无出库单")
    compensate_mabang_status = Column(Integer, default=0, comment="马帮补偿退货单状态: 0无需/未补偿 1补偿成功 2补偿失败")
    compensate_mabang_msg = Column(String(500), nullable=True, comment="马帮补偿结果/单号信息")

    __table_args__ = (
        Index("idx_ycro_return_sn", "return_order_sn"),
        Index("idx_ycro_cust_return_sn", "customer_return_order_sn"),
        Index("idx_ycro_cust_order_sn", "customer_order_sn"),
        Index("idx_ycro_platform_code", "platform_code"),
        Index("idx_ycro_shop_name", "shop_name"),
        Index("idx_ycro_site_code", "site_code"),
        Index("idx_ycro_enrich_status", "order_enrich_status"),
        Index("idx_ycro_platform_id", "platform_order_id"),
        Index("idx_ycro_tracking_no", "tracking_number"),
        Index("idx_ycro_wh_code", "receive_warehouse_code"),
        Index("idx_ycro_status", "return_status"),
        Index("idx_ycro_created_at", "created_at"),
        Index("idx_ycro_updated_at", "updated_at"),
        Index("idx_ycro_comp_match", "return_status", "platform_order_id"),
    )

class YuancangReturnOrderDetail(Base):
    """元仓海外仓 退货申请明细表 (returnDetails)"""
    __tablename__ = "yuancang_return_order_details"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    return_order_sn = Column(String(64), nullable=False, comment="元仓退货单号 (returnOrderSn)")
    customer_sku = Column(String(64), nullable=False, comment="客户商品SKU (customerSku)")
    product_name = Column(String(255), nullable=True, comment="商品名称 (productName)")
    quantity = Column(Integer, default=0, comment="退货申请数量 (quantity)")
    raw_data = Column(Text, nullable=True, comment="明细原始JSON快照")
    sync_time = Column(DateTime, default=datetime.now, comment="本地同步时间")

    __table_args__ = (
        Index("idx_ycod_sn", "return_order_sn"),
        Index("idx_ycod_sku", "customer_sku"),
    )

class YuancangReturnOrderCheckDetail(Base):
    """元仓海外仓 退货验货/入库明细表 (returnCheckDetails)"""
    __tablename__ = "yuancang_return_order_check_details"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    return_order_sn = Column(String(64), nullable=False, comment="元仓退货单号 (returnOrderSn)")
    customer_sku = Column(String(64), nullable=False, comment="客户商品SKU (customerSku)")
    product_name = Column(String(255), nullable=True, comment="商品名称 (productName)")
    quantity = Column(Integer, default=0, comment="验货总数量 (quantity)")
    abnormal_quantity = Column(Integer, default=0, comment="异常数量 (abnormalQuantity)")
    good_shelve_quantity = Column(Integer, default=0, comment="良品上架数量 (goodShelveQuantity)")
    unqualified_shelve_quantity = Column(Integer, default=0, comment="不良品上架数量 (unqualifiedShelveQuantity)")
    send_back_quantity = Column(Integer, default=0, comment="退回数量 (sendBackQuantity)")
    destruction_quantity = Column(Integer, default=0, comment="销毁数量 (destructionQuantity)")
    shift_num = Column(Integer, default=0, comment="转移数量 (shiftNum)")
    raw_data = Column(Text, nullable=True, comment="验货明细原始JSON快照")
    sync_time = Column(DateTime, default=datetime.now, comment="本地同步时间")

    __table_args__ = (
        Index("idx_ycocd_sn", "return_order_sn"),
        Index("idx_ycocd_sku", "customer_sku"),
    )


class MabangOrder(Base):
    """马帮ERP 销售订单头表 (order-get-order-list-new)"""
    __tablename__ = "mabang_orders"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    # 核心关联主键：platformOrderId
    platform_order_id = Column(String(128), unique=True, nullable=False, comment="平台订单编号 (platformOrderId)")
    erp_order_id = Column(String(64), nullable=True, comment="马帮ERP内部订单ID (erpOrderId)")
    sales_record_number = Column(String(128), nullable=True, comment="交易号/销售记录号 (salesRecordNumber)")
    
    # 销售平台与店铺
    platform_id = Column(String(64), nullable=True, comment="销售平台标识 (platformId, 如 Shopee, TikTok)")
    platform_code = Column(String(32), nullable=True, comment="销售平台代码 (platformCode)")
    shop_id = Column(String(64), nullable=True, comment="店铺ID (shopId)")
    shop_name = Column(String(128), nullable=True, comment="店铺名称 (shopName)")
    
    # 订单状态与标记
    order_status = Column(String(32), nullable=True, comment="马帮订单状态 (orderStatus: 1待处理 2配货中 3已发货 4已完成 5已作废)")
    is_new_order = Column(String(16), nullable=True, comment="是否待处理订单【1:待处理 2:配货中】 (isNewOrder)")
    platform_order_status = Column(String(64), nullable=True, comment="平台原始状态 (platformOrderStatus, 如 CANCELLED, COMPLETED)")
    order_type_descr = Column(String(255), nullable=True, comment="订单标签/异常描述 (orderType)")
    can_send = Column(String(16), nullable=True, comment="是否可发货 (canSend: 1是 2否)")
    is_returned = Column(String(16), nullable=True, comment="是否退货【1:退货 2:非退货 3:退货完成】 (isReturned)")
    is_refund = Column(String(16), nullable=True, comment="是否退款【1:退款 2:不退款】 (isRefund)")
    is_track_online = Column(String(16), nullable=True, comment="上网状态【0:物流未上网 1:已上网 2:已逾期 3:上网异常】 (isTrackOnline)")
    before_status = Column(String(16), nullable=True, comment="作废前订单状态 (beforeStatus)")
    is_sync_logistics = Column(String(16), nullable=True, comment="交运状态【0:未调用 1:开始调用 2:正在调用 3:交运成功 98:交运失败 99:验证失败】 (isSyncLogistics)")
    is_sync_platform = Column(String(16), nullable=True, comment="是否同步平台【1未同步 2等待交运 6不需要同步 7同步失败 9同步成功】 (isSyncPlatform)")
    is_preorder = Column(String(16), nullable=True, comment="预售订单【1:是 2:否】 (is_preorder)")
    cancel_hwc_order = Column(String(32), nullable=True, comment="海外仓拦截状态【成功:success 失败:error】 (cancelHwcOrder)")
    cancel_logistics_order = Column(String(32), nullable=True, comment="物流拦截状态【成功:success 失败:error】 (cancelLogisticsOrder)")
    is_forecast = Column(String(16), nullable=True, comment="预报标识【1:预报成功 2:预报失败】 (isForecast)")
    is_split = Column(String(16), nullable=True, comment="是否拆包 (isSplit: 1是 2否)")
    is_resend = Column(String(16), nullable=True, comment="是否重发 (isResend: 1是 2否)")
    
    # 物流与发货仓
    shipping_warehouse = Column(String(128), nullable=True, comment="发货仓库名称 (shipping_warehouse)")
    shipping_warehouse_id = Column(String(64), nullable=True, comment="发货仓库ID (shipping_warehouse_id)")
    my_logistics_name = Column(String(128), nullable=True, comment="物流渠道公司 (myLogisticsName)")
    my_logistics_channel_name = Column(String(128), nullable=True, comment="物流渠道名称 (myLogisticsChannelName)")
    track_number = Column(String(128), nullable=True, comment="主运单号 (trackNumber)")
    track_number2 = Column(String(128), nullable=True, comment="副运单号 (trackNumber2)")
    
    # 买家与目的国信息
    country_code = Column(String(32), nullable=True, comment="国家简码 (countryCode)")
    country_name_cn = Column(String(64), nullable=True, comment="国家中文 (countryNameCN)")
    country_name_en = Column(String(64), nullable=True, comment="国家英文 (countryNameEN)")
    buyer_user_id = Column(String(255), nullable=True, comment="买家ID (buyerUserId)")
    buyer_name = Column(Text, nullable=True, comment="买家姓名 (buyerName)")
    buyer_message = Column(Text, nullable=True, comment="买家留言 (buyerMessage)")
    seller_message = Column(Text, nullable=True, comment="卖家备注 (sellerMessage)")
    remark = Column(Text, nullable=True, comment="订单备注 (remark)")
    
    # 金额与汇率
    currency_id = Column(String(32), nullable=True, comment="币种 (currencyId)")
    currency_rate = Column(String(32), nullable=True, comment="汇率 (currencyRate)")
    order_fee = Column(String(32), nullable=True, comment="订单总金额 (orderFee)")
    item_total = Column(String(32), nullable=True, comment="商品总金额 (itemTotal)")
    shipping_fee = Column(String(32), nullable=True, comment="运费金额 (shippingFee)")
    order_cost = Column(String(32), nullable=True, comment="订单成本 (orderCost)")
    item_total_origin = Column(String(32), nullable=True, comment="商品原币总额 (itemTotalOrigin)")
    
    # 汇总度量
    total_item_count = Column(Integer, default=0, comment="商品项数 (orderItem条数)")
    total_quantity = Column(Integer, default=0, comment="商品总件数 (quantity汇总)")
    
    # 时间追踪
    create_date = Column(DateTime, nullable=True, comment="订单创建时间 (createDate)")
    paid_time = Column(DateTime, nullable=True, comment="付款时间 (paidTime)")
    express_time = Column(DateTime, nullable=True, comment="发货时间 (expressTime)")
    close_date = Column(DateTime, nullable=True, comment="关闭/取消时间 (closeDate)")
    update_time = Column(DateTime, nullable=True, comment="马帮系统更新时间 (updateTime)")
    
    # 完整单据报文快照
    raw_data = Column(Text, nullable=True, comment="马帮销售订单完整JSON报文")
    sync_time = Column(DateTime, default=datetime.now, comment="本地入库同步时间")

    __table_args__ = (
        Index("idx_mo_plat_order_id", "platform_order_id"),
        Index("idx_mo_erp_order_id", "erp_order_id"),
        Index("idx_mo_sales_rec_no", "sales_record_number"),
        Index("idx_mo_shop_name", "shop_name"),
        Index("idx_mo_platform_id", "platform_id"),
        Index("idx_mo_status", "order_status"),
        Index("idx_mo_shipping_wh", "shipping_warehouse"),
        Index("idx_mo_logistics_channel", "my_logistics_channel_name"),
        Index("idx_mo_track_no", "track_number"),
        Index("idx_mo_track_no2", "track_number2"),
        Index("idx_mo_country", "country_code"),
        Index("idx_mo_paid_time", "paid_time"),
        Index("idx_mo_create_date", "create_date"),
        Index("idx_mo_update_time", "update_time"),
        Index("idx_mo_created_id", "create_date", "id"),
        Index("idx_mo_created_plat_order", "create_date", "platform_order_id"),
        Index("idx_mo_can_send_created", "can_send", "create_date", "id"),
        Index("idx_mo_is_new_created", "is_new_order", "create_date", "id"),
        Index("idx_mo_is_resend_created", "is_resend", "create_date", "id"),
        Index("idx_mo_status_created", "order_status", "create_date", "id"),
        Index("idx_mo_compensate_match", "order_status", "is_returned", "platform_order_status", "is_forecast", "platform_order_id"),
    )


class MabangOrderItem(Base):
    """马帮ERP 销售订单商品明细表 (order-get-order-list-new orderItem)"""
    __tablename__ = "mabang_order_items"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    # 关联外键：对应头表的 platform_order_id
    platform_order_id = Column(String(128), nullable=False, comment="关联头表平台订单编号 (platformOrderId)")
    erp_order_id = Column(String(64), nullable=True, comment="马帮ERP内部订单ID (erpOrderId)")
    erp_order_item_id = Column(String(64), nullable=True, comment="马帮明细唯一ID (erpOrderItemId)")
    order_item_id = Column(String(64), nullable=True, comment="订单明细编号 (orderItemId)")
    
    # 商品与SKU
    stock_sku = Column(String(64), nullable=True, comment="马帮库存SKU (stockSku)")
    platform_sku = Column(String(128), nullable=True, comment="平台销售SKU (platformSku)")
    storage_sku = Column(String(128), nullable=True, comment="海外仓储SKU (storageSku)")
    title = Column(String(255), nullable=True, comment="商品标题 (title)")
    origin_title = Column(String(500), nullable=True, comment="原始平台标题 (originTitle)")
    item_id = Column(String(128), nullable=True, comment="平台商品ID (itemId)")
    picture_url = Column(String(500), nullable=True, comment="商品图片地址 (pictureUrl)")
    
    # 仓库与储位
    stock_warehouse_id = Column(String(64), nullable=True, comment="库存仓库ID (stockWarehouseId)")
    stock_warehouse_name = Column(String(128), nullable=True, comment="库存仓库名称 (stockWarehouseName)")
    stock_grid = Column(String(64), nullable=True, comment="库存仓位/储位 (stockGrid)")
    stock_status = Column(String(32), nullable=True, comment="库存状态 (stockStatus)")
    
    # 数量与价格
    quantity = Column(Integer, default=0, comment="订购件数 (quantity)")
    platform_quantity = Column(Integer, default=0, comment="平台件数 (platformQuantity)")
    sell_price = Column(String(32), nullable=True, comment="销售单价折算 (sellPrice)")
    sell_price_origin = Column(String(32), nullable=True, comment="原币销售单价 (sellPriceOrigin)")
    cost_price = Column(String(32), nullable=True, comment="成本单价 (costPrice)")
    unit_weight = Column(String(32), nullable=True, comment="单件重量克 (unitWeight)")
    
    # 属性标记
    is_gift = Column(String(16), nullable=True, comment="是否赠品: 1是 2否 (isGift)")
    is_combo = Column(String(16), nullable=True, comment="是否组合商品: 1是 2否 (isCombo)")
    status = Column(String(32), nullable=True, comment="明细状态 (status)")
    
    # 原始数据
    raw_data = Column(Text, nullable=True, comment="明细项完整JSON快照")
    sync_time = Column(DateTime, default=datetime.now, comment="本地同步时间")

    __table_args__ = (
        Index("idx_moi_plat_order_id", "platform_order_id"),
        Index("idx_moi_plat_wh_id", "platform_order_id", "stock_warehouse_id"),
        Index("idx_moi_erp_order_id", "erp_order_id"),
        Index("idx_moi_stock_sku", "stock_sku"),
        Index("idx_moi_plat_sku", "platform_sku"),
        Index("idx_moi_item_id", "item_id"),
        Index("idx_moi_wh_name", "stock_warehouse_name"),
    )


class ReturnCompensationRecord(Base):
    """退货补偿履约记录表 (规则引擎驱动生成马帮退货单的流水与审计)"""
    __tablename__ = "return_compensation_records"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    rule_code = Column(String(64), nullable=False, default="RULE_SHIPPED_CANCELLED_COMPENSATE", comment="命中的规则标识")
    source_system = Column(String(32), nullable=False, default="YUANCANG", comment="海外仓系统来源: YUANCANG, WINIT等")
    source_return_sn = Column(String(64), nullable=False, comment="第三方仓退货单号")
    platform_order_id = Column(String(128), nullable=False, comment="马帮平台订单号")
    mabang_order_id = Column(String(64), nullable=True, comment="马帮ERP订单号")
    
    # 状态与结果
    compensate_status = Column(String(32), nullable=False, default="PENDING", comment="状态: PENDING待补偿, SUCCESS成功, FAILED失败, SKIPPED跳过")
    mabang_refund_order_id = Column(String(64), nullable=True, comment="马帮创建成功生成的退货单号")
    inspection_status = Column(String(32), nullable=True, default="UNINSPECTED", comment="验货入库状态: UNINSPECTED未入库, SUCCESS入库成功, FAILED入库失败, SKIPPED跳过")
    inspection_message = Column(Text, nullable=True, comment="验货入库响应信息或失败原因")
    inspection_time = Column(DateTime, nullable=True, comment="验货入库调用时间")
    push_message = Column(Text, nullable=True, comment="推单响应信息或失败原因")
    sku_details_snapshot = Column(Text, nullable=True, comment="推送退货明细JSON快照(以海外仓良品数量为主)")
    check_conditions_snapshot = Column(Text, nullable=True, comment="触发判定时的订单条件快照")
    retry_count = Column(Integer, default=0, comment="重试次数")
    trigger_mode = Column(String(32), default="auto", comment="触发模式: auto自动JOB, manual手动触发")
    
    created_at = Column(DateTime, default=datetime.now, comment="创建时间")
    updated_at = Column(DateTime, default=datetime.now, onupdate=datetime.now, comment="更新时间")

    __table_args__ = (
        Index("uk_rcr_source_order", "source_system", "source_return_sn", "platform_order_id", unique=True),
        Index("idx_rcr_platform_order_id", "platform_order_id"),
        Index("idx_rcr_source_return_sn", "source_return_sn"),
        Index("idx_rcr_status", "compensate_status"),
        Index("idx_rcr_created_at", "created_at"),
    )


class ReturnCompensationRule(Base):
    """退货补偿规则定义表 (支持多海外仓、自定义匹配条件与推单行为)"""
    __tablename__ = "return_compensation_rules"

    id = Column(Integer, primary_key=True, autoincrement=True)
    rule_code = Column(String(64), nullable=False, unique=True, comment="规则唯一编码")
    rule_name = Column(String(128), nullable=False, comment="规则名称")
    rule_type = Column(String(32), nullable=False, default="CREATE_RETURN", comment="规则业务类型: CREATE_RETURN(创建退货单/补偿推单), INSPECTION_WAREHOUSE(确认验货入库)")
    source_system = Column(String(32), default="YUANCANG", comment="适用海外仓源系统 (YUANCANG/ALL/...)")
    is_active = Column(Integer, default=1, comment="是否启用巡检 (1启用 0停用)")
    priority = Column(Integer, default=100, comment="执行优先级 (数值越大先执行)")
    days_back = Column(Integer, default=15, comment="巡检向前回溯天数")
    
    # 规则匹配条件 (JSON 结构存储)
    mabang_conditions = Column(Text, nullable=True, comment="马帮订单过滤条件 (JSON)")
    warehouse_conditions = Column(Text, nullable=True, comment="海外仓退货单匹配条件 (JSON)")
    compensation_policy = Column(Text, nullable=True, comment="推单策略与行为定义 (JSON: 数量取值、退货类型等)")
    
    remark = Column(String(255), nullable=True, comment="规则备忘说明")
    created_at = Column(DateTime, default=datetime.now, comment="创建时间")
    updated_at = Column(DateTime, default=datetime.now, onupdate=datetime.now, comment="更新时间")

    __table_args__ = (
        Index("idx_rc_rule_code", "rule_code", unique=True),
        Index("idx_rc_rule_active_prio", "is_active", "priority"),
    )


class MabangFbaShipment(Base):
    """马帮ERP FBA货件/调拨发货列表头表 (hwc-shippbatch-get-shipment-list)"""
    __tablename__ = "mabang_fba_shipments"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    shipment_id = Column(String(128), unique=True, nullable=False, comment="FBA货件编号 (shipmentId)")
    mabang_id = Column(String(64), nullable=True, comment="马帮货件内部ID (id)")
    batch_no = Column(String(128), nullable=True, comment="批次号 (batchNo)")
    shipp_name = Column(String(255), nullable=True, comment="货件申报名称 (shippName)")

    # 状态与标记
    shipment_status = Column(String(64), nullable=True, comment="亚马逊货件状态 (ShipmentStatus: WORKING/SHIPPED/CLOSED/CANCELLED/DELETED等)")
    status = Column(String(32), nullable=True, comment="马帮本地状态 (status: 1等待发货 2已发货 3已签收 4已删除)")
    is_over = Column(String(16), nullable=True, comment="是否已完成 (isOver: 1是 2否)")

    # 店铺与仓库信息
    shop_id = Column(String(64), nullable=True, comment="店铺编号 (shop_id)")
    shop_name = Column(String(128), nullable=True, comment="店铺名称 (shopName)")
    warehouse_id = Column(String(64), nullable=True, comment="发货仓库ID (warehouseId)")
    warehouse_name = Column(String(128), nullable=True, comment="发货仓库名称 (warehouseName)")
    warehouse_code = Column(String(64), nullable=True, comment="发货仓库代码 (warehouseCode)")
    fba_warehouse_id = Column(String(64), nullable=True, comment="FBA仓库ID (fbaWarehouseId)")

    # 港口与备注
    city_code = Column(String(64), nullable=True, comment="城市编号 (cityCode)")
    startport_code = Column(String(64), nullable=True, comment="起运港编号 (startportCode)")
    endport_code = Column(String(64), nullable=True, comment="目的港编号 (endportCode)")
    content = Column(Text, nullable=True, comment="货件备注信息 (content)")

    # 汇总统计
    total_item_count = Column(Integer, default=0, comment="SKU种类数 (itemList条数)")
    total_apply_qty = Column(Integer, default=0, comment="总申报数量 (applyQuantity汇总)")
    total_delivery_qty = Column(Integer, default=0, comment="总发货数量 (deliveryQuantity汇总)")
    total_received_qty = Column(Integer, default=0, comment="总签收数量 (receivedQuantity汇总)")
    total_box_count = Column(Integer, default=0, comment="总箱数 (boxInfo条数)")

    # 附属数组快照
    box_info_json = Column(LONGTEXT, nullable=True, comment="箱子信息JSON快照 (boxInfo)")
    heading_cost_json = Column(LONGTEXT, nullable=True, comment="头程费用明细JSON快照 (headingcostdetail)")

    # 时间字段
    express_time = Column(DateTime, nullable=True, comment="发货时间 (expressTime)")
    create_time = Column(DateTime, nullable=True, comment="创建时间 (createTime)")
    time_last_modified = Column(DateTime, nullable=True, comment="最后修改时间 (timeLastModified)")
    over_time = Column(DateTime, nullable=True, comment="完成时间 (overTime)")

    # 原始报文快照
    raw_data = Column(LONGTEXT, nullable=True, comment="马帮FBA货件完整原始JSON报文")
    sync_time = Column(DateTime, default=datetime.now, comment="本地同步入库时间")

    __table_args__ = (
        Index("idx_mfs_shipment_id", "shipment_id"),
        Index("idx_mfs_mabang_id", "mabang_id"),
        Index("idx_mfs_batch_no", "batch_no"),
        Index("idx_mfs_shop_name", "shop_name"),
        Index("idx_mfs_warehouse_name", "warehouse_name"),
        Index("idx_mfs_shipment_status", "shipment_status"),
        Index("idx_mfs_status", "status"),
        Index("idx_mfs_create_time", "create_time"),
        Index("idx_mfs_modified_time", "time_last_modified"),
        Index("idx_mfs_express_time", "express_time"),
    )


class MabangFbaShipmentItem(Base):
    """马帮ERP FBA货件商品明细表 (hwc-shippbatch-get-shipment-list itemList)"""
    __tablename__ = "mabang_fba_shipment_items"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    shipment_id = Column(String(128), nullable=False, comment="关联头表FBA货件编号 (shipmentId)")
    mabang_shipment_id = Column(String(64), nullable=True, comment="马帮货件内部ID (id)")
    fba_stock_id = Column(String(64), nullable=True, comment="FBA库存编号 (fbaStockId)")

    # 商品与SKU标识
    platform_sku = Column(String(128), nullable=True, comment="MSKU/平台SKU (platformSku)")
    stock_sku = Column(String(128), nullable=True, comment="本地库存SKU (stockSku)")
    asin = Column(String(64), nullable=True, comment="ASIN编号 (asin)")
    fnsku = Column(String(64), nullable=True, comment="FNSKU编号 (FNSKU)")
    stock_type = Column(String(32), nullable=True, comment="商品类型: 1普通商品 2组合商品 (stockType)")
    picture_url = Column(String(500), nullable=True, comment="商品图片地址 (pictureUrl)")

    # 仓库与数量
    warehouse_id = Column(String(64), nullable=True, comment="仓库编号 (warehouse_id)")
    warehouse_name = Column(String(128), nullable=True, comment="仓库名称 (warehouseName)")
    apply_quantity = Column(Integer, default=0, comment="申报数量 (applyQuantity)")
    delivery_quantity = Column(Integer, default=0, comment="发货数量 (deliveryQuantity)")
    received_quantity = Column(Integer, default=0, comment="签收数量 (receivedQuantity)")

    # 子结构与原始报文
    local_info_json = Column(Text, nullable=True, comment="组合/本地库存明细JSON (localInfo)")
    heading_cost_json = Column(Text, nullable=True, comment="明细头程费用JSON (headingcostdetail)")
    raw_data = Column(LONGTEXT, nullable=True, comment="明细项原始JSON快照")
    sync_time = Column(DateTime, default=datetime.now, comment="本地同步时间")

    __table_args__ = (
        Index("idx_mfsi_shipment_id", "shipment_id"),
        Index("idx_mfsi_platform_sku", "platform_sku"),
        Index("idx_mfsi_stock_sku", "stock_sku"),
        Index("idx_mfsi_asin", "asin"),
        Index("idx_mfsi_fnsku", "fnsku"),
    )


class ZtoReturnOrder(Base):
    """中通亚太海外仓 销售退仓单头表 (Excel 导入/覆盖更新)"""
    __tablename__ = "zto_return_orders"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    return_order_no = Column(String(64), unique=True, nullable=False, comment="退仓单号 (如 ZRO2026101300143)")
    external_return_no = Column(String(64), nullable=True, comment="外部退仓单号 (如 THD202610131338421396)")
    original_sale_order_no = Column(String(64), nullable=True, comment="原销售单号 (如 586564665399281192)")
    platform_order_id = Column(String(64), nullable=True, comment="关联平台单号/马帮订单号")
    platform_code = Column(String(64), nullable=True, comment="关联销售平台代码")
    shop_name = Column(String(128), nullable=True, comment="关联销售店铺名称")
    site_code = Column(String(64), nullable=True, comment="关联站点/国家代码")

    owner_code = Column(String(64), nullable=True, default="CS260375", comment="货主编码")
    owner_name = Column(String(128), nullable=True, comment="货主名称 (如 usmile)")
    receive_warehouse_code = Column(String(64), nullable=True, comment="目的仓编码 (如 MY01KL/TH01BKK/ID03TGR)")
    receive_warehouse_name = Column(String(128), nullable=True, comment="目的仓名称 (如 MY01KL(马来西亚巴生仓))")

    return_type = Column(Integer, nullable=True, comment="退仓类型编码: 1买家退货 2拒收退回RTS 9其他")
    return_type_desc = Column(String(64), nullable=True, comment="退仓类型描述 (买家退货/拒收退回RTS)")
    order_status = Column(Integer, nullable=True, comment="单据状态编码: 10待入库 60已入库 -1已取消")
    order_status_desc = Column(String(64), nullable=True, comment="单据状态描述 (待入库/已入库/已取消)")

    total_sku_count = Column(Integer, default=0, comment="包含SKU款数")
    total_plan_quantity = Column(Integer, default=0, comment="计划退货总数量")
    total_actual_quantity = Column(Integer, default=0, comment="实际入库总数量")
    total_diff_quantity = Column(Integer, default=0, comment="差异总数量")

    created_at = Column(DateTime, nullable=True, comment="创建时间")
    inbound_time = Column(DateTime, nullable=True, comment="实际入库时间")
    source_file_name = Column(String(255), nullable=True, comment="最近导入来源Excel文件名")
    raw_data = Column(LONGTEXT, nullable=True, comment="单据及明细完整JSON快照")
    sync_time = Column(DateTime, default=datetime.now, comment="最近导入/同步时间")
    order_enrich_status = Column(Integer, default=0, comment="马帮订单富化状态: 0未富化 1已富化 2未匹配马帮单")
    compensate_mabang_status = Column(Integer, default=0, comment="马帮补偿退货单状态: 0无需/未补偿 1补偿成功 2补偿失败")
    compensate_mabang_msg = Column(String(500), nullable=True, comment="马帮补偿结果/单号信息")

    __table_args__ = (
        Index("idx_ztoro_return_no", "return_order_no"),
        Index("idx_ztoro_ext_return_no", "external_return_no"),
        Index("idx_ztoro_orig_sale_no", "original_sale_order_no"),
        Index("idx_ztoro_plat_order_id", "platform_order_id"),
        Index("idx_ztoro_compensate_status", "compensate_mabang_status"),
        Index("idx_ztoro_comp_match", "order_status", "platform_order_id"),
        Index("idx_ztoro_status_inbound", "order_status", "inbound_time"),
        Index("idx_ztoro_wh_code", "receive_warehouse_code"),
        Index("idx_ztoro_status", "order_status"),
        Index("idx_ztoro_status_desc", "order_status_desc"),
        Index("idx_ztoro_return_type", "return_type_desc"),
        Index("idx_ztoro_shop_name", "shop_name"),
        Index("idx_ztoro_created_at", "created_at"),
        Index("idx_ztoro_inbound_time", "inbound_time"),
    )


class ZtoReturnOrderItem(Base):
    """中通亚太海外仓 销售退仓单商品明细表"""
    __tablename__ = "zto_return_order_items"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    return_order_no = Column(String(64), nullable=False, comment="退仓单号")
    customer_sku = Column(String(64), nullable=False, comment="外部商品编码 (SKU)")
    product_name = Column(String(255), nullable=True, comment="商品名称 (自动关联海外仓主档/马帮主档)")
    plan_quantity = Column(Integer, default=0, comment="计划退货数量")
    actual_quantity = Column(Integer, default=0, comment="实际入库数量")
    diff_quantity = Column(Integer, default=0, comment="差异数量")
    raw_data = Column(Text, nullable=True, comment="Excel行原始JSON快照")
    sync_time = Column(DateTime, default=datetime.now, comment="最近导入/更新时间")

    __table_args__ = (
        Index("idx_ztoroi_order_sku", "return_order_no", "customer_sku", unique=True),
        Index("idx_ztoroi_order_no", "return_order_no"),
        Index("idx_ztoroi_sku", "customer_sku"),
    )


class ZtoReturnImportLog(Base):
    """中通亚太退货单 Excel 导入审计流水表"""
    __tablename__ = "zto_return_import_logs"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    file_name = Column(String(255), nullable=False, comment="Excel文件名")
    file_path = Column(String(500), nullable=True, comment="文件完整路径")
    file_hash = Column(String(64), nullable=True, comment="文件SHA256哈希")
    file_size = Column(BigInteger, default=0, comment="文件字节大小")
    trigger_type = Column(String(32), default="MANUAL_UPLOAD", comment="触发方式: MANUAL_UPLOAD(手动上传), AUTO_SCAN(定时目录扫描), MANUAL_SCAN(手动扫描)")
    total_rows = Column(Integer, default=0, comment="Excel有效明细行数")
    order_count = Column(Integer, default=0, comment="涉及退仓单总数")
    inserted_orders = Column(Integer, default=0, comment="新增退仓单数")
    updated_orders = Column(Integer, default=0, comment="覆盖更新退仓单数")
    status = Column(String(32), default="SUCCESS", comment="执行状态: SUCCESS/FAILED/SKIPPED")
    message = Column(String(500), nullable=True, comment="执行结果说明")
    import_time = Column(DateTime, default=datetime.now, comment="导入执行时间")

    __table_args__ = (
        Index("idx_ztoril_file_hash", "file_hash"),
        Index("idx_ztoril_import_time", "import_time"),
    )


class MabangStorageLog(Base):
    """马帮ERP 商品出入库流水表 (warehouse-get-storage-log-data)"""
    __tablename__ = "mabang_storage_logs"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    storage_id = Column(String(64), unique=True, nullable=False, comment="流水全局唯一编号 (storageId)")
    stock_id = Column(String(64), nullable=True, comment="马帮库存ID (stockId)")
    stock_sku = Column(String(64), nullable=True, comment="商品库存SKU (stockSku)")
    stock_name = Column(String(255), nullable=True, comment="商品名称 (stockName)")

    # 业务单号与关联单据
    code = Column(String(128), nullable=True, comment="业务单号/关联单据号 (code)")
    order_bill_no = Column(String(128), nullable=True, comment="相关单号 (orderbillno)")

    # 仓库与储位
    warehouse_id = Column(String(64), nullable=True, comment="仓库ID (wearhouseId)")
    warehouse_code = Column(String(64), nullable=True, comment="仓库代码 (wearhouseCode)")
    warehouse_name = Column(String(128), nullable=True, comment="仓库名称 (warehouseName)")
    grid_code = Column(String(64), nullable=True, comment="仓位/储位编码 (gridCode)")

    # 变动类型与方向
    ctype = Column(String(32), nullable=True, comment="变动大类: 1入库 2出库等 (ctype)")
    ptype = Column(String(32), nullable=True, comment="流水类型细分 (ptype: 如31订单出库等)")

    # 数量与库存
    quantity = Column(Numeric(12, 4), default=0, comment="变动数量 (quantity: 出库负数/入库正数)")
    quantity_before = Column(Numeric(12, 4), nullable=True, comment="变动前数量 (quantityBefore)")
    inventory = Column(Numeric(12, 4), nullable=True, comment="变动后结存库存 (Inventory)")

    # 金额与成本
    price = Column(Numeric(14, 4), nullable=True, comment="单价/成本价 (price)")
    sales_price = Column(Numeric(14, 4), nullable=True, comment="销售单价 (salesPrice)")
    price_sum = Column(Numeric(16, 4), nullable=True, comment="总金额 (pricesum)")
    unit_freight = Column(Numeric(12, 4), nullable=True, comment="单位运费 (unitFreight)")
    unit_tax = Column(Numeric(12, 4), nullable=True, comment="单位税费 (unitTax)")
    unit_discount = Column(Numeric(12, 4), nullable=True, comment="单位折扣 (unitDiscount)")

    # 关联店铺与供应商
    shop_id = Column(String(64), nullable=True, comment="店铺ID (shopid)")
    provider_id = Column(String(64), nullable=True, comment="供应商ID (providerId)")
    label_id = Column(String(64), nullable=True, comment="标签/批次 (labelId)")
    oper_name = Column(String(64), nullable=True, comment="操作人 (operName)")
    remark = Column(Text, nullable=True, comment="流水备注 (remark)")

    # 时间字段
    time_created = Column(DateTime, nullable=True, comment="业务流水创建时间 (timeCreated)")

    # 原始报文与入库追踪
    raw_data = Column(LONGTEXT, nullable=True, comment="流水完整原始JSON报文")
    sync_time = Column(DateTime, default=datetime.now, comment="本地入库同步时间")

    __table_args__ = (
        Index("idx_msl_storage_id", "storage_id"),
        Index("idx_msl_stock_sku", "stock_sku"),
        Index("idx_msl_code", "code"),
        Index("idx_msl_order_bill_no", "order_bill_no"),
        Index("idx_msl_wh_id", "warehouse_id"),
        Index("idx_msl_wh_code", "warehouse_code"),
        Index("idx_msl_wh_name", "warehouse_name"),
        Index("idx_msl_ctype", "ctype"),
        Index("idx_msl_ptype", "ptype"),
        Index("idx_msl_time_created", "time_created"),
        Index("idx_msl_created_id", "time_created", "id"),
        Index("idx_msl_sku_created", "stock_sku", "time_created"),
    )


class YuancangStockLog(Base):
    """元仓海外仓 库存动态记录流水表 (/api/openPlatform/stock/logs)"""
    __tablename__ = "yuancang_stock_logs"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    log_id = Column(String(64), unique=True, nullable=False, comment="元仓流水全局唯一ID (id)")
    warehouse_code = Column(String(64), nullable=False, comment="仓库编码 (warehouseCode)")
    warehouse_name = Column(String(128), nullable=True, comment="仓库名称 (warehouseName)")
    custom_code = Column(String(64), nullable=True, comment="客户自定义编码 (customCode)")
    customer_code = Column(String(64), nullable=True, comment="客户编码 (customerCode)")
    customer_name = Column(String(128), nullable=True, comment="客户名称 (customerName)")
    
    # SKU及商品信息
    sku = Column(String(128), nullable=True, comment="元仓系统SKU (sku)")
    customer_sku = Column(String(128), nullable=False, comment="客户商品SKU (customerSku)")
    sku_name = Column(String(255), nullable=True, comment="商品名称 (skuName)")
    
    # 变动数量与操作
    quantity = Column(Numeric(12, 4), default=0, comment="变动数量 (quantity)")
    operate_type = Column(String(64), nullable=True, comment="操作类型描述 (operateType)")
    operate_type_code = Column(String(32), nullable=True, comment="操作类型代码 (operateTypeCode)")
    operate_sn = Column(String(128), nullable=True, comment="操作单号/业务单号 (operateSn)")
    origin_order_sn = Column(String(128), nullable=True, comment="原始单号 (originOrderSn)")
    operator = Column(String(64), nullable=True, comment="操作人 (operator)")
    remark = Column(Text, nullable=True, comment="备注 (remark)")
    product_link = Column(String(500), nullable=True, comment="商品链接 (productLink)")
    product_images = Column(Text, nullable=True, comment="商品图片列表JSON (productImages)")
    
    # 时间字段
    operate_time = Column(DateTime, nullable=True, comment="变动发生时间 (operateTime)")
    
    # 原始报文与入库追踪
    raw_data = Column(LONGTEXT, nullable=True, comment="流水完整原始JSON报文")
    sync_time = Column(DateTime, default=datetime.now, comment="本地入库同步时间")

    __table_args__ = (
        Index("idx_ycsl_log_id", "log_id"),
        Index("idx_ycsl_wh_code", "warehouse_code"),
        Index("idx_ycsl_wh_name", "warehouse_name"),
        Index("idx_ycsl_cust_sku", "customer_sku"),
        Index("idx_ycsl_sku", "sku"),
        Index("idx_ycsl_operate_type", "operate_type"),
        Index("idx_ycsl_operate_sn", "operate_sn"),
        Index("idx_ycsl_origin_order_sn", "origin_order_sn"),
        Index("idx_ycsl_operate_time", "operate_time"),
        Index("idx_ycsl_created_id", "operate_time", "id"),
    )


class MabangFulfilledShipment(Base):
    """马帮亚马逊配送货件报告 (hwc-fulfilled-shipments-report-list)"""
    __tablename__ = "mabang_fulfilled_shipments"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    
    # 核心唯一键与单据关联
    shipment_item_id = Column(String(128), unique=True, nullable=False, comment="装运详情ID (shipment_item_id)")
    shipment_id = Column(String(128), nullable=True, comment="装运ID (shipment_id)")
    amazon_order_id = Column(String(128), nullable=False, comment="亚马逊订单号 (amazon_order_id)")
    merchant_order_id = Column(String(128), nullable=True, comment="商户订单号 (merchant_order_id)")
    amazon_order_item_id = Column(String(128), nullable=True, comment="亚马逊订单商品ID (amazon_order_item_id)")
    merchant_order_item_id = Column(String(128), nullable=True, comment="商户订单商品ID (merchant_order_item_id)")

    # 商品与SKU
    sku = Column(String(128), nullable=True, comment="平台SKU (sku)")
    local_sku = Column(String(128), nullable=True, comment="本地SKU (localSku)")
    product_name = Column(Text, nullable=True, comment="产品名称 (product_name)")
    title = Column(String(500), nullable=True, comment="产品标题 (title)")
    quantity_shipped = Column(Integer, default=0, comment="装运数量 (quantity_shipped)")

    # 价格与货币
    currency = Column(String(32), nullable=True, comment="货币 (currency)")
    item_price = Column(Numeric(12, 4), default=0, comment="商品价格 (item_price)")
    item_tax = Column(Numeric(12, 4), default=0, comment="商品税项 (item_tax)")
    shipping_price = Column(Numeric(12, 4), default=0, comment="装运价格 (shipping_price)")
    shipping_tax = Column(Numeric(12, 4), default=0, comment="运输税 (shipping_tax)")
    gift_wrap_price = Column(Numeric(12, 4), default=0, comment="礼品包装价格 (gift_wrap_price)")
    gift_wrap_tax = Column(Numeric(12, 4), default=0, comment="礼品包装税 (gift_wrap_tax)")
    item_promotion_discount = Column(Numeric(12, 4), default=0, comment="商品销售折扣 (item_promotion_discount)")
    ship_promotion_discount = Column(Numeric(12, 4), default=0, comment="发货销售折扣 (ship_promotion_discount)")

    # 物流与配送
    carrier = Column(String(128), nullable=True, comment="承运人 (carrier)")
    tracking_number = Column(String(128), nullable=True, comment="快递单号/追踪号 (tracking_number)")
    ship_service_level = Column(String(64), nullable=True, comment="配送服务等级 (ship_service_level)")
    fulfillment_center_id = Column(String(64), nullable=True, comment="亚马逊仓库ID (fulfillment_center_id)")
    fulfillment_channel = Column(String(64), nullable=True, comment="配送渠道 (fulfillment_channel: AFN/MFN)")
    sales_channel = Column(String(64), nullable=True, comment="销售渠道 (sales_channel: amazon.com等)")
    fbawarehouseid = Column(String(64), nullable=True, comment="FBA仓库ID (fbawarehouseid/fba_warehouse_id)")

    # 店铺与站点
    shop_id = Column(String(64), nullable=True, comment="店铺ID (fba_warehouse_id/shopId)")
    shop_name = Column(String(128), nullable=True, comment="店铺名称 (shop_name)")
    amazonsite = Column(String(32), nullable=True, comment="站点 (amazonsite, 如 us/ca/uk)")
    merchantid = Column(String(64), nullable=True, comment="商户ID (merchantid)")
    is_shop_error = Column(Integer, default=0, comment="店铺异常标识 (is_shop_error)")

    # 收件与地址
    buyer_email = Column(String(255), nullable=True, comment="买家邮箱 (buyer_email)")
    buyer_name = Column(String(255), nullable=True, comment="买家姓名 (buyer_name)")
    buyer_phone_number = Column(String(64), nullable=True, comment="买家电话 (buyer_phone_number)")
    recipient_name = Column(String(255), nullable=True, comment="收件人姓名 (recipient_name)")
    ship_address_1 = Column(String(255), nullable=True, comment="配送地址1")
    ship_address_2 = Column(String(255), nullable=True, comment="配送地址2")
    ship_address_3 = Column(String(255), nullable=True, comment="配送地址3")
    ship_city = Column(String(128), nullable=True, comment="配送城市 (ship_city)")
    ship_state = Column(String(128), nullable=True, comment="配送省/州 (ship_state)")
    ship_postal_code = Column(String(64), nullable=True, comment="配送邮编 (ship_postal_code)")
    ship_country = Column(String(32), nullable=True, comment="配送国家 (ship_country)")
    ship_phone_number = Column(String(64), nullable=True, comment="配送电话 (ship_phone_number)")

    # 关键时间字段
    purchase_date = Column(DateTime, nullable=True, comment="购买日期 (purchase_date_2 / purchase_date)")
    payments_date = Column(DateTime, nullable=True, comment="付款日期 (payments_date_2 / payments_date)")
    shipment_date = Column(DateTime, nullable=True, comment="装运日期 (shipment_date_2 / shipment_date)")
    reporting_date = Column(DateTime, nullable=True, comment="报表日期 (reporting_date_2 / reporting_date)")
    estimated_arrival_date = Column(DateTime, nullable=True, comment="预计到达日期 (estimated_arrival_date_2)")
    site_shipment_date = Column(DateTime, nullable=True, comment="站点装运日期 (site_shipment_date)")
    create_time = Column(DateTime, nullable=True, comment="马帮创建记录时间 (create_time)")

    # 原始报文与同步追踪
    raw_data = Column(LONGTEXT, nullable=True, comment="原始完整JSON数据")
    sync_time = Column(DateTime, default=datetime.now, comment="本地入库同步时间")

    __table_args__ = (
        Index("idx_mfs_shipment_item_id", "shipment_item_id"),
        Index("idx_mfs_shipment_id", "shipment_id"),
        Index("idx_mfs_amazon_order_id", "amazon_order_id"),
        Index("idx_mfs_tracking_number", "tracking_number"),
        Index("idx_mfs_sku", "sku"),
        Index("idx_mfs_local_sku", "local_sku"),
        Index("idx_mfs_carrier", "carrier"),
        Index("idx_mfs_shop_name", "shop_name"),
        Index("idx_mfs_amazonsite", "amazonsite"),
        Index("idx_mfs_shipment_date", "shipment_date"),
        Index("idx_mfs_reporting_date", "reporting_date"),
        Index("idx_mfs_purchase_date", "purchase_date"),
        Index("idx_mfs_payments_date", "payments_date"),
        Index("idx_mfs_created_id", "shipment_date", "id"),
    )


class ReturnInspectionAuditResolution(Base):
    """退货验货与流水差异排查 人工处理标记记录表"""
    __tablename__ = "return_inspection_audit_resolutions"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    platform_order_id = Column(String(64), nullable=False, comment="平台单号/订单号")
    stock_sku = Column(String(64), nullable=False, comment="商品库存SKU")

    # 状态: RESOLVED 已处理/已核减, IGNORED 已确认忽略, UNRESOLVED 未处理(或撤销)
    resolve_status = Column(String(32), default="RESOLVED", nullable=False, comment="处理状态 (RESOLVED/IGNORED/UNRESOLVED)")
    # 处理类型: MABANG_MANUAL_OUT (马帮手动出库核减), LOG_VOIDED (作废多余流水), NORMAL_DIFFERENCE (正常差异/损耗忽略), OTHER (其他)
    resolution_type = Column(String(64), nullable=True, comment="处理动作类型")
    resolved_qty = Column(Integer, default=0, comment="核减/调整件数")

    operator = Column(String(64), nullable=True, comment="操作人")
    remark = Column(Text, nullable=True, comment="处理说明/核减流水号凭证")
    resolved_at = Column(DateTime, default=datetime.now, comment="处理标记时间")
    created_at = Column(DateTime, default=datetime.now, comment="创建时间")
    updated_at = Column(DateTime, default=datetime.now, onupdate=datetime.now, comment="最后更新时间")

    __table_args__ = (
        Index("idx_riar_order_sku", "platform_order_id", "stock_sku", unique=True),
        Index("idx_riar_status", "resolve_status"),
        Index("idx_riar_resolved_at", "resolved_at"),
    )


class ReturnInspectionAuditResolutionLog(Base):
    """退货验货与流水差异排查 人工处理操作历史日志表"""
    __tablename__ = "return_inspection_audit_resolution_logs"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    platform_order_id = Column(String(64), nullable=False, comment="平台单号/订单号")
    stock_sku = Column(String(64), nullable=False, comment="商品库存SKU")

    action = Column(String(32), default="RESOLVE", nullable=False, comment="动作类型: RESOLVE/UPDATE/CANCEL/BATCH_RESOLVE")
    old_resolve_status = Column(String(32), nullable=True, comment="变更前处理状态")
    new_resolve_status = Column(String(32), nullable=False, comment="变更后处理状态")
    resolution_type = Column(String(64), nullable=True, comment="处理动作类型")
    resolved_qty = Column(Integer, default=0, comment="核减/调整件数")

    operator = Column(String(64), nullable=True, comment="操作人")
    remark = Column(Text, nullable=True, comment="处理说明/凭证")
    created_at = Column(DateTime, default=datetime.now, comment="操作记录时间")

    __table_args__ = (
        Index("idx_riarl_order_sku", "platform_order_id", "stock_sku"),
        Index("idx_riarl_created_at", "created_at"),
    )


class MabangReturnStorageAuditResolution(Base):
    """马帮退货单与流水对账(良次仓) 人工处理标记记录表"""
    __tablename__ = "mabang_return_storage_audit_resolutions"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    return_order_id = Column(String(64), nullable=False, comment="马帮退货订单号/单据号")
    stock_sku = Column(String(64), nullable=False, comment="商品库存SKU")

    # 状态: RESOLVED 已处理/已核减, IGNORED 已确认忽略免调, UNRESOLVED 待处理(或撤销恢复)
    resolve_status = Column(String(32), default="RESOLVED", nullable=False, comment="处理状态 (RESOLVED/IGNORED/UNRESOLVED)")
    # 处理类型: MABANG_MANUAL_OUT (马帮手工出库核减), CANCEL_STORAGE_LOG (冲销流水), DATA_CORRECTION (单据数据修正), NORMAL_DIFFERENCE (正常差异/免调), OTHER (其他)
    resolution_type = Column(String(64), nullable=True, comment="处理动作类型")
    resolved_qty = Column(Integer, default=0, comment="核减/调整件数")

    operator = Column(String(64), nullable=True, comment="操作人")
    remark = Column(Text, nullable=True, comment="处理说明/核减流水凭证")
    resolved_at = Column(DateTime, default=datetime.now, comment="处理标记时间")
    created_at = Column(DateTime, default=datetime.now, comment="创建时间")
    updated_at = Column(DateTime, default=datetime.now, onupdate=datetime.now, comment="最后更新时间")

    __table_args__ = (
        Index("idx_mrsar_order_sku", "return_order_id", "stock_sku", unique=True),
        Index("idx_mrsar_status", "resolve_status"),
        Index("idx_mrsar_resolved_at", "resolved_at"),
    )


class MabangReturnStorageAuditResolutionLog(Base):
    """马帮退货单与流水对账(良次仓) 人工处理操作历史日志表"""
    __tablename__ = "mabang_return_storage_audit_resolution_logs"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    return_order_id = Column(String(64), nullable=False, comment="马帮退货订单号/单据号")
    stock_sku = Column(String(64), nullable=False, comment="商品库存SKU")

    action = Column(String(32), default="RESOLVE", nullable=False, comment="动作类型: RESOLVE/UPDATE/CANCEL/BATCH_RESOLVE")
    old_resolve_status = Column(String(32), nullable=True, comment="变更前处理状态")
    new_resolve_status = Column(String(32), nullable=False, comment="变更后处理状态")
    resolution_type = Column(String(64), nullable=True, comment="处理动作类型")
    resolved_qty = Column(Integer, default=0, comment="核减/调整件数")

    operator = Column(String(64), nullable=True, comment="操作人")
    remark = Column(Text, nullable=True, comment="处理说明/凭证")
    created_at = Column(DateTime, default=datetime.now, comment="操作记录时间")

    __table_args__ = (
        Index("idx_mrsarl_order_sku", "return_order_id", "stock_sku"),
        Index("idx_mrsarl_created_at", "created_at"),
    )


class ScenarioMonitorResolution(Base):
    """日常监控与场景报表 异常数据处理标记主表"""
    __tablename__ = "scenario_monitor_resolutions"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    scenario_id = Column(String(64), nullable=False, comment="监控场景ID (如 mabang_order_multi_warehouse)")
    business_key = Column(String(128), nullable=False, comment="业务主键/平台单号/订单号 (如 platform_order_id)")
    erp_order_id = Column(String(64), nullable=True, comment="马帮ERP单号 (冗余显示)")

    # 状态: UNRESOLVED待处理, PROCESSING处理中, RESOLVED已处理, IGNORED无需处理/忽略
    resolve_status = Column(String(32), default="RESOLVED", nullable=False, comment="处理状态 (UNRESOLVED/PROCESSING/RESOLVED/IGNORED)")
    # 处理类型: WAREHOUSE_SPLIT 拆单分包, ORDER_CANCEL 作废重发, INVENTORY_TRANSFER 仓间调拨, MANUAL_VERIFIED 人工核实正常, OTHER 其他
    resolution_type = Column(String(64), nullable=True, comment="处理动作类型")

    operator = Column(String(64), nullable=True, comment="最新操作人")
    remark = Column(Text, nullable=True, comment="最新处理说明/日志备注")
    resolved_at = Column(DateTime, default=datetime.now, comment="最新处理时间")
    created_at = Column(DateTime, default=datetime.now, comment="首次记录时间")
    updated_at = Column(DateTime, default=datetime.now, onupdate=datetime.now, comment="最后更新时间")

    __table_args__ = (
        Index("uk_smr_scen_key", "scenario_id", "business_key", unique=True),
        Index("idx_smr_scen_status", "scenario_id", "resolve_status"),
        Index("idx_smr_resolved_at", "resolved_at"),
    )


class ScenarioMonitorResolutionLog(Base):
    """日常监控与场景报表 异常数据处理操作历史日志表"""
    __tablename__ = "scenario_monitor_resolution_logs"

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    scenario_id = Column(String(64), nullable=False, comment="监控场景ID")
    business_key = Column(String(128), nullable=False, comment="业务主键/平台单号")

    action = Column(String(32), default="RESOLVE", nullable=False, comment="动作: RESOLVE/PROCESSING/IGNORE/RESET/ADD_NOTE")
    old_resolve_status = Column(String(32), nullable=True, comment="变更前处理状态")
    new_resolve_status = Column(String(32), nullable=False, comment="变更后处理状态")
    resolution_type = Column(String(64), nullable=True, comment="处理动作类型")

    operator = Column(String(64), nullable=True, comment="操作人")
    remark = Column(Text, nullable=True, comment="处理说明/日志内容")
    created_at = Column(DateTime, default=datetime.now, comment="操作时间")

    __table_args__ = (
        Index("idx_smrl_scen_key", "scenario_id", "business_key"),
        Index("idx_smrl_created_at", "created_at"),
    )














