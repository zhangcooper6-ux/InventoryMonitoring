import os
from typing import Optional, List
from pydantic import BaseModel, Field
import yaml
from dotenv import load_dotenv

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_CONFIG_PATH = os.path.join(BASE_DIR, "config", "config.yaml")
DEFAULT_ZTO_WATCH_DIR = os.path.join(BASE_DIR, "data", "zto_return_imports")
load_dotenv(os.path.join(BASE_DIR, ".env"))

class DatabaseConfig(BaseModel):
    # 敏感配置请放在本地 config/config.yaml（已加入 .gitignore）或环境变量中
    host: str = ""
    port: int = 3306
    user: str = ""
    password: str = ""
    db_name: str = "inventory_reconcile"
    pool_size: int = 10
    max_overflow: int = 20

class MabangConfig(BaseModel):
    enabled: bool = True
    base_url: str = "https://gwapi.mabangerp.com"
    developer_id: str = ""
    secret_key: str = ""
    page_size: int = 100
    rate_limit_per_minute: int = 300

class YuancangConfig(BaseModel):
    enabled: bool = True
    base_url: str = "https://api.yc-client.anestcang.com"
    app_key: str = ""
    app_secret: str = ""
    bearer_token: str = ""
    page_size: int = 100

class ZtoApConfig(BaseModel):
    enabled: bool = True
    base_url: str = "https://openapi.blueorigin.cc"
    app_key: str = ""
    app_secret: str = ""
    supplier_code: str = "SUP_ZTO_AP_01"
    owner_code: str = "CS260375"
    page_size: int = 100
    warehouses: List[str] = Field(default_factory=lambda: ["MY01KL", "TH01BKK", "ID03TGR"])
    return_excel_watch_dir: str = "data/zto_return_imports"

class LocadConfig(BaseModel):
    enabled: bool = False
    base_url: str = "https://dashboard.golocad.com"
    username: str = ""
    password: str = ""
    brand_id: int = 3106
    connection_id: str = "USMIL1235ID"
    supplier_code: str = "SUP_LOCAD_01"
    supplier_name: str = "Locad海外仓-Usmile"
    warehouses: List[str] = Field(default_factory=lambda: ["2740"])
    page_size: int = Field(default=100, ge=1, le=5000)
    timeout_seconds: int = Field(default=30, ge=1, le=120)


class JobConfig(BaseModel):
    enabled: bool = True
    cron: str
    is_sku_storage: Optional[int] = 1   # 推广赠品补偿专用: 是否自动完成商品入库 1:是 0:否
    is_clear_zero: Optional[int] = 1    # 推广赠品补偿专用: 订单下SKU是否清零 1:是 0:否
    source: Optional[str] = None        # 推广赠品补偿专用: 来源/执行售后规则(如"201")
    max_chunk_hours: Optional[float] = None  # 销售订单/增量同步专用: 切片跨度(小时，默认1.0)
    safety_buffer_seconds: Optional[int] = None # 增量同步专用: 防漏单重叠缓冲(秒，默认600)

class SchedulerConfig(BaseModel):
    enable_scheduler: bool = True  # 全局总开关
    sync_locad_return_orders: JobConfig = JobConfig(enabled=True, cron="*/15 * * * *", max_chunk_hours=24, safety_buffer_seconds=600)
    sync_inventory: JobConfig = JobConfig(enabled=True, cron="0 */2 * * *")      # 定时库存同步
    sync_sku_master: JobConfig = JobConfig(enabled=True, cron="0 1 * * *")       # 定时马帮SKU主档更新(默认每天凌晨1点)
    sync_target_product: JobConfig = JobConfig(enabled=True, cron="0 2 * * *")   # 定时海外仓商品主档更新(默认每天凌晨2点)
    sync_warehouse_master: JobConfig = JobConfig(enabled=True, cron="0 3 * * *") # 定时马帮仓库主档更新(默认每天凌晨3点)
    sync_inventory_orders: JobConfig = JobConfig(enabled=True, cron="0 4 * * *") # 定时马帮库存盘点单更新(默认每天凌晨4点)
    sync_return_orders: JobConfig = JobConfig(enabled=True, cron="0 5 * * *")    # 定时马帮退货单更新(默认每天凌晨5点)
    sync_yuancang_return_orders: JobConfig = JobConfig(enabled=True, cron="0 6 * * *") # 定时元仓退货单更新(默认每天凌晨6点)
    sync_zto_return_orders: JobConfig = JobConfig(enabled=True, cron="*/15 * * * *")   # 定时中通亚太退货单Excel扫描导入(默认每15分钟)
    compensate_promo_return_orders: JobConfig = JobConfig(enabled=True, cron="30 6 * * *") # 定时元仓推广赠品退货补偿至马帮(默认每天凌晨6点半)
    compensate_rules_return_orders: JobConfig = JobConfig(enabled=True, cron="0 7 * * *") # 定时退货补偿规则引擎巡检与补推(默认每天早7点)
    inspection_rules_return_orders: JobConfig = JobConfig(enabled=True, cron="30 7 * * *") # 定时退货单验货确认入库规则巡检(默认每天早7点半)
    sync_mabang_orders: JobConfig = JobConfig(enabled=True, cron="0 */4 * * *") # 定时马帮销售订单更新(默认每4小时)
    sync_mabang_fba_shipments: JobConfig = JobConfig(enabled=True, cron="15 */4 * * *") # 定时马帮FBA货件/调拨发货列表同步(默认每4小时)
    sync_mabang_storage_logs: JobConfig = JobConfig(enabled=True, cron="30 */2 * * *") # 定时马帮商品出入库流水同步(默认每2小时)
    sync_yuancang_stock_logs: JobConfig = JobConfig(enabled=True, cron="45 */2 * * *") # 定时元仓海外仓库存动态记录同步(默认每2小时)
    sync_mabang_fulfilled_shipments: JobConfig = JobConfig(enabled=True, cron="30 */2 * * *") # 定时马帮亚马逊配送货件报告增量同步(默认每2小时)
    audit_return_inspection_storage: JobConfig = JobConfig(enabled=True, cron="0 8 * * *") # 定时退货验货入库与马帮出入库流水核对排查(默认每天早8点)
    audit_mabang_return_storage: JobConfig = JobConfig(enabled=True, cron="0 9 * * *")     # 定时马帮退货单与流水对账(良次仓)(默认每天早9点)
    reconcile: JobConfig = JobConfig(enabled=True, cron="30 */2 * * *")          # 定时库存核对

    # 兼容历史属性
    @property
    def sync_cron(self) -> str:
        return self.sync_inventory.cron

    @property
    def reconcile_cron(self) -> str:
        return self.reconcile.cron

class AppConfig(BaseModel):
    app_name: str = "Inventory Reconciliation Platform"
    debug: bool = True
    port: int = 8300
    db: DatabaseConfig = DatabaseConfig()
    mabang: MabangConfig = MabangConfig()
    yuancang: YuancangConfig = YuancangConfig()
    zto_ap: ZtoApConfig = ZtoApConfig()
    locad: LocadConfig = Field(default_factory=LocadConfig)
    scheduler: SchedulerConfig = SchedulerConfig()

def load_config(config_path: str = DEFAULT_CONFIG_PATH) -> AppConfig:
    if os.path.exists(config_path):
        with open(config_path, "r", encoding="utf-8") as f:
            data = yaml.safe_load(f)
            if data:
                # 迁移升级旧版的 scheduler 配置
                sched = data.get("scheduler", {})
                if "sync_inventory" not in sched:
                    sched_cfg = {
                        "enable_scheduler": sched.get("enable_scheduler", True),
                        "sync_inventory": {"enabled": True, "cron": sched.get("sync_cron", "0 */2 * * *")},
                        "sync_sku_master": {"enabled": True, "cron": "0 1 * * *"},
                        "reconcile": {"enabled": True, "cron": sched.get("reconcile_cron", "30 */2 * * *")}
                    }
                    data["scheduler"] = sched_cfg
                return AppConfig(**data)
    
    cfg = AppConfig()
    save_config(cfg, config_path)
    return cfg

def save_config(cfg: AppConfig, config_path: str = DEFAULT_CONFIG_PATH):
    os.makedirs(os.path.dirname(config_path), exist_ok=True)
    with open(config_path, "w", encoding="utf-8") as f:
        yaml.safe_dump(cfg.model_dump(), f, allow_unicode=True, sort_keys=False)

settings = load_config()


def resolve_zto_return_watch_dir(custom_dir: Optional[str] = None) -> str:
    """
    解析中通亚太退货单 Excel 监控目录（兼容 Windows 与 Linux 双运行环境）：
    优先级：
    1. 显式传入的 custom_dir 参数
    2. 环境变量 ZTO_RETURN_EXCEL_WATCH_DIR（适用于 Docker / Linux / Windows 多环境部署隔离）
    3. config.yaml 中的 zto_ap.return_excel_watch_dir（支持相对路径如 data/zto_return_imports 或各系统绝对路径）
    4. 默认跨平台路径 <BASE_DIR>/data/zto_return_imports

    跨平台自动容错：
    - 若当前为 Linux/macOS (os.name != 'nt')，但配置了 Windows 盘符路径（如 d:\\...），自动回退至项目根目录下 data/zto_return_imports。
    - 若当前为 Windows (os.name == 'nt')，但配置了 Linux 根路径（如 /data/... 或 /opt/...），自动回退至项目根目录下 data\\zto_return_imports。
    - 若配置为相对路径（如 data/zto_return_imports），自动基于项目根目录 BASE_DIR 转为当前系统的规范绝对路径。
    """
    env_dir = (os.environ.get("ZTO_RETURN_EXCEL_WATCH_DIR") or "").strip()
    cfg_dir = (getattr(settings.zto_ap, "return_excel_watch_dir", None) or "").strip()
    raw = (custom_dir or "").strip() or env_dir or cfg_dir

    if not raw:
        return DEFAULT_ZTO_WATCH_DIR

    raw_expanded = os.path.expanduser(os.path.expandvars(raw))
    is_win_drive = len(raw_expanded) >= 2 and raw_expanded[0].isalpha() and raw_expanded[1] == ":"
    is_unix_abs = raw_expanded.startswith("/") and not raw_expanded.startswith("//")

    # 跨操作系统路径自动回退保护
    if os.name != "nt" and is_win_drive:
        return DEFAULT_ZTO_WATCH_DIR
    if os.name == "nt" and is_unix_abs:
        return DEFAULT_ZTO_WATCH_DIR

    # 判断是否为当前系统的绝对路径
    if os.path.isabs(raw_expanded) or (os.name == "nt" and is_win_drive):
        return os.path.normpath(raw_expanded)

    # 相对路径统一相对于项目根目录 BASE_DIR 解析
    clean_rel = raw_expanded.replace("\\", "/").lstrip("./")
    return os.path.normpath(os.path.join(BASE_DIR, *clean_rel.split("/")))

