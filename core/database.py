import urllib.parse
from sqlalchemy import create_engine
from sqlalchemy.orm import declarative_base, sessionmaker, scoped_session
from config.settings import settings

db_cfg = settings.db
encoded_password = urllib.parse.quote_plus(db_cfg.password)
DATABASE_URL = f"mysql+pymysql://{db_cfg.user}:{encoded_password}@{db_cfg.host}:{db_cfg.port}/{db_cfg.db_name}?charset=utf8mb4"

engine = create_engine(
    DATABASE_URL,
    pool_size=db_cfg.pool_size,
    max_overflow=db_cfg.max_overflow,
    pool_recycle=300,  # 缩短至5分钟，防止 VPN/网关静默超时切断长连接导致 10053 异常
    pool_pre_ping=True,  # 每次取连接前发 ping 探测连接可用性
    pool_timeout=20,
    connect_args={
        "connect_timeout": 15,
        "read_timeout": 180,
        "write_timeout": 180
    },
    echo=False
)

SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)

Base = declarative_base()

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

def init_db_schema():
    """检查并自动迁移缺失的表字段与索引（轻量幂等检查，毫秒级完成，不阻塞应用启动）"""
    from sqlalchemy import text
    try:
        with engine.begin() as conn:
            res = conn.execute(text("DESCRIBE mabang_return_order")).fetchall()
            existing_cols = {r[0] for r in res}
            if "return_status" not in existing_cols:
                conn.execute(text("ALTER TABLE mabang_return_order ADD COLUMN return_status VARCHAR(32) NULL COMMENT '退回状态: 0待退回 1退回中 2已退回 3包裹丢失' AFTER approval_status"))
                try:
                    conn.execute(text("CREATE INDEX idx_mro_return_status ON mabang_return_order (return_status)"))
                except Exception:
                    pass
            if "fba_flag" not in existing_cols:
                conn.execute(text("ALTER TABLE mabang_return_order ADD COLUMN fba_flag VARCHAR(32) NULL COMMENT 'FBA标识: 1非FBA 2FBA' AFTER return_status"))
                try:
                    conn.execute(text("CREATE INDEX idx_mro_fba_flag ON mabang_return_order (fba_flag)"))
                except Exception:
                    pass
    except Exception as e:
        # 表可能尚未创建或网络处于重连状态，由主流程统一容错
        pass

    try:
        from models.entities import ScenarioMonitorResolution, ScenarioMonitorResolutionLog
        Base.metadata.create_all(
            bind=engine,
            tables=[
                ScenarioMonitorResolution.__table__,
                ScenarioMonitorResolutionLog.__table__
            ]
        )
    except Exception:
        pass


