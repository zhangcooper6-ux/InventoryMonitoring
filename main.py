import os
import logging
import threading
from contextlib import asynccontextmanager
from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from fastapi.middleware.cors import CORSMiddleware
from api.config_routes import router as config_router
from api.reconcile_routes import router as reconcile_router
from api.report_routes import router as report_router
from api.locad_return_routes import router as locad_return_router, config_router as locad_return_config_router
from api.mabang_virtual_sku_routes import router as mabang_virtual_sku_router
from scheduler.manager import start_scheduler
from config.settings import settings
from core.database import engine, Base, init_db_schema
import models.entities  # noqa: F401 确保所有模型注册至 Base.metadata

logger = logging.getLogger("AppLifespan")

@asynccontextmanager
async def lifespan(app: FastAPI):
    # 1. 以非阻塞后台线程形式初始化数据库表结构，杜绝远端网络/VPN延迟导致应用死锁在 "Waiting for application startup"
    def _safe_init_db():
        try:
            logger.info("Checking database schema and connectivity in background...")
            Base.metadata.create_all(bind=engine)
            from core.locad_return_schema import ensure_locad_return_schema
            ensure_locad_return_schema(engine)
            init_db_schema()
            from services.mabang_virtual_sku_service import backfill_virtual_skus
            from core.database import SessionLocal
            with SessionLocal() as db:
                logger.info("Virtual SKU backfill completed: %s", backfill_virtual_skus(db))
            logger.info("Database schema verification completed successfully.")
        except Exception as e:
            logger.warning(f"Database schema verification skipped or deferred (network/VPN notice): {e}")

    init_thread = threading.Thread(target=_safe_init_db, name="DbSchemaInitThread", daemon=True)
    init_thread.start()

    # 2. 服务启动时初始化定时调度器
    try:
        start_scheduler()
    except Exception as e:
        logger.error(f"Scheduler startup warning: {e}")

    yield

app = FastAPI(
    title="多方库存差异核对监控系统",
    description="马帮ERP与下游三方仓（元仓等）多维度库存同步与差异核对系统",
    version="1.0.0",
    lifespan=lifespan
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(config_router)
app.include_router(reconcile_router)
app.include_router(report_router)
app.include_router(locad_return_router)
app.include_router(locad_return_config_router)
app.include_router(mabang_virtual_sku_router)

static_dir = os.path.join(os.path.dirname(__file__), "static")
if os.path.exists(static_dir):
    app.mount("/static", StaticFiles(directory=static_dir), name="static")

@app.get("/")
def read_root():
    index_path = os.path.join(static_dir, "index.html")
    if os.path.exists(index_path):
        return FileResponse(
            index_path,
            headers={"Cache-Control": "no-cache, no-store, must-revalidate"}
        )
    return {"status": "running", "service": "Inventory Reconciliation Platform"}

# touch reload timestamp 2026-10-12 10:30:00

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=settings.port, reload=True)
