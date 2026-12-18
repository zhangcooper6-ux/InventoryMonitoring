import logging
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from datetime import datetime, timedelta
from config.settings import settings
from services.sync_service import SyncService
from core.database import SessionLocal
from core.warehouse_sources import warehouse_sources

logger = logging.getLogger("Scheduler")

# 配置 APScheduler: 增加 misfire_grace_time 容错时间(3600秒)，开启独立线程池并发执行，避免多个 Job 同时到达时阻塞排队或超时丢失
scheduler = BackgroundScheduler(
    job_defaults={
        "misfire_grace_time": 3600,
        "coalesce": True,
        "max_instances": 3
    }
)

def scheduled_sync_job():
    """定时库存同步任务"""
    logger.info("Executing scheduled inventory sync job...")
    db = SessionLocal()
    try:
        service = SyncService(db)
        res = service.sync_all_active_warehouses()
        logger.info(f"Scheduled sync completed: {res}")
    except Exception as e:
        logger.error(f"Error during scheduled sync: {e}")
    finally:
        db.close()

def scheduled_sku_master_job():
    """定时更新马帮SKU主档任务 (固定使用已开通的 stock-do-search-sku-list-new 接口)"""
    logger.info("Executing scheduled Mabang SKU master sync job...")
    db = SessionLocal()
    try:
        service = SyncService(db)
        res = service.sync_mabang_sku_master(days_back=28, api_type="stock-do-search-sku-list-new")
        logger.info(f"Scheduled Mabang SKU master sync completed: {res}")
    except Exception as e:
        logger.error(f"Error during scheduled SKU master sync: {e}")
    finally:
        db.close()

def scheduled_target_product_job():
    """定时更新下游海外仓(元仓 YUANCANG + 中通亚太 ZTO_AP)商品主档任务"""
    logger.info("Executing scheduled target product master sync job...")
    db = SessionLocal()
    try:
        service = SyncService(db)
        for source in warehouse_sources():
            if not source["enabled"]:
                continue
            try:
                result = service.sync_target_products(target_system=source["system_code"], supplier_code=source["supplier_code"])
                logger.info("Scheduled %s target product sync completed: %s", source["system_code"], result)
            except Exception:
                db.rollback()
                logger.exception("Target product sync failed for %s", source["system_code"])
    except Exception as e:
        logger.error(f"Error during scheduled target product sync: {e}")
    finally:
        db.close()

def scheduled_warehouse_master_job():
    """定时更新马帮仓库主档任务"""
    logger.info("Executing scheduled mabang warehouse master sync job...")
    db = SessionLocal()
    try:
        service = SyncService(db)
        res = service.sync_mabang_warehouses()
        logger.info(f"Scheduled mabang warehouse sync completed: {res}")
    except Exception as e:
        logger.error(f"Error during scheduled mabang warehouse sync: {e}")
    finally:
        db.close()

def scheduled_inventory_orders_job():
    """定时更新马帮库存盘点单任务 (get-inventory-list-v2, 增量拉取最近25天数据)"""
    logger.info("Executing scheduled mabang inventory orders sync job (last 25 days)...")
    db = SessionLocal()
    try:
        service = SyncService(db)
        now = datetime.now()
        start_str = (now - timedelta(days=25)).strftime("%Y-%m-%d 00:00:00")
        end_str = now.strftime("%Y-%m-%d %H:%M:%S")
        res = service.sync_mabang_inventory_orders(start_time=start_str, end_time=end_str, time_type="now")
        logger.info(f"Scheduled mabang inventory orders sync completed: {res}")
    except Exception as e:
        logger.error(f"Error during scheduled mabang inventory orders sync: {e}")
    finally:
        db.close()

def scheduled_return_orders_sync_job():
    """定时同步马帮退货单(基于时间水位线滚动推进 + 10分钟防漏单安全重叠缓冲 + 6小时平滑切片)"""
    logger.info("Executing scheduled mabang return orders sync job (incremental watermark)...")
    db = SessionLocal()
    try:
        service = SyncService(db)
        buffer_sec = 600
        try:
            buffer_val = service.get_system_config_value("mabang_return_orders_safety_buffer_seconds")
            if buffer_val and buffer_val.isdigit():
                buffer_sec = int(buffer_val)
        except Exception:
            pass
        res = service.sync_mabang_return_orders_incremental_watermark(
            safety_buffer_seconds=buffer_sec,
            max_chunk_hours=6
        )
        logger.info(f"Scheduled mabang return orders sync completed: {res}")
    except Exception as e:
        logger.error(f"Error during scheduled mabang return orders sync: {e}")
    finally:
        db.close()

def scheduled_yuancang_return_orders_sync_job():
    """定时同步元仓退货单 (基于时间水位线滚动推进 + 10分钟防漏单安全重叠缓冲 + 7天分段切片 + 自动富化)"""
    logger.info("Executing scheduled yuancang return orders sync job (incremental watermark)...")
    db = SessionLocal()
    try:
        service = SyncService(db)
        res = service.sync_yuancang_return_orders_incremental_watermark(
            safety_buffer_seconds=600,  # 10分钟防临界漏单缓冲
            max_chunk_days=7            # 7天一个切片分段推进
        )
        logger.info(f"Scheduled yuancang return orders sync completed: {res}")
    except Exception as e:
        logger.error(f"Error during scheduled yuancang return orders sync: {e}")
    finally:
        db.close()

def scheduled_zto_return_orders_import_job():
    """定时扫描配置的监控目录，自动导入中通亚太退货单 Excel 并关联马帮富化"""
    logger.info("Executing scheduled ZTO return orders auto import job...")
    db = SessionLocal()
    try:
        service = SyncService(db)
        res = service.scan_and_import_zto_return_excel_dir(trigger_type="AUTO_SCAN")
        logger.info(f"Scheduled ZTO return orders import completed: {res}")
        if res.get("imported_files", 0) > 0 or res.get("updated_orders", 0) > 0 or res.get("new_orders", 0) > 0:
            enrich_res = service.enrich_zto_return_orders_from_mabang(limit=2000)
            logger.info(f"Auto enrich ZTO return orders after import: {enrich_res}")
    except Exception as e:
        logger.error(f"Error during scheduled ZTO return orders import: {e}")
    finally:
        db.close()


def scheduled_locad_return_orders_sync_job():
    """Download new Locad returns and rotate historical detail refreshes."""
    if not settings.locad.enabled:
        logger.info("Locad integration is disabled; skipping returns sync")
        return
    from services.locad_return_service import LocadReturnService, LocadSyncBusy
    db = SessionLocal()
    try:
        result = LocadReturnService(db).sync()
        if result["success"]:
            logger.info("Scheduled Locad returns sync: %s", result)
        else:
            logger.error("Scheduled Locad returns sync incomplete: %s", result)
    except LocadSyncBusy as exc:
        logger.info("Locad returns sync skipped: %s", exc)
    except Exception:
        db.rollback()
        logger.exception("Scheduled Locad returns sync failed")
    finally:
        db.close()

def scheduled_compensate_promo_return_orders_job():
    """定时扫描元仓推广赠品退货单向马帮ERP补偿创建退货单 (增量扫描近7天变动、已富化、推广赠品店铺、已完成且未补偿单据)"""
    logger.info("Executing scheduled compensate promo return orders job...")
    db = SessionLocal()
    try:
        service = SyncService(db)
        now = datetime.now()
        start_str = (now - timedelta(days=7)).strftime("%Y-%m-%d 00:00:00")
        end_str = now.strftime("%Y-%m-%d %H:%M:%S")

        # 从全局配置中读取 is_sku_storage, is_clear_zero 与 source 参数
        promo_cfg = getattr(settings.scheduler, "compensate_promo_return_orders", None)
        is_sku_storage = promo_cfg.is_sku_storage if promo_cfg and promo_cfg.is_sku_storage is not None else 1
        is_clear_zero = promo_cfg.is_clear_zero if promo_cfg and promo_cfg.is_clear_zero is not None else 1
        source = promo_cfg.source if promo_cfg else None

        # 扫描近7天内变动、已富化且店铺包含“推广赠品”、退货状态为 60(已完成)、尚未补偿的单据
        res = service.compensate_promo_return_orders_batch(
            limit=200,
            force_retry_failed=False,
            shop_keyword="推广赠品",
            return_status=60,  # 60: 已完成
            update_time_from=start_str,
            update_time_to=end_str,
            is_sku_storage=is_sku_storage,
            is_clear_zero=is_clear_zero,
            source=source
        )
        logger.info(f"Scheduled compensate promo return orders completed: {res}")
    except Exception as e:
        logger.error(f"Error during scheduled compensate promo return orders: {e}")
    finally:
        db.close()

def scheduled_compensate_rules_return_orders_job():
    """定时退货补偿规则引擎任务: 巡检海外仓已完成验货入库退货单，按良品数量对齐马帮已发货/非退货/CANCELLED/已预报销售单创建马帮退货单 (业务类型: CREATE_RETURN)"""
    logger.info("Executing scheduled return compensation rule engine job (CREATE_RETURN)...")
    from services.compensation_service import ReturnCompensationService
    db = SessionLocal()
    try:
        service = ReturnCompensationService(db)
        res = service.run_auto_scheduled_compensation(days_back=15, rule_type="CREATE_RETURN")
        logger.info(f"Scheduled return compensation rule engine completed: {res}")
    except Exception as e:
        logger.error(f"Error during scheduled return compensation rule engine: {e}")
    finally:
        db.close()

def scheduled_inspection_rules_return_orders_job():
    """定时退货单验货确认入库规则巡检: 筛选规则类型为 INSPECTION_WAREHOUSE 的规则，提取良品数自动调用马帮验货入库接口确认入库"""
    logger.info("Executing scheduled return inspection warehouse rule engine job (INSPECTION_WAREHOUSE)...")
    from services.compensation_service import ReturnCompensationService
    db = SessionLocal()
    try:
        service = ReturnCompensationService(db)
        res = service.run_auto_scheduled_compensation(days_back=15, rule_type="INSPECTION_WAREHOUSE")
        logger.info(f"Scheduled return inspection warehouse rule engine completed: {res}")
    except Exception as e:
        logger.error(f"Error during scheduled return inspection warehouse rule engine: {e}")
    finally:
        db.close()

def scheduled_mabang_orders_sync_job():
    """定时同步马帮销售订单 (基于时间高水位线滚动推进 + 防漏单安全重叠缓冲 + 平滑自动切片，支持从系统配置与config.yaml动态自定义切片参数)"""
    logger.info("Executing scheduled mabang sales orders sync job (incremental watermark)...")
    db = SessionLocal()
    try:
        service = SyncService(db)
        res = service.sync_mabang_orders_incremental_watermark()
        if res.get("skipped"):
            logger.info("Scheduled sales-order sync skipped: %s", res.get("message"))
        elif res.get("success"):
            logger.info("Scheduled mabang sales orders sync completed: %s", res)
        else:
            logger.error("Scheduled mabang sales orders sync incomplete: %s", res)
    except Exception as e:
        logger.error(f"Error during scheduled mabang sales orders sync: {e}")
    finally:
        db.close()

def scheduled_mabang_fba_shipments_sync_job():
    """定时同步马帮FBA货件/调拨发货列表 (hwc-shippbatch-get-shipment-list)"""
    logger.info("Executing scheduled mabang FBA shipments sync job...")
    db = SessionLocal()
    try:
        service = SyncService(db)
        res = service.sync_mabang_fba_shipments(status="")
        logger.info(f"Scheduled mabang FBA shipments sync completed: {res}")
    except Exception as e:
        logger.error(f"Error during scheduled mabang FBA shipments sync: {e}")
    finally:
        db.close()

def scheduled_mabang_storage_logs_sync_job():
    """定时同步马帮商品出入库流水 (warehouse-get-storage-log-data，基于高水位线滚动推进 + 30分钟防漏单安全重叠缓冲)"""
    logger.info("Executing scheduled mabang storage logs sync job (incremental watermark)...")
    db = SessionLocal()
    try:
        service = SyncService(db)
        res = service.sync_mabang_storage_logs_incremental_watermark(
            safety_buffer_seconds=1800,
            max_chunk_days=5
        )
        logger.info(f"Scheduled mabang storage logs sync completed: {res}")
    except Exception as e:
        logger.error(f"Error during scheduled mabang storage logs sync: {e}")
    finally:
        db.close()

def scheduled_yuancang_stock_logs_sync_job():
    """定时同步元仓海外仓库存动态记录 (/api/openPlatform/stock/logs，基于高水位线滚动推进 + 30分钟防漏单安全重叠缓冲 + 7天自适应切片)"""
    logger.info("Executing scheduled yuancang stock logs sync job (incremental watermark)...")
    db = SessionLocal()
    try:
        service = SyncService(db)
        res = service.sync_yuancang_stock_logs_incremental_watermark(
            safety_buffer_seconds=1800,
            max_chunk_days=7
        )
        logger.info(f"Scheduled yuancang stock logs sync completed: {res}")
    except Exception as e:
        logger.error(f"Error during scheduled yuancang stock logs sync: {e}")
    finally:
        db.close()

def scheduled_mabang_fulfilled_shipments_sync_job():
    """定时同步马帮亚马逊货件配送报告 (hwc-fulfilled-shipments-report-list，基于高水位线滚动推进 + 10分钟防漏单安全重叠缓冲 + 12小时平滑切片)"""
    logger.info("Executing scheduled mabang fulfilled shipments report sync job (incremental watermark)...")
    db = SessionLocal()
    try:
        service = SyncService(db)
        buffer_sec = 600
        try:
            buffer_val = service.get_system_config_value("mabang_fulfilled_shipments_safety_buffer_seconds")
            if buffer_val and buffer_val.isdigit():
                buffer_sec = int(buffer_val)
        except Exception:
            pass
        res = service.sync_mabang_fulfilled_shipments_incremental_watermark(
            safety_buffer_seconds=buffer_sec,
            max_chunk_hours=12
        )
        logger.info(f"Scheduled mabang fulfilled shipments sync completed: {res}")
    except Exception as e:
        logger.error(f"Error during scheduled mabang fulfilled shipments sync: {e}")
    finally:
        db.close()

def scheduled_return_inspection_storage_audit_job():
    """定时退货验货入库与马帮出入库流水核对排查任务 (扫描最近30天验货入库与马帮出入库流水，识别多入、错位、少入异常)"""
    logger.info("Executing scheduled return inspection storage audit job...")
    from services.compensation_service import ReturnCompensationService
    db = SessionLocal()
    try:
        service = ReturnCompensationService(db)
        now = datetime.now()
        start_str = (now - timedelta(days=30)).strftime("%Y-%m-%d")
        end_str = now.strftime("%Y-%m-%d")
        res = service.audit_return_inspection_storage_differences(
            start_date=start_str,
            end_date=end_str,
            anomaly_type="ALL",
            page=1,
            page_size=100
        )
        summary = res.get("summary", {})
        over_cnt = summary.get("over_received_count", 0)
        mismatch_cnt = summary.get("warehouse_mismatch_count", 0)
        logger.info(f"Scheduled return inspection audit completed. Scanned: {summary.get('total_scanned_records', 0)}, "
                    f"Over-received: {over_cnt}, Mismatch: {mismatch_cnt}, Under-received: {summary.get('under_received_count', 0)}")
        if over_cnt > 0 or mismatch_cnt > 0:
            logger.warning(f"⚠️ [Alert] Found {over_cnt} over-received and {mismatch_cnt} warehouse-mismatch inspection records!")
    except Exception as e:
        logger.error(f"Error during scheduled return inspection storage audit: {e}", exc_info=True)
    finally:
        db.close()

def scheduled_mabang_return_storage_audit_job():
    """定时马帮退货订单收货标识与出入库流水核对排查任务 (扫描最近30天退货数据，自动比对良品/不良品仓维度流水，识别多入、错位、少入等差异)"""
    logger.info("Executing scheduled mabang return storage audit job...")
    from services.mabang_return_reconcile_service import MabangReturnReconcileService
    db = SessionLocal()
    try:
        service = MabangReturnReconcileService(db)
        now = datetime.now()
        start_str = (now - timedelta(days=30)).strftime("%Y-%m-%d")
        end_str = now.strftime("%Y-%m-%d")
        res = service.audit_return_vs_storage_logs(
            start_date=start_str,
            end_date=end_str,
            date_type="create_date",
            anomaly_type="ALL",
            page=1,
            page_size=100
        )
        summary = res.get("summary", {})
        anom_cnt = summary.get("anomaly_count", 0)
        zero_cnt = summary.get("zero_received_but_storage_count", 0)
        gt_cnt = summary.get("storage_gt_return_count", 0)
        mismatch_cnt = summary.get("warehouse_mismatch_count", 0)
        under_cnt = summary.get("return_gt_storage_count", 0)
        logger.info(f"Scheduled mabang return storage audit completed. Scanned: {summary.get('total_return_items', 0)}, "
                    f"Anomaly: {anom_cnt} (ZeroReceivedStorage: {zero_cnt}, StorageGtReturn: {gt_cnt}, Mismatch: {mismatch_cnt}, UnderStorage: {under_cnt})")
        if anom_cnt > 0:
            logger.warning(f"⚠️ [Alert] Found {anom_cnt} anomalies in mabang return vs storage logs audit! (ZeroReceivedStorage: {zero_cnt}, StorageGt: {gt_cnt}, Mismatch: {mismatch_cnt})")
    except Exception as e:
        logger.error(f"Error during scheduled mabang return storage audit: {e}", exc_info=True)
    finally:
        db.close()

def scheduled_reconcile_job():
    """定时核对差异任务"""
    logger.info("Executing scheduled inventory reconciliation job...")
    from services.reconcile_service import ReconcileService
    db = SessionLocal()
    try:
        service = ReconcileService(db)
        batch = service.execute_reconciliation(trigger_type="AUTO")
        logger.info(f"Scheduled reconciliation completed. Batch: {batch.batch_no}, Diff SKUs: {batch.diff_sku_count}")
    except Exception as e:
        logger.error(f"Error during scheduled reconcile: {e}")
    finally:
        db.close()

def start_scheduler():
    if not settings.scheduler.enable_scheduler:
        logger.info("Scheduler is disabled in configuration.")
        return

    try:
        if not scheduler.running:
            scheduler.start()
        reload_scheduler_jobs()
        logger.info("Scheduler initialized successfully.")
    except Exception as e:
        logger.error(f"Failed to start scheduler: {e}")

def reload_scheduler_jobs():
    """重新加载定时任务配置 (支持全局开关与每个任务单独开关)"""
    try:
        scheduler.remove_all_jobs()
        sched_cfg = settings.scheduler
        if not sched_cfg.enable_scheduler:
            logger.info("Global scheduler is disabled. No jobs added.")
            return

        if not scheduler.running:
            scheduler.start()

        # 1. 库存同步任务
        if sched_cfg.sync_inventory.enabled:
            sync_trigger = CronTrigger.from_crontab(sched_cfg.sync_inventory.cron)
            scheduler.add_job(scheduled_sync_job, sync_trigger, id="inventory_sync_job", name="定时库存拉取与同步")
        else:
            logger.info("Job 'inventory_sync_job' is disabled individually.")

        # 2. SKU 主档更新任务
        if sched_cfg.sync_sku_master.enabled:
            sku_trigger = CronTrigger.from_crontab(sched_cfg.sync_sku_master.cron)
            scheduler.add_job(scheduled_sku_master_job, sku_trigger, id="sku_master_sync_job", name="定时马帮SKU主档同步")
        else:
            logger.info("Job 'sku_master_sync_job' is disabled individually.")

        # 3. 海外仓商品主档更新任务
        if getattr(sched_cfg, "sync_target_product", None) and sched_cfg.sync_target_product.enabled:
            target_prod_trigger = CronTrigger.from_crontab(sched_cfg.sync_target_product.cron)
            scheduler.add_job(scheduled_target_product_job, target_prod_trigger, id="target_product_sync_job", name="定时海外仓商品主档同步")
        else:
            logger.info("Job 'target_product_sync_job' is disabled individually.")

        # 4. 马帮仓库主档更新任务
        if getattr(sched_cfg, "sync_warehouse_master", None) and sched_cfg.sync_warehouse_master.enabled:
            wh_trigger = CronTrigger.from_crontab(sched_cfg.sync_warehouse_master.cron)
            scheduler.add_job(scheduled_warehouse_master_job, wh_trigger, id="warehouse_master_sync_job", name="定时马帮仓库主档同步")
        else:
            logger.info("Job 'warehouse_master_sync_job' is disabled individually.")

        # 5. 马帮库存盘点单更新任务
        if getattr(sched_cfg, "sync_inventory_orders", None) and sched_cfg.sync_inventory_orders.enabled:
            inv_order_trigger = CronTrigger.from_crontab(sched_cfg.sync_inventory_orders.cron)
            scheduler.add_job(scheduled_inventory_orders_job, inv_order_trigger, id="inventory_orders_sync_job", name="定时马帮库存盘点单同步")
        else:
            logger.info("Job 'inventory_orders_sync_job' is disabled individually.")

        # 6. 马帮退货单更新任务
        if getattr(sched_cfg, "sync_return_orders", None) and sched_cfg.sync_return_orders.enabled:
            return_order_trigger = CronTrigger.from_crontab(sched_cfg.sync_return_orders.cron)
            scheduler.add_job(scheduled_return_orders_sync_job, return_order_trigger, id="return_orders_sync_job", name="定时马帮退货单同步")
        else:
            logger.info("Job 'return_orders_sync_job' is disabled individually.")

        # 7. 元仓退货单更新任务
        if getattr(sched_cfg, "sync_yuancang_return_orders", None) and sched_cfg.sync_yuancang_return_orders.enabled:
            yc_return_order_trigger = CronTrigger.from_crontab(sched_cfg.sync_yuancang_return_orders.cron)
            scheduler.add_job(scheduled_yuancang_return_orders_sync_job, yc_return_order_trigger, id="yuancang_return_orders_sync_job", name="定时元仓退货单同步")
        else:
            logger.info("Job 'yuancang_return_orders_sync_job' is disabled individually.")

        if settings.locad.enabled and sched_cfg.sync_locad_return_orders.enabled:
            scheduler.add_job(
                scheduled_locad_return_orders_sync_job,
                CronTrigger.from_crontab(sched_cfg.sync_locad_return_orders.cron, timezone="Asia/Shanghai"),
                id="locad_return_orders_sync_job", name="Locad退货单增量同步", max_instances=1, coalesce=True,
            )

        # 7.5 中通亚太退货单Excel目录扫描自动导入任务
        if getattr(sched_cfg, "sync_zto_return_orders", None) and sched_cfg.sync_zto_return_orders.enabled:
            zto_return_order_trigger = CronTrigger.from_crontab(sched_cfg.sync_zto_return_orders.cron)
            scheduler.add_job(scheduled_zto_return_orders_import_job, zto_return_order_trigger, id="zto_return_orders_import_job", name="定时中通亚太退货单Excel自动导入")
        else:
            logger.info("Job 'zto_return_orders_import_job' is disabled individually.")

        # 8. 元仓推广赠品退货补偿马帮任务
        if getattr(sched_cfg, "compensate_promo_return_orders", None) and sched_cfg.compensate_promo_return_orders.enabled:
            comp_promo_trigger = CronTrigger.from_crontab(sched_cfg.compensate_promo_return_orders.cron)
            scheduler.add_job(scheduled_compensate_promo_return_orders_job, comp_promo_trigger, id="compensate_promo_return_orders_job", name="定时推广赠品退货补偿马帮")
        else:
            logger.info("Job 'compensate_promo_return_orders_job' is disabled individually.")

        # 8.2 退货补偿规则引擎定时任务(按海外仓良品数量对齐推单)
        if getattr(sched_cfg, "compensate_rules_return_orders", None) and sched_cfg.compensate_rules_return_orders.enabled:
            comp_rules_trigger = CronTrigger.from_crontab(sched_cfg.compensate_rules_return_orders.cron)
            scheduler.add_job(scheduled_compensate_rules_return_orders_job, comp_rules_trigger, id="compensate_rules_return_orders_job", name="定时退货补偿规则引擎巡检")
        else:
            logger.info("Job 'compensate_rules_return_orders_job' is disabled individually.")

        # 8.3 退货单验货确认入库规则巡检任务
        if getattr(sched_cfg, "inspection_rules_return_orders", None) and sched_cfg.inspection_rules_return_orders.enabled:
            insp_rules_trigger = CronTrigger.from_crontab(sched_cfg.inspection_rules_return_orders.cron)
            scheduler.add_job(scheduled_inspection_rules_return_orders_job, insp_rules_trigger, id="inspection_rules_return_orders_job", name="定时退货验货确认入库规则巡检")
        else:
            logger.info("Job 'inspection_rules_return_orders_job' is disabled individually.")

        # 9. 马帮销售订单更新任务
        if getattr(sched_cfg, "sync_mabang_orders", None) and sched_cfg.sync_mabang_orders.enabled:
            mabang_order_trigger = CronTrigger.from_crontab(sched_cfg.sync_mabang_orders.cron)
            scheduler.add_job(scheduled_mabang_orders_sync_job, mabang_order_trigger, id="mabang_orders_sync_job", name="定时马帮销售订单同步")
        else:
            logger.info("Job 'mabang_orders_sync_job' is disabled individually.")

        # 9.5 马帮FBA货件同步任务
        if getattr(sched_cfg, "sync_mabang_fba_shipments", None) and sched_cfg.sync_mabang_fba_shipments.enabled:
            mabang_fba_trigger = CronTrigger.from_crontab(sched_cfg.sync_mabang_fba_shipments.cron)
            scheduler.add_job(scheduled_mabang_fba_shipments_sync_job, mabang_fba_trigger, id="mabang_fba_shipments_sync_job", name="定时马帮FBA货件同步")
        else:
            logger.info("Job 'mabang_fba_shipments_sync_job' is disabled individually.")

        # 9.6 马帮商品出入库流水同步任务
        if getattr(sched_cfg, "sync_mabang_storage_logs", None) and sched_cfg.sync_mabang_storage_logs.enabled:
            mabang_storage_log_trigger = CronTrigger.from_crontab(sched_cfg.sync_mabang_storage_logs.cron)
            scheduler.add_job(scheduled_mabang_storage_logs_sync_job, mabang_storage_log_trigger, id="mabang_storage_logs_sync_job", name="定时马帮商品出入库流水同步")
        else:
            logger.info("Job 'mabang_storage_logs_sync_job' is disabled individually.")

        # 9.7 元仓库存动态记录流水同步任务
        if getattr(sched_cfg, "sync_yuancang_stock_logs", None) and sched_cfg.sync_yuancang_stock_logs.enabled:
            yc_stock_log_trigger = CronTrigger.from_crontab(sched_cfg.sync_yuancang_stock_logs.cron)
            scheduler.add_job(scheduled_yuancang_stock_logs_sync_job, yc_stock_log_trigger, id="yuancang_stock_logs_sync_job", name="定时元仓库存动态记录同步")
        else:
            logger.info("Job 'yuancang_stock_logs_sync_job' is disabled individually.")

        # 9.8 马帮亚马逊配送货件报告增量同步任务
        if getattr(sched_cfg, "sync_mabang_fulfilled_shipments", None) and sched_cfg.sync_mabang_fulfilled_shipments.enabled:
            mabang_shipment_trigger = CronTrigger.from_crontab(sched_cfg.sync_mabang_fulfilled_shipments.cron)
            scheduler.add_job(scheduled_mabang_fulfilled_shipments_sync_job, mabang_shipment_trigger, id="mabang_fulfilled_shipments_sync_job", name="定时马帮亚马逊配送货件报告同步")
        else:
            logger.info("Job 'mabang_fulfilled_shipments_sync_job' is disabled individually.")

        # 9.9 退货验货入库与马帮出入库流水差异核对排查任务
        if getattr(sched_cfg, "audit_return_inspection_storage", None) and sched_cfg.audit_return_inspection_storage.enabled:
            audit_insp_trigger = CronTrigger.from_crontab(sched_cfg.audit_return_inspection_storage.cron)
            scheduler.add_job(scheduled_return_inspection_storage_audit_job, audit_insp_trigger, id="return_inspection_storage_audit_job", name="定时退货验货与流水差异排查")
        else:
            logger.info("Job 'return_inspection_storage_audit_job' is disabled individually.")

        # 9.10 马帮退货单与流水对账(良次仓)任务
        if getattr(sched_cfg, "audit_mabang_return_storage", None) and sched_cfg.audit_mabang_return_storage.enabled:
            audit_storage_trigger = CronTrigger.from_crontab(sched_cfg.audit_mabang_return_storage.cron)
            scheduler.add_job(scheduled_mabang_return_storage_audit_job, audit_storage_trigger, id="mabang_return_storage_audit_job", name="定时退货单与流水对账(良次仓)")
        else:
            logger.info("Job 'mabang_return_storage_audit_job' is disabled individually.")

        # 10. 差异核对任务
        if sched_cfg.reconcile.enabled:
            reconcile_trigger = CronTrigger.from_crontab(sched_cfg.reconcile.cron)
            scheduler.add_job(scheduled_reconcile_job, reconcile_trigger, id="inventory_reconcile_job", name="定时差异计算与核对")
        else:
            logger.info("Job 'inventory_reconcile_job' is disabled individually.")

        logger.info("Scheduler jobs successfully reloaded with individual job switches.")
    except Exception as e:
        logger.error(f"Failed to reload scheduler jobs: {e}")

def get_scheduler_status():
    """获取所有任务的运行状态、独立配置与下次触发时间"""
    active_jobs = {job.id: job for job in scheduler.get_jobs()}
    sched_cfg = settings.scheduler

    # 定义系统内管理的全部任务定义元数据
    all_job_definitions = [
        {
            "id": "inventory_sync_job",
            "name": "定时库存拉取与同步",
            "key": "sync_inventory",
            "config": sched_cfg.sync_inventory.model_dump(),
            "description": "定时拉取马帮及各三方海外仓的最新库存快照数据"
        },
        {
            "id": "sku_master_sync_job",
            "name": "定时马帮SKU主档同步",
            "key": "sync_sku_master",
            "config": sched_cfg.sync_sku_master.model_dump(),
            "description": "定时同步马帮商品主SKU、品名、尺寸重量、属性等主档数据"
        },
        {
            "id": "target_product_sync_job",
            "name": "定时海外仓商品主档同步",
            "key": "sync_target_product",
            "config": sched_cfg.sync_target_product.model_dump() if getattr(sched_cfg, "sync_target_product", None) else {"enabled": True, "cron": "0 2 * * *"},
            "description": "定时从元仓等下游海外仓API拉取最新商品主档(长宽高重、主仓、成本价、状态及原始JSON)"
        },
        {
            "id": "warehouse_master_sync_job",
            "name": "定时马帮仓库主档同步",
            "key": "sync_warehouse_master",
            "config": sched_cfg.sync_warehouse_master.model_dump() if getattr(sched_cfg, "sync_warehouse_master", None) else {"enabled": True, "cron": "0 3 * * *"},
            "description": "定时从马帮ERP系统API接口同步仓库主档数据(仓库编码、自建/三方仓类型、地址及状态)"
        },
        {
            "id": "inventory_orders_sync_job",
            "name": "定时马帮库存盘点单同步",
            "key": "sync_inventory_orders",
            "config": sched_cfg.sync_inventory_orders.model_dump() if getattr(sched_cfg, "sync_inventory_orders", None) else {"enabled": True, "cron": "0 4 * * *"},
            "description": "定时从马帮ERP调用get-inventory-list-v2接口增量下载近25天最新盘点单与SKU差异明细"
        },
        {
            "id": "return_orders_sync_job",
            "name": "定时马帮退货单同步",
            "key": "sync_return_orders",
            "config": sched_cfg.sync_return_orders.model_dump() if getattr(sched_cfg, "sync_return_orders", None) else {"enabled": True, "cron": "0 5 * * *"},
            "description": "定时从马帮ERP调用order-get-return-order-list接口下载退货订单与明细数据"
        },
        {
            "id": "yuancang_return_orders_sync_job",
            "name": "定时元仓退货单同步",
            "key": "sync_yuancang_return_orders",
            "config": sched_cfg.sync_yuancang_return_orders.model_dump() if getattr(sched_cfg, "sync_yuancang_return_orders", None) else {"enabled": True, "cron": "0 6 * * *"},
            "description": "定时从元仓API接口(/api/openPlatform/return/list)增量同步退货单、申请明细与验货入库明细"
        },
        {
            "id": "locad_return_orders_sync_job",
            "name": "Locad退货单增量同步",
            "key": "sync_locad_return_orders",
            "config": sched_cfg.sync_locad_return_orders.model_dump(),
            "description": "创建时间水位线、分片重叠下载，并轮询刷新历史退货详情",
        },
        {
            "id": "zto_return_orders_import_job",
            "name": "定时中通亚太退货单Excel自动导入",
            "key": "sync_zto_return_orders",
            "config": sched_cfg.sync_zto_return_orders.model_dump() if getattr(sched_cfg, "sync_zto_return_orders", None) else {"enabled": True, "cron": "*/15 * * * *"},
            "description": "定时扫描本地监控目录下新增或变更的中通亚太《销售退仓单》Excel文件，按退仓单号幂等覆盖更新入库并自动补全马帮店铺信息"
        },
        {
            "id": "compensate_promo_return_orders_job",
            "name": "定时推广赠品退货补偿马帮",
            "key": "compensate_promo_return_orders",
            "config": sched_cfg.compensate_promo_return_orders.model_dump() if getattr(sched_cfg, "compensate_promo_return_orders", None) else {"enabled": True, "cron": "30 6 * * *"},
            "description": "定时扫描已富化且属于推广赠品出库的元仓退货单，向马帮ERP补偿创建退货单"
        },
        {
            "id": "compensate_rules_return_orders_job",
            "name": "定时退货补偿规则引擎巡检",
            "key": "compensate_rules_return_orders",
            "config": sched_cfg.compensate_rules_return_orders.model_dump() if getattr(sched_cfg, "compensate_rules_return_orders", None) else {"enabled": True, "cron": "0 7 * * *"},
            "description": "定时反向巡检海外仓已完成验货入库单，按良品数量对齐马帮已发货/非退货/CANCELLED/已预报订单自动创建马帮退货单(业务类型: CREATE_RETURN)"
        },
        {
            "id": "inspection_rules_return_orders_job",
            "name": "定时退货验货确认入库巡检",
            "key": "inspection_rules_return_orders",
            "config": sched_cfg.inspection_rules_return_orders.model_dump() if getattr(sched_cfg, "inspection_rules_return_orders", None) else {"enabled": True, "cron": "30 7 * * *"},
            "description": "定时轮询规则中心中类型为【确认入库 (INSPECTION_WAREHOUSE)】的规则，提取海外仓良品数自动调用马帮验货入库接口确认入库"
        },
        {
            "id": "mabang_orders_sync_job",
            "name": "定时马帮销售订单同步",
            "key": "sync_mabang_orders",
            "config": sched_cfg.sync_mabang_orders.model_dump() if getattr(sched_cfg, "sync_mabang_orders", None) else {"enabled": True, "cron": "0 */4 * * *"},
            "description": "基于时间高水位线(Watermark)与10分钟防漏单重叠缓冲，调用order-get-order-list-new接口增量下载销售订单与商品明细"
        },
        {
            "id": "mabang_fba_shipments_sync_job",
            "name": "定时马帮FBA货件同步",
            "key": "sync_mabang_fba_shipments",
            "config": sched_cfg.sync_mabang_fba_shipments.model_dump() if getattr(sched_cfg, "sync_mabang_fba_shipments", None) else {"enabled": True, "cron": "15 */4 * * *"},
            "description": "定时调用马帮hwc-shippbatch-get-shipment-list接口下载FBA货件/调拨发货列表、商品明细、装箱信息与原始JSON"
        },
        {
            "id": "mabang_storage_logs_sync_job",
            "name": "定时马帮商品出入库流水同步",
            "key": "sync_mabang_storage_logs",
            "config": sched_cfg.sync_mabang_storage_logs.model_dump() if getattr(sched_cfg, "sync_mabang_storage_logs", None) else {"enabled": True, "cron": "30 */2 * * *"},
            "description": "基于时间高水位线(Watermark)与30分钟防漏单重叠缓冲，调用warehouse-get-storage-log-data接口增量下载出入库流水与原始JSON"
        },
        {
            "id": "yuancang_stock_logs_sync_job",
            "name": "定时元仓库存动态记录同步",
            "key": "sync_yuancang_stock_logs",
            "config": sched_cfg.sync_yuancang_stock_logs.model_dump() if getattr(sched_cfg, "sync_yuancang_stock_logs", None) else {"enabled": True, "cron": "45 */2 * * *"},
            "description": "基于时间高水位线(Watermark)与30分钟防漏单重叠缓冲，调用元仓海外仓/api/openPlatform/stock/logs接口增量下载库存动态变动记录流水与原始JSON"
        },
        {
            "id": "mabang_fulfilled_shipments_sync_job",
            "name": "定时马帮亚马逊配送货件报告同步",
            "key": "sync_mabang_fulfilled_shipments",
            "config": sched_cfg.sync_mabang_fulfilled_shipments.model_dump() if getattr(sched_cfg, "sync_mabang_fulfilled_shipments", None) else {"enabled": True, "cron": "30 */2 * * *"},
            "description": "基于时间高水位线(Watermark)与10分钟安全重叠缓冲，调用hwc-fulfilled-shipments-report-list接口增量下载配送货件记录与原始报文"
        },
        {
            "id": "return_inspection_storage_audit_job",
            "name": "定时退货验货与流水差异排查",
            "key": "audit_return_inspection_storage",
            "config": sched_cfg.audit_return_inspection_storage.model_dump() if getattr(sched_cfg, "audit_return_inspection_storage", None) else {"enabled": True, "cron": "0 8 * * *"},
            "description": "定时自动比对海外仓退货验货期望入库良/次品数与马帮出入库流水，精准发现多入库、良次品仓错位及漏入异常"
        },
        {
            "id": "mabang_return_storage_audit_job",
            "name": "定时退货单与流水对账(良次仓)",
            "key": "audit_mabang_return_storage",
            "config": sched_cfg.audit_mabang_return_storage.model_dump() if getattr(sched_cfg, "audit_mabang_return_storage", None) else {"enabled": True, "cron": "0 9 * * *"},
            "description": "定时自动核对马帮退货订单收货标识与商品出入库流水(良品/不良品仓维度)，精准识别未收已入库、流水多入、良次品仓错位及少入等差异"
        },
        {
            "id": "inventory_reconcile_job",
            "name": "定时差异计算与核对",
            "key": "reconcile",
            "config": sched_cfg.reconcile.model_dump(),
            "description": "根据仓库与SKU映射关系，自动比对马帮与海外仓库存差异"
        }
    ]

    jobs_info = []
    for defn in all_job_definitions:
        job_id = defn["id"]
        job = active_jobs.get(job_id)
        is_active = job is not None and sched_cfg.enable_scheduler and defn["config"].get("enabled", True)
        next_run_val = getattr(job, "next_run_time", None) if job else None
        next_run = next_run_val.strftime("%Y-%m-%d %H:%M:%S") if next_run_val else "已停用/等待中"
        
        jobs_info.append({
            "id": job_id,
            "key": defn["key"],
            "name": defn["name"],
            "description": defn["description"],
            "cron": defn["config"].get("cron", ""),
            "enabled": defn["config"].get("enabled", True),
            "config": defn["config"],
            "status": "RUNNING" if is_active else "STOPPED",
            "next_run_time": next_run,
            "trigger": str(job.trigger) if job else "N/A"
        })

    return {
        "running": scheduler.running,
        "enable_scheduler": sched_cfg.enable_scheduler,
        "jobs": jobs_info
    }
