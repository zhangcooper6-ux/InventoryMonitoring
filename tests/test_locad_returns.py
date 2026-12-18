import csv
import io
import asyncio
import unittest
import json
from datetime import datetime, timedelta
from unittest.mock import Mock, patch

from fastapi import HTTPException
from pydantic import ValidationError
from sqlalchemy import BigInteger, create_engine
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session
from sqlalchemy.pool import StaticPool

from adapters.locad_adapter import LocadAdapter, LocadAPIError
from api.locad_return_routes import (filtered_orders, list_orders, order_details, export_orders,
    save_watermark, reset_watermark, sync_orders, create_download, get_download, get_latest_download, WatermarkRequest, SyncRequest)
from config.settings import LocadConfig, settings
from models.entities import LocadReturnOrder as Order, LocadReturnOrderItem as Item, LocadReturnDownload, SystemConfig
from services.locad_return_service import LocadReturnService, LocadSyncBusy
from services.locad_return_download import run_download, mark_interrupted


@compiles(BigInteger, "sqlite")
def sqlite_bigint(type_, compiler, **kwargs):
    return "INTEGER"


NOW = datetime(2026, 11, 13, 12)


def detail(order_id=1, status="PENDING", warehouse="2740", created="2026-11-12T08:30:00+00:00"):
    return {
        "id": order_id, "created_datetime": created, "updated_datetime": "2026-11-13T03:00:00Z",
        "original_order_number": f"ORD-{order_id}", "original_order_number_id": 123,
        "marketplace_return_order": {
            "marketplace_return_order_number": f"RET-{order_id}",
            "marketplace": {"connection_name": "Usmile", "marketplace_type": "SHOPEE", "country_code": "ID"},
            "marketplace_statuses": "Return", "mapped_marketplace_statuses": "PENDING", "tracking_numbers": "TRACK-1",
            "order_items": [{"id": 77, "sku": "CAT-1", "type_of_sku": "catalogue", "return_quantity": "2.0000", "mapped_return_reason_code": "DAMAGED"}],
        },
        "warehouse_return_order": {"warehouse": {"id": int(warehouse), "name": "Bekasi"}, "status": status,
            "wms_order_number": f"WMS-{order_id}", "total_expected_quantity": 2, "total_quantity": 1,
            "order_items": [{"id": 77, "sku": "INV-1", "type_of_sku": "inventory", "purchased_quantity": 2, "received_quantity": 1, "cost_price": "0", "cost_price_currency": "IDR"}]},
    }


class ReturnAdapterTests(unittest.TestCase):
    def adapter(self, responses):
        adapter = LocadAdapter(LocadConfig(page_size=1))
        adapter._get = Mock(side_effect=responses)
        return adapter

    def test_complete_pagination_and_warehouse_workaround(self):
        adapter = self.adapter([{"results": [{"id": 1}], "count": 2, "next": "https://elsewhere/?offset=1"},
                                {"results": [{"id": 2}], "count": 2, "next": None}])
        self.assertEqual([[{"id": 1}], [{"id": 2}]], list(adapter.iter_return_orders("start", "end")))
        params = adapter._get.call_args_list[0].args[1]
        self.assertNotIn("warehouse", params)
        self.assertEqual("created_datetime,id", params["ordering"])
        self.assertEqual(1, adapter._get.call_args_list[1].args[1]["offset"])

    def test_partial_duplicate_and_overflow_are_failures(self):
        cases = [
            [{"results": [], "count": 1, "next": None}],
            [{"results": [{"id": 1}], "count": 2, "next": "?offset=1"}, {"results": [{"id": 1}], "next": None}],
            [{"results": [{"id": 1}], "next": "?offset=99"}],
        ]
        for responses in cases:
            with self.subTest(responses=responses), self.assertRaises(LocadAPIError):
                list(self.adapter(responses).iter_return_orders(None, None))
        with self.assertRaises(LocadAPIError):
            list(self.adapter([{"results": [{"id": 1}], "next": "?offset=1"}]).iter_return_orders(None, None, max_pages=1))

    def test_detail_requires_matching_id(self):
        with self.assertRaises(LocadAPIError):
            self.adapter([{"id": 2}]).get_return_order(1)


class ReturnServiceTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
        for model in (Order, Item, SystemConfig, LocadReturnDownload):
            model.__table__.create(self.engine)
        self.db = Session(self.engine, autoflush=False)
        self.adapter = Mock()
        self.service = LocadReturnService(self.db, self.adapter)
        self.clock = patch("services.locad_return_service.now_local", return_value=NOW)
        self.clock.start()

    def tearDown(self):
        self.clock.stop()
        self.db.close()
        self.engine.dispose()

    def config(self, start="2026-11-11 12:00:00"):
        self.service.set_config("initial_base_time", start)
        self.db.commit()

    def test_timezone_and_separate_idempotent_lines(self):
        self.service.save_detail(detail())
        self.db.commit()
        self.service.save_detail(detail(status="COMPLETED"))
        self.db.commit()
        order = self.db.query(Order).one()
        self.assertEqual(datetime(2026, 11, 12, 16, 30), order.created_datetime)
        self.assertEqual(datetime(2026, 11, 13, 11), order.updated_datetime)
        self.assertEqual("COMPLETED", order.warehouse_status)
        self.assertEqual(2, self.db.query(Item).count())
        self.assertEqual({"MARKETPLACE", "WAREHOUSE"}, {r.detail_kind for r in self.db.query(Item)})
        self.assertEqual(0, self.db.query(Item).filter(Item.detail_kind == "WAREHOUSE").one().cost_price)

    def test_whitelist_and_unassigned_later_assignment(self):
        self.assertFalse(self.service.save_detail(detail(1, warehouse="999")))
        raw = detail(2)
        raw["warehouse_return_order"] = None
        self.assertTrue(self.service.save_detail(raw))
        self.db.commit()
        self.assertEqual("", self.db.query(Order).one().warehouse_id)
        self.assertTrue(self.service.save_detail(detail(2)))
        self.db.commit()
        self.assertEqual(1, self.db.query(Order).count())
        self.assertEqual("2740", self.db.query(Order).one().warehouse_id)

    def test_partial_page_failure_keeps_checkpoint_and_retries_idempotently(self):
        self.config("2026-11-12 12:00:00")
        raw = detail()
        def broken(*args, **kwargs):
            yield [raw]
            raise LocadAPIError("second page failed")
        self.adapter.iter_return_orders.side_effect = broken
        self.adapter.get_return_order.return_value = raw
        failed = self.service.sync()
        self.assertFalse(failed["success"])
        self.assertEqual("", self.service.get_config("sync_watermark"))
        self.assertEqual(1, self.db.query(Order).count())
        self.adapter.iter_return_orders.side_effect = lambda *a, **k: iter([[raw]])
        result = self.service.sync()
        self.assertTrue(result["success"])
        self.assertEqual("2026-11-13 12:00:00", self.service.get_config("sync_watermark"))
        self.assertEqual(1, self.db.query(Order).count())
        self.assertEqual(2, self.db.query(Item).count())

    def test_second_slice_failure_advances_only_first_slice(self):
        self.config()
        self.service.download_window = Mock(side_effect=[{"fetched": 0, "saved": 0, "skipped": 0}, LocadAPIError("failed")])
        result = self.service.sync()
        self.assertFalse(result["success"])
        self.assertEqual(1, result["slices_executed"])
        self.assertEqual("2026-11-12 12:00:00", result["watermark_end"])
        self.assertEqual(datetime(2026, 11, 11, 11, 50), self.service.download_window.call_args_list[0].args[0])

    def test_initial_base_pinned_before_network_failure(self):
        self.adapter.iter_return_orders.side_effect = LocadAPIError("network")
        self.service.sync()
        self.assertEqual("2026-11-06 12:00:00", self.service.get_config("initial_base_time"))
        self.assertEqual("", self.service.get_config("sync_watermark"))

    def test_history_and_selected_do_not_change_incremental_checkpoint(self):
        self.config()
        self.service.set_config("sync_watermark", "2026-11-13 10:00:00")
        self.db.commit()
        self.adapter.iter_return_orders.side_effect = lambda *a, **k: iter([[]])
        history = self.service.sync("2026-11-01 00:00:00", "2026-11-02 00:00:00", advance=False)
        self.assertTrue(history["success"])
        self.assertTrue(self.service.sync_selected(["RET-1"])["success"])
        self.assertEqual("2026-11-13 10:00:00", self.service.get_config("sync_watermark"))
        self.assertEqual("RET-1", self.adapter.iter_return_orders.call_args.kwargs["search"])

    def test_selected_numeric_id_fetches_detail_directly(self):
        self.adapter.get_return_order.return_value = detail(123)
        result = self.service.sync_selected(["123"])
        self.assertEqual(1, result["total_orders_saved"])
        self.adapter.iter_return_orders.assert_not_called()
        self.adapter.get_return_order.assert_called_once_with(123)

    def test_numeric_order_number_falls_back_only_on_404(self):
        self.adapter.get_return_order.side_effect = LocadAPIError("not found", status_code=404)
        self.adapter.iter_return_orders.side_effect = lambda *a, **k: iter([[]])
        self.assertTrue(self.service.sync_selected(["123"])["success"])
        self.assertEqual("123", self.adapter.iter_return_orders.call_args.kwargs["search"])
        self.adapter.iter_return_orders.reset_mock()
        self.adapter.get_return_order.side_effect = LocadAPIError("server error", status_code=500)
        self.assertFalse(self.service.sync_selected(["123"])["success"])
        self.adapter.iter_return_orders.assert_not_called()

    def test_out_of_scope_reassignment_removes_only_its_mirror(self):
        for order_id in (1, 2):
            self.service.save_detail(detail(order_id))
        self.db.commit()
        self.assertFalse(self.service.save_detail(detail(1, warehouse="999")))
        self.db.commit()
        self.assertEqual([2], [row.locad_id for row in self.db.query(Order)])
        self.assertEqual(2, self.db.query(Item).count())

    def test_slicing_cap_reports_real_progress(self):
        self.config()
        self.adapter.iter_return_orders.side_effect = lambda *a, **k: iter([[]])
        result = self.service.sync(max_slices=1)
        self.assertTrue(result["has_more"])
        self.assertEqual("2026-11-12 12:00:00", result["completed_through"])

    def test_out_of_window_and_incomplete_detail_do_not_advance(self):
        self.config("2026-11-12 12:00:00")
        self.adapter.iter_return_orders.side_effect = lambda *a, **k: iter([[detail(created="2026-01-01T00:00:00Z")]])
        self.assertFalse(self.service.sync()["success"])
        self.assertEqual("", self.service.get_config("sync_watermark"))
        raw = detail()
        del raw["warehouse_return_order"]["order_items"]
        with self.assertRaises(LocadAPIError):
            self.service.save_detail(raw)

    def test_old_completed_and_open_orders_refresh_and_failure_rotates(self):
        for order_id, status in ((1, "PENDING"), (2, "COMPLETED"), (3, "PENDING")):
            self.service.save_detail(detail(order_id, status))
        self.db.commit()
        self.adapter.get_return_order.side_effect = [LocadAPIError("unavailable"), detail(2, "COMPLETED")]
        result = self.service.refresh_existing(limit=1)
        self.assertEqual([1], result["refresh_failed_ids"])
        self.assertEqual(1, result["refreshed"])
        self.assertIn("unavailable", self.db.query(Order).filter(Order.locad_id == 1).one().refresh_error)
        self.assertEqual(2, self.adapter.get_return_order.call_count)

    def test_account_config_isolation_and_lock(self):
        self.config()
        self.assertLessEqual(len(self.service._key("safety_buffer_seconds")), 64)
        self.assertNotEqual(self.service._key("sync_watermark"), "yuancang_return_orders_sync_watermark")
        other = LocadReturnService(self.db, self.adapter)
        other.cfg = settings.locad.model_copy(update={"brand_id": 999})
        self.assertEqual("", other.get_config("initial_base_time"))
        with self.service.sync_lock(), self.assertRaises(LocadSyncBusy):
            other.sync()

    def test_mysql_release_failure_still_releases_process_lock(self):
        db = Mock()
        db.get_bind.return_value.dialect.name = 'mysql'
        connection = db.get_bind.return_value.connect.return_value
        connection.execute.side_effect = [Mock(scalar=Mock(return_value=1)), RuntimeError('connection lost')]
        service = LocadReturnService(db, self.adapter)
        with service.sync_lock():
            pass
        connection.invalidate.assert_called_once()
        connection.close.assert_called_once()
        self.assertFalse(service._lock.locked())

    def test_progress_reports_processed_and_committed_counts_separately(self):
        updates = []
        self.service.progress = updates.append
        self.config("2026-11-12 12:00:00")
        def pages(*args, **kwargs):
            kwargs['on_page']({'window_total': 2, 'page_number': 1, 'page_offset': 0})
            yield [detail(1), detail(2)]
        self.adapter.iter_return_orders.side_effect = pages
        self.adapter.get_return_order.side_effect = lambda order_id: detail(order_id)
        result = self.service.sync("2026-11-12 12:00:00", "2026-11-13 12:00:00", advance=False)
        self.assertTrue(result['success'])
        self.assertTrue(any(p.get('orders_fetched') == 1 and p.get('orders_saved', 0) == 0 for p in updates))
        self.assertTrue(any(p.get('window_total') == 2 and p.get('window_processed') == 2 for p in updates))
        self.assertEqual(2, updates[-1]['orders_saved'])
        self.assertEqual(1, updates[-1]['slices_completed'])
        self.assertEqual(0, updates[-1]['window_processed'])

    def test_failed_page_reports_fetched_but_does_not_report_rollback_as_saved(self):
        self.service.progress = Mock()
        self.adapter.iter_return_orders.side_effect = lambda *a, **k: iter([[detail(1), detail(2)]])
        self.adapter.get_return_order.side_effect = [detail(1), LocadAPIError('detail failed')]
        result = self.service.sync('2026-11-12 12:00:00', '2026-11-13 12:00:00', advance=False)
        self.assertFalse(result['success'])
        self.assertEqual(1, result['total_orders_fetched'])
        self.assertEqual(0, result['total_orders_saved'])
        self.assertEqual(0, self.db.query(Order).count())


class ReturnApiTests(unittest.TestCase):
    def setUp(self):
        ReturnServiceTests.setUp(self)
        self.service.save_detail(detail())
        self.db.commit()

    def tearDown(self):
        ReturnServiceTests.tearDown(self)

    def test_list_filters_scope_detail_and_export(self):
        self.assertEqual(1, list_orders(1, 50, filtered_orders(sku='INV-1', db=self.db))["total"])
        self.assertEqual(0, list_orders(1, 50, filtered_orders(sku='missing', db=self.db))["total"])
        self.assertEqual(1, list_orders(1, 50, filtered_orders(keyword='RET-1,RET-2', db=self.db))["total"])
        data = order_details(1, self.db)
        self.assertEqual(1, len(data['marketplace_items']))
        self.assertEqual(1, len(data['warehouse_items']))
        async def consume(response):
            return ''.join([part async for part in response.body_iterator])
        with patch('api.locad_return_routes.SessionLocal', return_value=Session(self.engine)):
            export = export_orders(True, filtered_orders(db=self.db))
            output = asyncio.run(consume(export))
        rows = list(csv.reader(io.StringIO(output.lstrip('\ufeff'))))
        self.assertEqual(3, len(rows))
        self.assertEqual(len(rows[0]), len(rows[1]))
        with patch.object(settings.locad, 'brand_id', 999):
            self.assertEqual(0, list_orders(1, 50, filtered_orders(db=self.db))['total'])
            with self.assertRaises(HTTPException) as error:
                order_details(1, self.db)
            self.assertEqual(404, error.exception.status_code)

    def test_bulk_keyword_accepts_mixed_fields_separators_and_duplicates(self):
        for order_id in range(2, 8):
            self.service.save_detail(detail(order_id))
        self.db.flush()
        row = self.db.query(Order).filter(Order.locad_id == 7).one()
        row.original_order_number = 'ORD-2-SUFFIX'
        row.marketplace_return_number = 'RET-3-SUFFIX'
        row.wms_order_number = 'WMS-4-SUFFIX'
        row.wms_order_id = 'WMS-ID-5-SUFFIX'
        row.tracking_numbers = 'TRACK-6-SUFFIX'
        self.db.query(Order).filter(Order.locad_id == 5).one().wms_order_id = 'WMS-ID-5'
        self.db.query(Order).filter(Order.locad_id == 6).one().tracking_numbers = 'TRACK-6'
        self.db.commit()
        keyword = '1\r\nORD-2，RET-3;WMS-4；WMS-ID-5\tTRACK-6 1,ORD-2;'
        query = filtered_orders(keyword=keyword, db=self.db)
        first = list_orders(1, 2, query)
        self.assertEqual(6, first['total'])
        self.assertEqual(12, first['expected_quantity'])
        self.assertEqual(6, first['received_quantity'])
        ids = [row['locad_id'] for page in range(1, 4) for row in list_orders(page, 2, query)['items']]
        self.assertEqual([6, 5, 4, 3, 2, 1], ids)
        for by_detail in (False, True):
            async def consume(response):
                return ''.join([part async for part in response.body_iterator])
            with patch('api.locad_return_routes.SessionLocal', return_value=Session(self.engine)):
                output = asyncio.run(consume(export_orders(by_detail, query)))
            rows = list(csv.DictReader(io.StringIO(output.lstrip('\ufeff'))))
            self.assertEqual(12 if by_detail else 6, len(rows))
            self.assertEqual({str(n) for n in range(1, 7)}, {row['Locad ID'] for row in rows})
        with patch.object(settings.locad, 'brand_id', 999):
            self.assertEqual(0, filtered_orders(keyword=keyword, db=self.db).count())

    def test_bulk_keyword_intersects_other_filters(self):
        self.service.save_detail(detail(2, status='COMPLETED'))
        self.service.save_detail(detail(3))
        self.db.commit()
        rows = list_orders(1, 20, filtered_orders(keyword='RET-1\nRET-2\nRET-3', status='COMPLETED', warehouse='2740', sku='INV-1', marketplace='Usmile', db=self.db))
        self.assertEqual([2], [row['locad_id'] for row in rows['items']])
        self.assertEqual(0, filtered_orders(keyword='RET-1\nRET-2', warehouse='UNASSIGNED', db=self.db).count())

    def test_bulk_keyword_limits_unique_terms_and_handles_separators_only(self):
        keyword = '\n'.join(['RET-1'] * 500 + [f'NO-SUCH-{i}' for i in range(199)])
        self.assertEqual(1, filtered_orders(keyword=keyword, db=self.db).count())
        with self.assertRaises(HTTPException) as error:
            filtered_orders(keyword=keyword + '\nONE-MORE', db=self.db)
        self.assertEqual(400, error.exception.status_code)
        self.assertEqual(1, filtered_orders(keyword='\r\n，,；; \t', db=self.db).count())

    def test_single_keyword_keeps_substring_search_and_large_ids_do_not_overflow(self):
        self.assertEqual(1, filtered_orders(keyword='RET-', db=self.db).count())
        self.assertEqual(1, filtered_orders(keyword='RET-1\nRET-1', db=self.db).count())
        self.assertEqual(0, filtered_orders(keyword='RET-,NO-SUCH', db=self.db).count())
        self.assertEqual(0, filtered_orders(keyword='9223372036854775808,999999999999999999999999999', db=self.db).count())
        self.assertEqual(0, filtered_orders(keyword='²', db=self.db).count())

    def test_watermark_validation_save_and_reset(self):
        with self.assertRaises(ValidationError):
            WatermarkRequest(safety_buffer_seconds=-1)
        with self.assertRaises(HTTPException):
            save_watermark(WatermarkRequest(initial_base_time='invalid'), self.db)
        result = save_watermark(WatermarkRequest(initial_base_time='2026-11-01T00:00:00', max_chunk_hours=12), self.db)
        self.assertEqual('', result['current_watermark'])
        self.assertEqual('2026-11-01 00:00:00', reset_watermark(True, self.db)['current_watermark'])
        with self.service.sync_lock():
            with self.assertRaises(HTTPException) as error:
                save_watermark(WatermarkRequest(), self.db)
            self.assertEqual(409, error.exception.status_code)

    def test_invalid_time_ranges_and_sync_input(self):
        with self.assertRaises(HTTPException):
            filtered_orders(start_time='invalid', db=self.db)
        with patch.object(settings.locad, 'enabled', True):
            for payload in (SyncRequest(mode='history'), SyncRequest(mode='orders', orders='')):
                with self.assertRaises(HTTPException):
                    sync_orders(payload, self.db)


class ReturnSchedulerTests(unittest.TestCase):
    def test_registration_and_disabled_source(self):
        import scheduler.manager as manager
        with patch.object(settings.scheduler, 'enable_scheduler', True), patch.object(settings.locad, 'enabled', True), patch.object(manager, 'scheduler') as scheduler:
            scheduler.running = False
            manager.reload_scheduler_jobs()
            scheduler.start.assert_called_once()
            calls = [call for call in scheduler.add_job.call_args_list if call.kwargs.get('id') == 'locad_return_orders_sync_job']
            self.assertEqual(1, len(calls))
            self.assertEqual(manager.scheduled_locad_return_orders_sync_job, calls[0].args[0])
            self.assertEqual(1, calls[0].kwargs['max_instances'])
            self.assertEqual('Asia/Shanghai', str(calls[0].args[1].timezone))
            with patch.object(settings.locad, 'enabled', False):
                scheduler.add_job.reset_mock()
                manager.reload_scheduler_jobs()
                self.assertFalse(any(call.kwargs.get('id') == 'locad_return_orders_sync_job' for call in scheduler.add_job.call_args_list))
            with patch.object(settings.scheduler, 'enable_scheduler', False):
                scheduler.start.reset_mock()
                scheduler.add_job.reset_mock()
                manager.reload_scheduler_jobs()
                scheduler.start.assert_not_called()
                scheduler.add_job.assert_not_called()


class ReturnDownloadTests(unittest.TestCase):
    def setUp(self):
        ReturnServiceTests.setUp(self)
        self.sessions = patch('services.locad_return_download.SessionLocal', side_effect=lambda: Session(self.engine, autoflush=False))
        self.sessions.start()
        self.download_clock = patch('services.locad_return_download.now_local', return_value=NOW)
        self.download_clock.start()

    def tearDown(self):
        self.download_clock.stop()
        self.sessions.stop()
        ReturnServiceTests.tearDown(self)

    def create(self, **values):
        request = SyncRequest(mode='history', start_time='2026-11-12 12:00:00', end_time='2026-11-13 12:00:00', **values)
        with patch('services.locad_return_download.threading.Thread'), patch.object(settings.locad, 'enabled', True):
            return create_download(request, self.db)

    def test_background_task_is_scoped_and_prevents_duplicate_start(self):
        task = self.create()
        self.assertEqual('QUEUED', task['status'])
        self.assertEqual(task['id'], get_latest_download(self.db)['id'])
        self.assertEqual(task['id'], get_download(task['id'], self.db)['id'])
        with self.assertRaises(HTTPException) as error:
            self.create()
        self.assertEqual(409, error.exception.status_code)
        with patch.object(settings.locad, 'brand_id', 999), self.assertRaises(HTTPException) as error:
            get_download(task['id'], self.db)
        self.assertEqual(404, error.exception.status_code)

    def test_worker_finishes_with_persisted_progress_and_no_watermark_change(self):
        task = self.create()
        self.adapter.iter_return_orders.side_effect = lambda *a, **k: iter([[detail()]])
        self.adapter.get_return_order.return_value = detail()
        with patch('services.locad_return_service.AdapterFactory.get_adapter', return_value=self.adapter):
            run_download(task['id'])
        self.db.expire_all()
        result = get_download(task['id'], self.db)
        self.assertEqual('SUCCEEDED', result['status'])
        self.assertEqual(1, result['result']['total_orders_saved'])
        self.assertEqual(1, result['progress']['orders_saved'])
        self.assertEqual('', self.service.get_config('sync_watermark'))

    def test_slice_cap_is_partial_and_failure_is_not_success(self):
        task = self.create(max_slices=1)
        row = self.db.get(LocadReturnDownload, task['id'])
        request = json.loads(row.request_data)
        request['start_time'] = '2026-11-11 12:00:00'
        row.request_data = json.dumps(request)
        self.db.commit()
        self.adapter.iter_return_orders.side_effect = lambda *a, **k: iter([[]])
        with patch('services.locad_return_service.AdapterFactory.get_adapter', return_value=self.adapter):
            run_download(task['id'])
        self.db.expire_all()
        self.assertEqual('PARTIAL', get_download(task['id'], self.db)['status'])
        task = self.create()
        self.adapter.iter_return_orders.side_effect = LocadAPIError('remote failed')
        with patch('services.locad_return_service.AdapterFactory.get_adapter', return_value=self.adapter):
            run_download(task['id'])
        self.db.expire_all()
        result = get_download(task['id'], self.db)
        self.assertEqual('FAILED', result['status'])
        self.assertIn('remote failed', result['result']['message'])

    def test_stale_task_is_interrupted_and_can_retry(self):
        task = self.create()
        row = self.db.get(LocadReturnDownload, task['id'])
        row.updated_at = NOW - timedelta(minutes=4)
        self.db.commit()
        self.assertEqual('INTERRUPTED', mark_interrupted(self.db, row).status)
        self.assertNotEqual(task['id'], self.create()['id'])

    def test_invalid_request_does_not_start_worker(self):
        with patch('services.locad_return_download.threading.Thread') as worker, patch.object(settings.locad, 'enabled', True), self.assertRaises(HTTPException):
            create_download(SyncRequest(mode='history'), self.db)
        worker.assert_not_called()


if __name__ == '__main__':
    unittest.main()
