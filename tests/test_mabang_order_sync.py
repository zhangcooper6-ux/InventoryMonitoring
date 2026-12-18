import json
import unittest
from contextlib import contextmanager
from datetime import datetime
from unittest.mock import Mock, patch

from fastapi import HTTPException
from sqlalchemy import BigInteger, create_engine
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session

from api.config_routes import get_mabang_orders_watermark, update_mabang_orders_watermark, MabangOrdersWatermarkUpdate
from core.database import Base
from models.entities import SystemConfig
from services.mabang_order_sync import (
    MabangOrderSyncBusy, OrderSyncProgress, PROGRESS_KEY, advance_watermark,
    order_sync_options, sales_order_sync_lock,
)
from services.sync_service import SyncService


@compiles(BigInteger, 'sqlite')
def sqlite_bigint(type_, compiler, **kwargs):
    return 'INTEGER'


def page(order_id=None, more=False, cursor=None):
    return {'code': 200, 'data': {'data': [{'platformOrderId': order_id}] if order_id else [],
        'hasNext': more, 'nextCursor': cursor}}


class SalesOrderWindowTests(unittest.TestCase):
    def setUp(self):
        self.service = SyncService(Mock())
        self.adapter = Mock()
        self.factory = patch('services.sync_service.AdapterFactory.get_adapter', return_value=self.adapter)
        self.factory.start()
        self.addCleanup(self.factory.stop)
        self.sleep = patch('services.sync_service.time.sleep')
        self.sleep.start()
        self.addCleanup(self.sleep.stop)
        self.service.save_mabang_orders_batch = Mock(side_effect=lambda rows: (len(rows), len(rows)))

    def test_all_statuses_and_cursor_pages_are_fully_saved(self):
        self.adapter.query_order_list_new.side_effect = [page('A', True, 'c1'), page('B'), page(), page(), page(), page()]
        progress = Mock()
        result = self.service.sync_mabang_orders_window(progress=progress)
        self.assertTrue(result['success'])
        self.assertEqual(2, result['total_orders_saved'])
        calls = self.adapter.query_order_list_new.call_args_list
        self.assertEqual(['1', '1', '2', '3', '4', '5'], [call.kwargs['status'] for call in calls])
        self.assertEqual('c1', calls[1].kwargs['cursor'])
        self.assertTrue(all(call.kwargs['can_send'] == '3' for call in calls))
        phases = [call.kwargs['phase'] for call in progress.call_args_list]
        self.assertIn('SAVING', phases)
        self.assertIn('SAVED', phases)
        self.assertGreaterEqual(result['api_seconds'], 0)
        self.assertGreaterEqual(result['save_seconds'], 0)

    def test_api_error_is_not_reported_as_success(self):
        self.adapter.query_order_list_new.side_effect = [page('A', True, 'c1'), {'code': 500}]
        result = self.service.sync_mabang_orders_window(status='3')
        self.assertFalse(result['success'])
        self.assertEqual(1, result['total_orders_saved'])
        self.assertIn('第 2 页', result['message'])

    def test_missing_repeated_cursor_and_page_cap_fail(self):
        cases = [([page('A', True)], 10),
            ([page('A', True, 'c1'), page('B', True, 'c1')], 10),
            ([page('A', True, 'c1')], 1), ([page(None, True, 'c1')], 10)]
        for responses, cap in cases:
            self.adapter.query_order_list_new.side_effect = responses
            self.assertFalse(self.service.sync_mabang_orders_window(status='3', max_pages=cap)['success'])

    def test_malformed_payload_and_zero_page_limit_fail(self):
        for response in ({'code': 200, 'data': 'unexpected'}, {'code': 200, 'data': {}},
                         {'code': 200}, {'code': 200, 'data': {'data': None}}, []):
            self.adapter.query_order_list_new.return_value = response
            self.assertFalse(self.service.sync_mabang_orders_window(status='3')['success'])
        self.assertFalse(self.service.sync_mabang_orders_window(status='3', max_pages=0)['success'])

    def test_partial_save_or_missing_order_id_fails(self):
        self.adapter.query_order_list_new.side_effect = None
        self.adapter.query_order_list_new.return_value = page('A')
        self.service.save_mabang_orders_batch.return_value = (0, 0)
        self.service.save_mabang_orders_batch.side_effect = None
        self.assertFalse(self.service.sync_mabang_orders_window(status='3')['success'])
        self.adapter.query_order_list_new.return_value = {'code': 200, 'data': {'data': [{}]}}
        self.assertFalse(self.service.sync_mabang_orders_window(status='3')['success'])

    def test_string_false_is_terminal_and_specific_order_is_single_pass(self):
        self.adapter.query_order_list_new.return_value = page('A', 'false', 'unused')
        result = self.service.sync_mabang_orders_window(platform_order_id='A')
        self.assertTrue(result['success'])
        self.assertEqual(1, self.adapter.query_order_list_new.call_count)


class SalesOrderWatermarkTests(unittest.TestCase):
    def setUp(self):
        engine = create_engine('sqlite://')
        self.addCleanup(engine.dispose)
        Base.metadata.create_all(engine, tables=[SystemConfig.__table__])
        self.db = Session(engine)
        self.addCleanup(self.db.close)
        self.service = SyncService(self.db)
        self.service.set_system_config_value('mabang_orders_sync_watermark', '2026-12-01 08:00:00')
        self.now = patch('services.sync_service.now_local', return_value=datetime(2026, 12, 1, 10))
        self.now.start()
        self.addCleanup(self.now.stop)
        self.sleep = patch('services.sync_service.time.sleep')
        self.sleep.start()
        self.addCleanup(self.sleep.stop)
        self.service.sync_mabang_orders_window = Mock(return_value={'success': True, 'total_orders_saved': 2})

    def test_each_complete_slice_checkpoints_and_max_slices_reports_actual_end(self):
        result = self.service.sync_mabang_orders_incremental_watermark(max_chunk_hours=1, max_slices=1)
        self.assertEqual('2026-12-01 09:00:00', result['watermark_end'])
        self.assertEqual('2026-12-01 10:00:00', result['target_end'])
        self.assertTrue(result['has_more'])
        self.assertEqual('2026-12-01 09:00:00', self.service.get_system_config_value('mabang_orders_sync_watermark'))
        self.assertEqual('2026-12-01 07:50:00', self.service.sync_mabang_orders_window.call_args.kwargs['update_time_start'])
        self.assertEqual('PARTIAL', json.loads(self.service.get_system_config_value(PROGRESS_KEY))['status'])

    def test_failed_slice_preserves_last_successful_checkpoint(self):
        self.service.sync_mabang_orders_window.side_effect = [{'success': True}, {'success': False, 'message': 'page failed'}]
        result = self.service.sync_mabang_orders_incremental_watermark(max_chunk_hours=1)
        self.assertFalse(result['success'])
        self.assertEqual('2026-12-01 09:00:00', self.service.get_system_config_value('mabang_orders_sync_watermark'))
        progress = json.loads(self.service.get_system_config_value(PROGRESS_KEY))
        self.assertEqual('FAILED', progress['status'])
        self.assertIn('page failed', progress['error'])

    def test_monotonic_watermark_and_explicit_manual_reset(self):
        advance_watermark(self.db, '2026-12-01 09:00:00')
        advance_watermark(self.db, '2026-12-01 08:15:00')
        self.assertEqual('2026-12-01 09:00:00', self.service.get_system_config_value('mabang_orders_sync_watermark'))
        update_mabang_orders_watermark(MabangOrdersWatermarkUpdate(current_watermark='2026-12-01 07:00:00'), self.db)
        self.assertEqual('2026-12-01 07:00:00', self.service.get_system_config_value('mabang_orders_sync_watermark'))

    def test_busy_run_does_no_work_and_blocks_manual_configuration(self):
        with sales_order_sync_lock(self.db):
            result = self.service.sync_mabang_orders_incremental_watermark()
            self.assertTrue(result['skipped'])
            self.service.sync_mabang_orders_window.assert_not_called()
            with self.assertRaises(HTTPException) as raised:
                update_mabang_orders_watermark(MabangOrdersWatermarkUpdate(current_watermark='2026-12-01 10:00:00'), self.db)
            self.assertEqual(409, raised.exception.status_code)

    def test_exception_records_failure_without_advancing(self):
        self.service.sync_mabang_orders_window.side_effect = RuntimeError('DB error')
        with self.assertRaises(RuntimeError):
            self.service.sync_mabang_orders_incremental_watermark()
        self.assertEqual('2026-12-01 08:00:00', self.service.get_system_config_value('mabang_orders_sync_watermark'))
        self.assertEqual('FAILED', json.loads(self.service.get_system_config_value(PROGRESS_KEY))['status'])

    def test_legacy_options_and_display_share_effective_values(self):
        self.service.set_system_config_value('mabang_orders_safety_buffer_seconds', '0')
        self.service.set_system_config_value('mabang_orders_sync_chunk_hours', '0.25')
        self.assertEqual((0, 0.25), order_sync_options(self.service.get_system_config_value))
        data = get_mabang_orders_watermark(self.db)
        self.assertEqual(0, data['safety_buffer_minutes'])
        self.assertEqual(0.25, data['max_chunk_hours'])
        self.service.set_system_config_value('mabang_orders_sync_safety_buffer_seconds', '300')
        self.assertEqual((300, 0.25), order_sync_options(self.service.get_system_config_value))

    def test_lock_is_released_after_exception_and_lost_lock_stops_progress(self):
        with self.assertRaises(RuntimeError):
            with sales_order_sync_lock(self.db):
                raise RuntimeError('failed')
        with sales_order_sync_lock(self.db):
            pass
        progress = OrderSyncProgress(self.db, Mock(side_effect=RuntimeError('lost lock')))
        with self.assertRaises(RuntimeError):
            progress(phase='SAVING')

    def test_mysql_lock_is_shared_and_released_on_same_connection(self):
        db, connection = Mock(), Mock()
        db.get_bind.return_value.dialect.name = 'mysql'
        db.get_bind.return_value.connect.return_value = connection
        connection.execute.return_value.scalar.return_value = 1
        with sales_order_sync_lock(db) as verify:
            verify()
        statements = [str(call.args[0]) for call in connection.execute.call_args_list]
        self.assertIn('GET_LOCK', statements[0])
        self.assertIn('IS_USED_LOCK', statements[1])
        self.assertIn('RELEASE_LOCK', statements[2])
        connection.close.assert_called_once()

    def test_mysql_busy_lock_releases_local_guard(self):
        db, connection = Mock(), Mock()
        db.get_bind.return_value.dialect.name = 'mysql'
        db.get_bind.return_value.connect.return_value = connection
        connection.execute.return_value.scalar.return_value = 0
        with self.assertRaises(MabangOrderSyncBusy):
            with sales_order_sync_lock(db):
                pass
        connection.execute.return_value.scalar.return_value = 1
        with sales_order_sync_lock(db):
            pass

    def test_mysql_checkpoint_update_is_conditional_and_ordered(self):
        from sqlalchemy.dialects import mysql
        db = Mock()
        db.get_bind.return_value.dialect.name = 'mysql'
        advance_watermark(db, '2026-12-01 09:00:00')
        sql = str(db.execute.call_args.args[0].compile(dialect=mysql.dialect()))
        update = sql.split('ON DUPLICATE KEY UPDATE')[1]
        self.assertIn('CASE WHEN (VALUES(config_value) > system_configs.config_value)', update)
        self.assertLess(update.index('updated_at ='), update.index('config_value ='))

    def test_failure_after_retry_fallback_is_not_silently_swallowed(self):
        self.db.execute = Mock(side_effect=RuntimeError('1205 lock wait timeout'))
        self.service.save_single_mabang_order = Mock(side_effect=RuntimeError('save failed'))
        with self.assertLogs('SyncService', level='WARNING'):
            with self.assertRaisesRegex(RuntimeError, 'save failed'):
                self.service.save_mabang_orders_batch([{'platformOrderId': 'A', 'orderItem': []}])

    def test_large_window_including_buffer_is_capped_at_24_hours(self):
        buffer, hours = order_sync_options(lambda key: None, 600, 72)
        self.assertLessEqual(hours * 3600 + buffer, 86400)


if __name__ == '__main__':
    unittest.main()
