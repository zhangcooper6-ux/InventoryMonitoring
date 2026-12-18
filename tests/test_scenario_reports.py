import asyncio
import csv
import io
import os
import sqlite3
import tempfile
import time
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import urlencode

from fastapi import FastAPI, HTTPException
from sqlalchemy import bindparam, create_engine, text

from api.report_routes import (
    _query_mabang_order_multi_warehouse, _query_mabang_order_wh_mismatch,
    export_scenario_report, get_order_items_detail, router,
)
from core.database import Base, get_db
from models.entities import MabangOrder, MabangOrderItem
from sqlalchemy.orm import Session
from services.scenario_report_export import load_report_snapshot, save_report_snapshot


def read_csv(response):
    async def collect():
        return ''.join([chunk.decode('utf-8') if isinstance(chunk, bytes) else chunk
                        async for chunk in response.body_iterator])
    result = asyncio.run(collect())
    assert result.startswith('\ufeff')
    return list(csv.DictReader(io.StringIO(result.lstrip('\ufeff'))))


class SQLiteReportSession:
    """Run report SQL on fixtures, adapting only MySQL presentation functions."""

    def __init__(self):
        sqlite3.register_converter("DATETIME", lambda value: datetime.fromisoformat(value.decode()))
        self.engine = create_engine("sqlite://", connect_args={"detect_types": sqlite3.PARSE_DECLTYPES, "check_same_thread": False})
        self.connection = self.engine.connect()
        self.connection.connection.create_function("CONCAT", -1, lambda *values: "".join(map(str, values)) if None not in values else None)
        self.statements = []

    def execute(self, statement, params):
        self.statements.append((str(statement), dict(params)))
        statement = text(str(statement).replace(" SEPARATOR '； '", ""))
        for key, value in params.items():
            if isinstance(value, tuple):
                statement = statement.bindparams(bindparam(key, expanding=True))
        return self.connection.execute(statement, params)

    def close(self):
        self.connection.close()
        self.engine.dispose()


class MultiWarehouseReportTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        snapshot_dir = patch('services.scenario_report_export.SNAPSHOT_DIR', Path(directory.name))
        snapshot_dir.start()
        self.addCleanup(snapshot_dir.stop)
        self.db = SQLiteReportSession()
        self.addCleanup(self.db.close)
        self.db.connection.execute(text("""
            CREATE TABLE mabang_orders (
                platform_order_id TEXT PRIMARY KEY, erp_order_id TEXT, shop_name TEXT,
                order_status TEXT, create_date DATETIME, paid_time DATETIME,
                shipping_warehouse TEXT, shipping_warehouse_id TEXT, order_fee TEXT,
                currency_id TEXT, total_quantity INTEGER, track_number TEXT, total_item_count INTEGER
            )
        """))
        self.db.connection.execute(text("""
            CREATE TABLE mabang_order_items (
                platform_order_id TEXT, stock_warehouse_id TEXT, stock_warehouse_name TEXT,
                stock_sku TEXT, quantity INTEGER, status TEXT
            )
        """))
        self.db.connection.execute(text("""
            CREATE TABLE scenario_monitor_resolutions (
                scenario_id TEXT, business_key TEXT, resolve_status TEXT,
                resolution_type TEXT, operator TEXT, remark TEXT, resolved_at DATETIME
            )
        """))
        fixtures = [
            ('A', '2026-11-24 12:00:00', 'Shop A', '3', 2, ['W1', 'W2']),
            ('B', '2026-11-24 12:00:00', 'Shop B', '2', None, ['W1', 'W2', None]),
            ('C', '2026-11-25 00:00:00', 'Shop A', '3', 1, ['W1', 'W2']),
            ('D', '2026-11-25 01:00:00', 'Shop A', '3', 0, ['W1', 'W2']),
            ('E', '2026-11-25 02:00:00', 'Shop A', '3', 2, ['W1', 'W1']),
            ('F', '2026-11-25 03:00:00', 'Shop A', '3', 2, [None, 'W1']),
            ('G', '2026-11-25 04:00:00', 'Shop A', '3', 2, [None, None]),
            ('H', '2026-11-25 05:00:00', 'Shop A', '3', 2, ['', 'W1']),
            ('I', '2026-11-22 00:00:00', 'Shop A', '3', 2, ['W1', 'W2']),
        ]
        for order_id, created, shop, status, count, warehouses in fixtures:
            self.db.connection.execute(text("""
                INSERT INTO mabang_orders VALUES (:id, :erp, :shop, :status, :created,
                    NULL, 'Header', 'W1', '10', 'USD', 2, 'TRACK', :count)
            """), {'id': order_id, 'erp': f'ERP-{order_id}', 'shop': shop, 'status': status, 'created': created, 'count': count})
            for warehouse in warehouses:
                self.db.connection.execute(text("INSERT INTO mabang_order_items VALUES (:id, :warehouse, :warehouse, 'SKU', 1, NULL)"),
                    {'id': order_id, 'warehouse': warehouse})
        self.db.connection.execute(text("""
            INSERT INTO scenario_monitor_resolutions VALUES
                ('mabang_order_multi_warehouse', 'A', 'RESOLVED', 'CHECKED', 'tester', 'done', '2026-11-26 00:00:00'),
                ('another_scenario', 'B', 'IGNORED', '', '', '', NULL)
        """))

    def query(self, **kwargs):
        params = dict(db=self.db, start_time='2026-11-24', end_time='2026-11-25',
            order_id=None, shop_name=None, order_status=None, resolve_status=None, page=1, page_size=2)
        params.update(kwargs)
        return _query_mabang_order_multi_warehouse(**params)

    def test_filters_totals_paging_and_selection_remain_consistent(self):
        result = self.query()
        self.assertEqual(['H', 'B', 'A'], result['all_business_keys'])
        self.assertEqual(['H', 'B'], [row['platform_order_id'] for row in result['items']])
        self.assertEqual(3, result['total'])
        self.assertEqual(2, result['summary']['total_shops'])
        self.assertEqual(1, result['kpi_summary']['count_resolved'])
        self.assertEqual(2, result['kpi_summary']['count_unresolved'])
        self.assertEqual(['A'], [row['platform_order_id'] for row in self.query(page=2)['items']])
        self.assertEqual(['A'], self.query(shop_name='Shop A', order_status='3', resolve_status='RESOLVED')['all_business_keys'])
        self.assertEqual(['B'], self.query(shop_name='Shop B', order_status='2')['all_business_keys'])
        self.assertEqual(['H', 'B'], self.query(resolve_status='UNRESOLVED')['all_business_keys'])
        self.assertEqual([], self.query(shop_name='missing')['items'])
        self.assertGreaterEqual(result['sql_duration_ms'], 0)
        self.assertGreater(result['sql_query_count'], 0)

    def test_order_scan_stays_covered_and_filters_apply_to_candidates(self):
        self.query(shop_name='Shop A', order_status='3')
        scans = [sql for sql, _ in self.db.statements if 'chunk_start' in sql]
        self.assertTrue(scans)
        for sql in scans:
            self.assertNotRegex(sql, r'total_item_count|shop_name|order_status')
        metadata = next(sql for sql, _ in self.db.statements if 'LEFT JOIN scenario_monitor_resolutions' in sql)
        self.assertIn('o.total_item_count > 1', metadata)
        self.assertIn('o.shop_name = :shop_name', metadata)
        self.assertIn('o.order_status = :order_status', metadata)

    def test_range_query_aggregates_in_one_index_join_per_calendar_day(self):
        result = self.query()
        scans = [(sql, params) for sql, params in self.db.statements if 'chunk_start' in sql]
        self.assertEqual(2, len(scans))
        self.assertEqual(5, result['sql_query_count'])
        self.assertTrue(all('INNER JOIN mabang_order_items' in sql for sql, _ in scans))
        self.assertTrue(all('HAVING MIN(i.stock_warehouse_id) <> MAX(i.stock_warehouse_id)' in sql for sql, _ in scans))
        self.assertEqual(['2026-11-25 00:00:00', '2026-11-24 00:00:00'], [params['chunk_start'] for _, params in scans])
        self.assertEqual(['2026-11-25 23:59:59', '2026-11-24 23:59:59'], [params['chunk_end'] for _, params in scans])
        self.assertFalse(any('batch_ids' in params for _, params in self.db.statements))

    def test_exact_timestamp_and_midnight_boundaries_are_included_once(self):
        self.assertEqual(['A', 'B'], sorted(self.query(start_time='2026-11-24 12:00:00', end_time='2026-11-24 12:00:00')['all_business_keys']))
        self.db.statements.clear()
        self.query(start_time='2026-11-24 23:59:59', end_time='2026-11-25 00:00:00')
        scans = [params for _, params in self.db.statements if 'chunk_start' in params]
        self.assertEqual(2, len(scans))
        self.assertEqual(scans[0]['chunk_start'], scans[0]['chunk_end'])
        self.assertEqual(scans[1]['chunk_start'], scans[1]['chunk_end'])

    def test_minmax_has_same_null_and_duplicate_semantics_as_distinct(self):
        for having in ('COUNT(DISTINCT stock_warehouse_id) > 1', 'MIN(stock_warehouse_id) <> MAX(stock_warehouse_id)'):
            rows = self.db.connection.execute(text(f'SELECT platform_order_id FROM mabang_order_items GROUP BY platform_order_id HAVING {having}'))
            self.assertEqual({'A', 'B', 'C', 'D', 'H', 'I'}, {row[0] for row in rows})

    def test_exact_order_search_bypasses_dates_and_header_item_count_only(self):
        result = self.query(order_id='C,ERP-I,C', shop_name='Shop A', order_status='3')
        self.assertEqual(['C', 'I'], result['all_business_keys'])
        self.assertEqual(2, result['total'])
        self.assertEqual(0, self.query(order_id='C,ERP-I', shop_name='missing')['total'])
        self.assertEqual(0, self.query(order_id='C,ERP-I', order_status='5')['total'])
        self.assertEqual(0, self.query(order_id='missing')['total'])
        self.assertEqual(0, self.query(order_id='E')['total'])
        self.assertEqual(0, self.query(order_id='F')['total'])

    def test_bulk_and_single_order_status_filters_apply_to_platform_and_erp_ids(self):
        mixed_ids = 'A,ERP-B,C,ERP-D,H,ERP-I,A'
        self.db.connection.execute(text("UPDATE mabang_orders SET order_status='4' WHERE platform_order_id='C'"))
        self.db.connection.execute(text("UPDATE mabang_orders SET order_status='5' WHERE platform_order_id='D'"))
        expected = {'2': ['B'], '3': ['H', 'A', 'I'], '4': ['C'], '5': ['D'], '1': []}
        for status, keys in expected.items():
            result = self.query(order_id=mixed_ids, order_status=status, page_size=20)
            self.assertEqual(keys, result['all_business_keys'])
            self.assertEqual(len(keys), result['total'])
            self.assertTrue(all(str(item['order_status']) == status for item in result['items']))
        self.assertEqual(6, self.query(order_id=mixed_ids)['total'])
        self.assertEqual(1, self.query(order_id='ERP-B', order_status='2')['total'])
        self.assertEqual(0, self.query(order_id='B', order_status='3')['total'])
        self.assertEqual(0, self.query(order_id='ERP-B', order_status='3')['total'])
        self.assertEqual(0, self.query(order_id=mixed_ids, order_status='3', shop_name='Shop B')['total'])
        self.assertEqual(['B'], self.query(order_id=mixed_ids, order_status='2', shop_name='Shop B')['all_business_keys'])

    def test_bulk_status_filter_keeps_paging_selection_statistics_and_csv_consistent(self):
        for page in (1, 2):
            result = self.query(order_id='A,ERP-B,H', order_status='3', page=page, page_size=1, capture_export=True)
            self.assertEqual(2, result['total'])
            self.assertEqual(['H', 'A'], result['all_business_keys'])
            self.assertEqual(1, result['summary']['total_shops'])
            self.assertEqual(1, result['kpi_summary']['count_resolved'])
            self.assertEqual(1, result['kpi_summary']['count_unresolved'])
            self.assertEqual('3', result['items'][0]['order_status'])
            rows = read_csv(export_scenario_report(result['export_token'], self.db))
            self.assertEqual(['H', 'A'], [row['平台订单号'] for row in rows])
            self.assertTrue(all(row['订单状态'] == '已发货' for row in rows))
        result = self.query(order_id='A,ERP-B,H', order_status='3', resolve_status='UNRESOLVED')
        self.assertEqual(['H'], result['all_business_keys'])

    def test_mismatch_bulk_status_filter_has_the_same_intersection(self):
        for status, keys in (('3', ['H', 'A']), ('2', ['B']), ('5', [])):
            result = _query_mabang_order_wh_mismatch(self.db, None, None, 'A,ERP-B,H',
                None, status, 1, 20, capture_export=True)
            self.assertEqual(len(keys), result['total'])
            self.assertEqual(set(keys), {item['platform_order_id'] for item in result['items']})
            rows = read_csv(export_scenario_report(result['export_token'], self.db))
            self.assertEqual(keys, [row['平台订单号'] for row in rows])

    def test_status_filter_applies_after_all_bulk_chunks_and_excludes_missing_status(self):
        self.db.connection.execute(text("UPDATE mabang_orders SET order_status=NULL WHERE platform_order_id='H'"))
        ids = ','.join([f'MISSING-{index}' for index in range(501)] + ['A', 'ERP-B', 'H'])
        result = self.query(order_id=ids, order_status='3')
        self.assertEqual(['A'], result['all_business_keys'])
        self.assertEqual(1, result['total'])
        self.assertEqual(2, sum('platform_order_id IN :chunk' in sql for sql, _ in self.db.statements))

    def test_void_rows_cannot_create_cross_warehouse_anomalies(self):
        self.db.connection.execute(text("UPDATE mabang_order_items SET status='4' WHERE platform_order_id='A' AND stock_warehouse_id='W2'"))
        self.db.connection.execute(text("UPDATE mabang_order_items SET status='4' WHERE platform_order_id='B'"))
        self.assertEqual(['H'], self.query()['all_business_keys'])
        self.assertEqual(0, self.query(order_id='A')['total'])
        self.assertEqual(0, self.query(order_id='B')['total'])
        result = self.query(order_id='A,B,H', capture_export=True)
        self.assertEqual(['H'], result['all_business_keys'])
        self.assertEqual(['H'], [row['平台订单号'] for row in read_csv(export_scenario_report(result['export_token'], self.db))])

    def test_active_cross_warehouse_counts_and_both_export_paths_ignore_void_rows(self):
        self.db.connection.execute(text("INSERT INTO mabang_order_items VALUES ('A', 'W3', 'VOID-WAREHOUSE', 'VOID-SKU', 99, '4')"))
        self.db.connection.execute(text("UPDATE mabang_order_items SET status='3' WHERE platform_order_id='A' AND stock_warehouse_id='W1'"))
        self.db.connection.execute(text("UPDATE mabang_order_items SET status='' WHERE platform_order_id='A' AND stock_warehouse_id='W2'"))
        result = self.query(order_id='A', capture_export=True)
        item = result['items'][0]
        self.assertEqual(2, item['wh_count'])
        self.assertEqual(2, item['item_count'])
        self.assertEqual(2, result['kpi_summary']['total_split_items'])
        for page in (1, 2):
            result = self.query(page=page, capture_export=True)
            rows = read_csv(export_scenario_report(result['export_token'], self.db))
            a = next(row for row in rows if row['平台订单号'] == 'A')
            self.assertEqual('2', a['明细涉及仓库数'])
            self.assertNotIn('VOID', a['明细仓库分布'])
            self.assertNotIn('VOID', a['商品明细分布'])

    def test_mismatch_detection_and_export_ignore_void_warehouses(self):
        self.db.connection.execute(text("UPDATE mabang_order_items SET stock_warehouse_name='Header', stock_warehouse_id='W1' WHERE platform_order_id='A'"))
        self.db.connection.execute(text("INSERT INTO mabang_order_items VALUES ('A', 'W3', 'VOID-WAREHOUSE', 'VOID-SKU', 99, '4')"))
        self.db.connection.execute(text("INSERT INTO mabang_order_items VALUES ('B', 'W3', 'VOID-WAREHOUSE', 'VOID-SKU', 99, '4')"))
        self.db.connection.execute(text("UPDATE mabang_order_items SET status='4' WHERE platform_order_id='H'"))
        for page in (1, 99):
            result = _query_mabang_order_wh_mismatch(self.db, '2026-11-24', '2026-11-25',
                None, None, None, page, 1, capture_export=True)
            keys = result['all_business_keys']
            self.assertNotIn('A', keys)
            self.assertNotIn('H', keys)
            self.assertIn('B', keys)
            rows = read_csv(export_scenario_report(result['export_token'], self.db))
            self.assertFalse(any('VOID' in row['明细发货仓'] for row in rows))

    def test_date_guard_and_boundary_orders(self):
        with self.assertRaises(HTTPException):
            self.query(start_time='2026-01-01', end_time='2026-11-25')
        with self.assertRaises(HTTPException):
            self.query(start_time='2026-11-26', end_time='2026-11-25')
        self.assertEqual(['A', 'B'], sorted(self.query(start_time='2026-11-24 12:00:00', end_time='2026-11-25 00:00:00')['all_business_keys']))
        self.assertEqual(0, self.query(start_time='2026-11-26', end_time='2026-11-26')['total'])
        self.assertEqual(0, self.query(start_time='2026-12-01', end_time='2026-12-31')['total'])
        with self.assertRaises(HTTPException):
            self.query(start_time='2026-12-01', end_time='2027-01-01')

    def test_export_reuses_matched_set_and_only_fetches_unloaded_details(self):
        result = self.query(page_size=1, capture_export=True)
        self.assertEqual(3, len(load_report_snapshot(result['export_token'])['rows']))
        self.db.statements.clear()
        with patch('api.report_routes.query_scenario_report', side_effect=AssertionError('Must not rerun query')):
            rows = read_csv(export_scenario_report(result['export_token'], self.db))
        self.assertEqual(['H', 'B', 'A'], [row['平台订单号'] for row in rows])
        self.assertEqual('tester', rows[-1]['最新处理人'])
        self.assertEqual(1, len(self.db.statements))
        sql, params = self.db.statements[0]
        self.assertEqual({'A', 'B'}, set(params.values()))
        self.assertIn('FROM mabang_order_items', sql)
        self.assertNotIn('mabang_orders', sql)
        self.assertNotIn('chunk_start', sql)
        self.assertTrue(all(row['商品明细分布'] for row in rows))

    def test_export_preserves_filters_and_reuses_displayed_rows_without_sql(self):
        result = self.query(resolve_status='RESOLVED', capture_export=True)
        self.db.statements.clear()
        rows = read_csv(export_scenario_report(result['export_token'], self.db))
        self.assertEqual(['A'], [row['平台订单号'] for row in rows])
        self.assertEqual([], self.db.statements)

    def test_mismatch_export_includes_other_pages_and_out_of_range_page(self):
        for page in (1, 99):
            result = _query_mabang_order_wh_mismatch(self.db, '2026-11-24', '2026-11-25',
                None, None, None, page, 1, capture_export=True)
            self.db.statements.clear()
            rows = read_csv(export_scenario_report(result['export_token'], self.db))
            self.assertEqual(result['total'], len(rows))
            self.assertGreater(len(rows), 1)
            for sql, _ in self.db.statements:
                self.assertNotIn('EXISTS', sql)
                self.assertNotIn('start_time', sql)
            self.assertTrue(all(row['明细发货仓'] for row in rows))

    def test_removed_unloaded_order_fails_explicitly_instead_of_partial_csv(self):
        result = self.query(page_size=1, capture_export=True)
        self.db.connection.execute(text("DELETE FROM mabang_order_items WHERE platform_order_id='A'"))
        with self.assertRaises(HTTPException) as raised:
            export_scenario_report(result['export_token'], self.db)
        self.assertEqual(409, raised.exception.status_code)

    def test_http_query_and_download_share_snapshot_token(self):
        app = FastAPI()
        app.include_router(router)
        app.dependency_overrides[get_db] = lambda: self.db

        async def get(path, params=None):
            messages = []

            async def receive():
                return {'type': 'http.request', 'body': b'', 'more_body': False}

            async def send(message):
                messages.append(message)

            await app({'type': 'http', 'asgi': {'version': '3.0', 'spec_version': '2.4'},
                'http_version': '1.1', 'method': 'GET', 'scheme': 'http', 'path': path,
                'raw_path': path.encode(), 'query_string': urlencode(params or {}).encode(),
                'headers': [], 'server': ('test', 80), 'client': ('test', 5000), 'root_path': ''}, receive, send)
            return messages[0], b''.join(message.get('body', b'') for message in messages[1:])

        async def verify():
            import json
            _, body = await get('/api/reports/query', {
                'start_time': '2026-11-24', 'end_time': '2026-11-25', 'page_size': 1,
            })
            result = json.loads(body)
            response, body = await get('/api/reports/export', {'export_token': result['export_token']})
            self.assertEqual(200, response['status'])
            self.assertTrue(body.startswith(b'\xef\xbb\xbf'))
            self.assertIn(b'attachment;', dict(response['headers'])[b'content-disposition'])
            self.assertEqual(3, len(list(csv.DictReader(io.StringIO(body.decode('utf-8-sig'))))))
            response, _ = await get('/api/reports/export')
            self.assertEqual(400, response['status'])
            _, body = await get('/api/reports/query', {
                'order_id': 'A,ERP-B,H', 'order_status': '3', 'page_size': 1,
            })
            filtered = json.loads(body)
            self.assertEqual(2, filtered['total'])
            self.assertEqual(['H', 'A'], filtered['all_business_keys'])
            self.assertEqual('3', filtered['items'][0]['order_status'])
            _, body = await get('/api/reports/export', {'export_token': filtered['export_token']})
            rows = list(csv.DictReader(io.StringIO(body.decode('utf-8-sig'))))
            self.assertEqual(['H', 'A'], [row['平台订单号'] for row in rows])
            self.assertTrue(all(row['订单状态'] == '已发货' for row in rows))

        asyncio.run(verify())


class ReportDetailTests(unittest.TestCase):
    def test_detail_dialog_and_warehouse_totals_exclude_void_rows(self):
        engine = create_engine('sqlite://')
        self.addCleanup(engine.dispose)
        Base.metadata.create_all(engine, tables=[MabangOrder.__table__, MabangOrderItem.__table__])
        with Session(engine) as db:
            for index, status in enumerate(('3', None, '', '4'), start=1):
                db.add(MabangOrderItem(id=index, platform_order_id='ORDER', stock_sku=f'SKU-{index}',
                    stock_warehouse_id='VOID' if status == '4' else 'W1', quantity=1, status=status))
            db.flush()
            result = get_order_items_detail('ORDER', db)
            self.assertEqual(3, result['total'])
            self.assertEqual(['SKU-1', 'SKU-2', 'SKU-3'], [item['stock_sku'] for item in result['items']])
            self.assertEqual(1, len(result['distinct_warehouses']))
            self.assertEqual(3, result['distinct_warehouses'][0]['total_quantity'])


class ReportSnapshotTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.snapshot_dir = Path(directory.name)
        snapshot_dir = patch('services.scenario_report_export.SNAPSHOT_DIR', self.snapshot_dir)
        snapshot_dir.start()
        self.addCleanup(snapshot_dir.stop)

    def test_export_is_not_limited_to_3000_or_selection_key_cap(self):
        rows = [{'platform_order_id': str(index), 'shop_name': '=test'} for index in range(5005)]
        token = save_report_snapshot('mabang_order_multi_warehouse', rows, [row['platform_order_id'] for row in rows])
        db = Mock()
        db.execute.side_effect = AssertionError('All details are already captured')
        result = read_csv(export_scenario_report(token, db))
        self.assertEqual(5005, len(result))
        self.assertEqual('5004', result[-1]['平台订单号'])
        self.assertEqual("'=test", result[0]['店铺名称'])

    def test_unloaded_export_details_are_batched_by_order_id(self):
        rows = [{'platform_order_id': str(index)} for index in range(501)]
        token = save_report_snapshot('mabang_order_multi_warehouse', rows)
        db = Mock()

        def execute(sql, params):
            self.assertIn('WHERE i.platform_order_id IN', str(sql))
            self.assertLessEqual(len(params), 200)
            return Mock(fetchall=lambda: [(key, 2, 2, 'W1; W2', 'SKU x1') for key in params.values()])

        db.execute.side_effect = execute
        result = read_csv(export_scenario_report(token, db))
        self.assertEqual(501, len(result))
        self.assertEqual(3, db.execute.call_count)
        self.assertTrue(all(row['商品明细分布'] == 'SKU x1' for row in result))

    def test_other_scenarios_have_actual_csv_columns_and_data(self):
        cases = [
            ('mabang_order_wh_mismatch', {'platform_order_id': 'A', 'item_warehouses': 'W1; W2'}, '平台订单号', 'A'),
            ('mabang_return_uninspected', {'return_order_id': 'R1', 'delay_hours': 49}, '退货单号', 'R1'),
        ]
        for scenario, row, column, expected in cases:
            token = save_report_snapshot(scenario, [row], [expected])
            result = read_csv(export_scenario_report(token, Mock()))
            self.assertEqual(expected, result[0][column])
            self.assertGreater(len(result[0]), 1)

    def test_expired_invalid_and_missing_tokens_never_rerun_query(self):
        token = save_report_snapshot('mabang_order_multi_warehouse', [])
        stale = time.time() - 1801
        os.utime(self.snapshot_dir / f'{token}.json', (stale, stale))
        for value, expected_status in ((None, 400), ('../../secret', 400), (token, 410), ('a' * 32, 410)):
            with self.assertRaises(HTTPException) as raised:
                export_scenario_report(value, Mock())
            self.assertEqual(expected_status, raised.exception.status_code)

    def test_snapshots_from_old_comparison_rules_require_new_query(self):
        import json
        token = save_report_snapshot('mabang_order_multi_warehouse', [])
        path = self.snapshot_dir / f'{token}.json'
        snapshot = json.loads(path.read_text(encoding='utf-8'))
        snapshot.pop('version')
        path.write_text(json.dumps(snapshot), encoding='utf-8')
        with self.assertRaises(HTTPException) as raised:
            load_report_snapshot(token)
        self.assertEqual(410, raised.exception.status_code)

    def test_storage_bounds_and_expiry_cleanup(self):
        old = save_report_snapshot('test', [])
        stale = time.time() - 1801
        os.utime(self.snapshot_dir / f'{old}.json', (stale, stale))
        with patch('services.scenario_report_export.MAX_SNAPSHOTS', 2):
            tokens = [save_report_snapshot('test', []) for _ in range(3)]
        self.assertFalse((self.snapshot_dir / f'{old}.json').exists())
        self.assertEqual(2, len(list(self.snapshot_dir.glob('*.json'))))
        self.assertTrue((self.snapshot_dir / f'{tokens[-1]}.json').exists())

    def test_detail_database_failure_returns_retryable_error(self):
        token = save_report_snapshot('mabang_order_multi_warehouse', [{'platform_order_id': 'A'}])
        db = Mock()
        db.execute.side_effect = RuntimeError('Database temporarily unavailable')
        with self.assertLogs('api.report_routes', level='ERROR'):
            with self.assertRaises(HTTPException) as raised:
                export_scenario_report(token, db)
        self.assertEqual(503, raised.exception.status_code)


if __name__ == '__main__':
    unittest.main()
