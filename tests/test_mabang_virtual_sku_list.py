import asyncio
import csv
import io
import json
import unittest
from datetime import datetime
from unittest.mock import patch
from urllib.parse import urlencode

from fastapi import FastAPI, HTTPException
from sqlalchemy import BigInteger, create_engine, event
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session
from sqlalchemy.pool import StaticPool

from api.mabang_virtual_sku_routes import export_virtual_skus, filtered_virtual_skus, list_virtual_skus, parse_sku_filter, router
from core.database import get_db
from models.entities import MabangSkuMaster, MabangVirtualSku


@compiles(BigInteger, 'sqlite')
def sqlite_bigint(type_, compiler, **kwargs):
    return 'INTEGER'


class VirtualSkuListTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine('sqlite://', connect_args={'check_same_thread': False}, poolclass=StaticPool)
        for model in (MabangSkuMaster, MabangVirtualSku):
            model.__table__.create(self.engine)
        self.db = Session(self.engine)
        for stock, name, english, codes in (
            ('001-STOCK', 'Product A', 'English A', ['SHARED', 'A B', 'A%_', '=SUM(1,2)']),
            ('002-STOCK', 'Product B', 'English B', ['SHARED', 'B-ALIAS']),
            ('003-STOCK', None, 'English C', ['C-ALIAS']),
        ):
            master = MabangSkuMaster(stock_sku=stock, name_cn=name, name_en=english,
                sync_time=datetime(2026, 11, 27, 12), raw_data='{"large":"snapshot"}')
            self.db.add(master)
            self.db.flush()
            self.db.add_all(MabangVirtualSku(master_id=master.id, virtual_sku=code) for code in codes)
        self.db.commit()

    def tearDown(self):
        self.db.close()
        self.engine.dispose()

    def query(self, **filters):
        return filtered_virtual_skus(virtual_sku=filters.get('virtual_sku', ''),
            stock_sku=filters.get('stock_sku', ''), name=filters.get('name', ''), db=self.db)

    def export(self, **filters):
        async def consume(response):
            return ''.join([part async for part in response.body_iterator])
        with patch('api.mabang_virtual_sku_routes.SessionLocal', side_effect=lambda: Session(self.engine)):
            response = export_virtual_skus(self.query(**filters))
            output = asyncio.run(consume(response))
        return response, output, list(csv.reader(io.StringIO(output.lstrip('\ufeff'))))

    def test_mapping_rows_preserve_shared_alias_and_stable_pages(self):
        query = self.query(virtual_sku='SHARED')
        first = list_virtual_skus(1, 1, query)
        second = list_virtual_skus(2, 1, query)
        self.assertEqual(2, first['total'])
        self.assertEqual('001-STOCK', first['items'][0]['stock_sku'])
        self.assertEqual('002-STOCK', second['items'][0]['stock_sku'])
        self.assertNotIn('raw_data', first['items'][0])
        self.assertEqual(7, list_virtual_skus(1, 20, self.query())['total'])

    def test_combined_filters_spaces_literal_wildcards_and_empty(self):
        self.assertEqual(1, list_virtual_skus(1, 20, self.query(virtual_sku='A B'))['total'])
        self.assertEqual(1, list_virtual_skus(1, 20, self.query(virtual_sku='A%_'))['total'])
        result = list_virtual_skus(1, 20, self.query(virtual_sku='SHARED', stock_sku='002', name='English B'))
        self.assertEqual(['002-STOCK'], [row['stock_sku'] for row in result['items']])
        self.assertEqual(0, list_virtual_skus(1, 20, self.query(name='missing'))['total'])

    def test_list_does_not_read_raw_snapshots_or_query_per_row(self):
        statements = []
        def capture(conn, cursor, sql, params, context, many):
            statements.append(sql)
        event.listen(self.engine, 'before_cursor_execute', capture)
        try:
            list_virtual_skus(1, 20, self.query())
        finally:
            event.remove(self.engine, 'before_cursor_execute', capture)
        self.assertEqual(2, len(statements))
        self.assertTrue(all('raw_data' not in sql for sql in statements))

    def test_filtered_export_contains_all_rows_and_excel_compatible_header(self):
        response, output, rows = self.export(virtual_sku='SHARED')
        self.assertTrue(output.startswith('\ufeff'))
        self.assertIn('attachment;', response.headers['content-disposition'])
        self.assertEqual(['虚拟SKU', '库存SKU', '商品名称', '英文名称', '主档同步时间'], rows[0])
        self.assertEqual(3, len(rows))
        self.assertEqual(['001-STOCK', '002-STOCK'], [row[1] for row in rows[1:]])
        self.assertEqual('2026-11-27 12:00:00', rows[1][4])
        self.assertEqual(1, len(self.export(name='missing')[2]))
        self.assertEqual('English C', self.export(virtual_sku='C-ALIAS')[2][1][2])

    def test_csv_formula_escaping(self):
        _, _, rows = self.export(stock_sku='001-STOCK')
        self.assertIn("'=SUM(1,2)", [row[0] for row in rows[1:]])

    def test_batch_skus_exact_matches_combined_filters_and_export(self):
        aliases = ' A B\r\nSHARED，B-ALIAS;SHARED；\t'
        stocks = '001-STOCK\n002-STOCK'
        result = list_virtual_skus(1, 20, self.query(virtual_sku=aliases, stock_sku=stocks))
        self.assertEqual(4, result['total'])
        self.assertEqual({'A B', 'SHARED', 'B-ALIAS'}, {row['virtual_sku'] for row in result['items']})
        self.assertEqual(2, list_virtual_skus(1, 20, self.query(virtual_sku=aliases, stock_sku=stocks, name='Product A'))['total'])
        self.assertEqual(0, list_virtual_skus(1, 20, self.query(virtual_sku='A,SHAR', stock_sku=stocks))['total'])
        self.assertEqual(0, list_virtual_skus(1, 20, self.query(stock_sku='001,002'))['total'])
        self.assertEqual(4, list_virtual_skus(1, 20, self.query(stock_sku=stocks, name='Product A'))['total'])
        _, _, exported = self.export(virtual_sku=aliases, stock_sku=stocks)
        self.assertEqual(5, len(exported))
        self.assertEqual([row['virtual_sku'] for row in result['items']], [row[0] for row in exported[1:]])
        self.assertEqual(7, list_virtual_skus(1, 20, self.query(virtual_sku=' \n,；\t'))['total'])

    def test_batch_parser_keeps_spaces_deduplicates_and_rejects_oversized(self):
        self.assertEqual(['A B', '001', 'two'], parse_sku_filter(' A B\r\n001，two;A B；\t', 'SKU'))
        self.assertEqual(500, len(parse_sku_filter('\n'.join(f'S-{i}' for i in range(500)), 'SKU')))
        self.assertEqual(['A'], parse_sku_filter('\n'.join(['A'] * 501), 'SKU'))
        for value in ('\n'.join(f'S-{i}' for i in range(501)), 'A' * 129):
            with self.assertRaises(HTTPException) as error:
                self.query(virtual_sku=value)
            self.assertEqual(400, error.exception.status_code)

    def test_http_pagination_validation_and_export_route(self):
        app = FastAPI()
        app.include_router(router)
        def session():
            with Session(self.engine) as db:
                yield db
        app.dependency_overrides[get_db] = session
        async def request(path='', payload=None, **params):
            messages = []
            async def receive():
                return {'type': 'http.request', 'body': json.dumps(payload).encode() if payload is not None else b'', 'more_body': False}
            async def send(message):
                messages.append(message)
            await app({'type': 'http', 'asgi': {'version': '3.0', 'spec_version': '2.4'},
                'http_version': '1.1', 'method': 'POST' if payload is not None else 'GET', 'scheme': 'http',
                'path': '/api/reconcile/mabang-virtual-skus' + path,
                'query_string': urlencode(params).encode(), 'headers': [(b'content-type', b'application/json')]}, receive, send)
            status = next(message['status'] for message in messages if message['type'] == 'http.response.start')
            body = b''.join(message.get('body', b'') for message in messages if message['type'] == 'http.response.body').decode()
            return status, body
        for params in ({'page': 0}, {'page_size': 201}, {'page_size': -1}, {'name': 'x' * 257}):
            self.assertEqual(422, asyncio.run(request(**params))[0])
        self.assertEqual(1, json.loads(asyncio.run(request(stock_sku='003'))[1])['total'])
        with patch('api.mabang_virtual_sku_routes.SessionLocal', side_effect=lambda: Session(self.engine)):
            status, body = asyncio.run(request('/export', virtual_sku='SHARED'))
        self.assertEqual(200, status)
        self.assertEqual(3, len(list(csv.reader(io.StringIO(body.lstrip('\ufeff'))))))
        payload = {'virtual_sku': 'A B\nB-ALIAS', 'stock_sku': '001-STOCK\n002-STOCK', 'page_size': 1}
        status, body = asyncio.run(request('/query', payload=payload))
        self.assertEqual(200, status)
        self.assertEqual(2, json.loads(body)['total'])
        self.assertEqual(1, len(json.loads(body)['items']))
        with patch('api.mabang_virtual_sku_routes.SessionLocal', side_effect=lambda: Session(self.engine)):
            status, body = asyncio.run(request('/export', payload=payload))
        self.assertEqual(200, status)
        self.assertEqual(3, len(list(csv.reader(io.StringIO(body.lstrip('\ufeff'))))))
        oversized = {'virtual_sku': '\n'.join(f'V-{i}' for i in range(501))}
        self.assertEqual(400, asyncio.run(request('/query', payload=oversized))[0])
        self.assertEqual(400, asyncio.run(request('/export', payload=oversized))[0])
        self.assertEqual(422, asyncio.run(request('/query', payload={'page_size': 201}))[0])


if __name__ == '__main__':
    unittest.main()
