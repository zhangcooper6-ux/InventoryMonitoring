import json
import unittest
from unittest.mock import patch

from sqlalchemy import BigInteger, create_engine, event
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session

from api.reconcile_routes import list_mabang_skus
from models.entities import MabangSkuMaster, MabangVirtualSku, SystemConfig
from services.mabang_virtual_sku_service import BACKFILL_KEY, backfill_virtual_skus, parse_virtual_skus
from services.sync_service import SyncService


@compiles(BigInteger, "sqlite")
def sqlite_bigint(type_, compiler, **kwargs):
    return "INTEGER"


class VirtualSkuTests(unittest.TestCase):
    def setUp(self):
        self.engine = create_engine("sqlite://")
        with self.engine.connect() as connection:
            connection.exec_driver_sql("PRAGMA foreign_keys=ON")
        for model in (MabangSkuMaster, MabangVirtualSku, SystemConfig):
            model.__table__.create(self.engine)
        self.db = Session(self.engine, autoflush=False)
        self.service = SyncService(self.db)

    def tearDown(self):
        self.db.close()
        self.engine.dispose()

    def save(self, stock='STOCK-1', **overrides):
        item = {'stockSku': stock, 'nameCN': 'Product', 'virtualSku': ['V-1', 'V-2']}
        item.update(overrides)
        self.service._save_single_sku_master(item)
        return self.db.query(MabangSkuMaster).filter_by(stock_sku=stock).one()

    def codes(self, master):
        return sorted(row.virtual_sku for row in self.db.query(MabangVirtualSku).filter_by(master_id=master.id))

    def test_parse_preserves_codes_and_rejects_malformed_payloads(self):
        self.assertEqual(['001', 'A B', 'a b'], parse_virtual_skus({'virtualSku': [' A B ', '001', '', 'A B', 'a b']}))
        self.assertIsNone(parse_virtual_skus({}))
        self.assertEqual([], parse_virtual_skus({'virtualSku': None}))
        for value in ('A,B', {}, [123], [None], ['A' * 129]):
            with self.subTest(value=value), self.assertRaises(ValueError):
                parse_virtual_skus({'virtualSku': value})

    def test_sync_updates_only_changed_mappings_and_clears_explicit_empty(self):
        master = self.save()
        originals = {row.virtual_sku: (row.id, row.created_at) for row in self.db.query(MabangVirtualSku)}
        statements = []
        def capture(conn, cursor, statement, params, context, many):
            statements.append(statement)
        event.listen(self.engine, 'before_cursor_execute', capture)
        try:
            self.save(virtualSku=['V-2', 'V-1', 'V-1'])
        finally:
            event.remove(self.engine, 'before_cursor_execute', capture)
        writes = [sql for sql in statements if 'mabang_virtual_skus' in sql and sql.split()[0].upper() in ('INSERT', 'DELETE', 'UPDATE')]
        self.assertEqual([], writes)
        self.save(virtualSku=['V-2', 'V-3'])
        self.assertEqual(['V-2', 'V-3'], self.codes(master))
        retained = self.db.query(MabangVirtualSku).filter_by(virtual_sku='V-2').one()
        self.assertEqual(originals['V-2'], (retained.id, retained.created_at))
        self.service._save_single_sku_master({'stockSku': 'STOCK-1', 'nameCN': 'Changed'})
        self.assertEqual(['V-2', 'V-3'], self.codes(master))
        self.save(virtualSku=[])
        self.assertEqual([], self.codes(master))

    def test_header_and_aliases_roll_back_together(self):
        master = self.save()
        with patch('services.sync_service.update_virtual_skus', side_effect=RuntimeError('failed')):
            with self.assertRaises(RuntimeError):
                self.save(nameCN='Wrong', virtualSku=['WRONG'])
        self.db.refresh(master)
        self.assertEqual('Product', master.name_cn)
        self.assertEqual(['V-1', 'V-2'], self.codes(master))
        with self.assertRaises(ValueError):
            self.save(nameCN='Wrong', virtualSku=['X', None])
        self.assertEqual('Product', master.name_cn)
        with patch('services.sync_service.update_virtual_skus', side_effect=RuntimeError('failed')):
            with self.assertRaises(RuntimeError):
                self.save(stock='NEW')
        self.assertIsNone(self.db.query(MabangSkuMaster).filter_by(stock_sku='NEW').first())

    def test_lookup_keeps_pagination_distinct_and_allows_shared_alias(self):
        self.save(virtualSku=['ALIAS-1', 'ALIAS-2', 'Case', 'case', 'A B', '<img src=x>', 'A%_'])
        self.save(stock='STOCK-2', virtualSku=['ALIAS-1'])
        result = list_mabang_skus(virtual_sku='ALIAS-1', page_size=1, db=self.db)
        self.assertEqual(2, result['total'])
        self.assertEqual(1, len(result['items']))
        self.assertEqual(['ALIAS-1'], result['items'][0]['virtual_skus'])
        self.assertIsInstance(result['items'][0]['raw_data'], str)
        self.assertEqual(2, list_mabang_skus(keyword='ALIAS', db=self.db)['total'])
        self.assertEqual(1, list_mabang_skus(virtual_sku='A B', db=self.db)['total'])
        self.assertEqual(1, list_mabang_skus(keyword='A%_', db=self.db)['total'])
        self.assertEqual(0, list_mabang_skus(virtual_sku='missing', db=self.db)['total'])

    def test_backfill_is_resumable_idempotent_and_leaves_source_unchanged(self):
        for index in range(5):
            item = {'stockSku': f'BACK-{index}', 'virtualSku': [f'V-{index}']}
            self.db.add(MabangSkuMaster(stock_sku=item['stockSku'], raw_data=json.dumps(item)))
        self.db.commit()
        snapshots = {row.id: (row.raw_data, row.sync_time) for row in self.db.query(MabangSkuMaster)}
        result = backfill_virtual_skus(self.db, batch_size=2)
        self.assertEqual(5, result['scanned'])
        self.assertEqual(5, self.db.query(MabangVirtualSku).count())
        self.assertEqual(0, backfill_virtual_skus(self.db)['scanned'])
        self.assertEqual(5, backfill_virtual_skus(self.db, reset=True)['scanned'])
        self.assertEqual(snapshots, {row.id: (row.raw_data, row.sync_time) for row in self.db.query(MabangSkuMaster)})
        self.db.add(MabangSkuMaster(stock_sku='LATER', raw_data='{"virtualSku":["NEW"]}'))
        self.db.commit()
        self.assertEqual(1, backfill_virtual_skus(self.db)['scanned'])

    def test_failed_backfill_batch_keeps_checkpoint_and_can_resume(self):
        for index in range(3):
            self.db.add(MabangSkuMaster(stock_sku=f'BACK-{index}', raw_data=f'{{"virtualSku":["V-{index}"]}}'))
        self.db.commit()
        from services.mabang_virtual_sku_service import update_virtual_skus
        calls = 0
        def fail_second(*args, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise RuntimeError('failed')
            return update_virtual_skus(*args, **kwargs)
        with patch('services.mabang_virtual_sku_service.update_virtual_skus', side_effect=fail_second):
            with self.assertRaises(RuntimeError):
                backfill_virtual_skus(self.db, batch_size=1)
        self.assertEqual('1', self.db.query(SystemConfig).filter_by(config_key=BACKFILL_KEY).one().config_value)
        self.assertEqual(1, self.db.query(MabangVirtualSku).count())
        self.assertEqual(2, backfill_virtual_skus(self.db, batch_size=1)['scanned'])
        self.assertEqual(3, self.db.query(MabangVirtualSku).count())

    def test_backfill_preserves_mappings_when_payload_is_missing_or_invalid(self):
        master = self.save()
        master.raw_data = '{"virtualSku": "bad"}'
        self.db.commit()
        self.assertEqual(1, backfill_virtual_skus(self.db)['invalid'])
        self.assertEqual(['V-1', 'V-2'], self.codes(master))
        master.raw_data = '{}'
        self.db.commit()
        backfill_virtual_skus(self.db, reset=True)
        self.assertEqual(['V-1', 'V-2'], self.codes(master))


if __name__ == '__main__':
    unittest.main()
