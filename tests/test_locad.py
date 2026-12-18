import unittest
from unittest.mock import Mock, patch

from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from adapters.locad_adapter import LocadAdapter, LocadAPIError
from api.reconcile_routes import list_target_inventory, list_target_products, trigger_sync_target_inventory, trigger_sync_target_products
from config.settings import LocadConfig
from core.warehouse_sources import resolve_target_supplier
from models.entities import TargetInventory, TargetProduct
from services.sync_service import SyncService


def response(data=None, status=200):
    result = Mock(status_code=status, headers={})
    result.json.return_value = {"success": True, "data": data}
    return result


def product(product_id=1, **overrides):
    row = {
        "id": product_id, "sku": f"SKU-{product_id}", "name": "Product", "brand": 3106,
        "dimension_unit": "IN", "dimension_length": "2", "dimension_width": "1", "dimension_height": "3",
        "weight_unit": "KG", "weight": "0.5", "cost_price": "12.5", "cost_price_currency": "IDR",
        "active": True, "stocks": [
            {"warehouse_id": "2740", "warehouse_name": "Bekasi", "country": "Indonesia", "quantity": 15,
             "total_quantity": 18, "sellable_stock": 8, "buffer_quantity": 3, "reserved_quantity": 4,
             "locked_quantity": 1, "bulk_order_reserved_quantity": 2},
            {"warehouse_id": "OTHER", "quantity": 1000},
        ],
    }
    row.update(overrides)
    return row


class LocadAdapterTests(unittest.TestCase):
    def adapter(self, responses):
        session = Mock()
        session.request.side_effect = responses
        return LocadAdapter(LocadConfig(enabled=True, username="test", password="test", page_size=1), session=session)

    @patch.dict("os.environ", {"LOCAD_USERNAME": "test", "LOCAD_PASSWORD": "test"})
    def test_pagination_filters_warehouse_and_maps_inventory(self):
        a = self.adapter([
            response({"access": "first", "refresh": "refresh"}),
            response({"results": [product()], "count": 2, "next": "http://untrusted.test/?limit=1&offset=1"}),
            response({"results": [product(2)], "count": 2, "next": None}),
        ])
        rows = a.fetch_inventory("2740", "SUP_LOCAD_01")
        self.assertEqual(2, len(rows))
        self.assertEqual((18, 15, 8, 7, 6), (rows[0].in_warehouse_quantity, rows[0].stock_quantity, rows[0].available_quantity, rows[0].occupy_quantity, rows[0].unshipped_quantity))
        self.assertEqual("ID", rows[0].country)
        self.assertTrue(all(r.warehouse_code == "2740" for r in rows))
        calls = a.session.request.call_args_list
        self.assertEqual(3, len(calls))
        self.assertEqual(1, calls[2].kwargs["params"]["offset"])
        self.assertTrue(calls[2].args[1].startswith("https://dashboard.golocad.com/"))
        self.assertEqual("Bearer first", calls[2].kwargs["headers"]["Authorization"])

    def test_product_units_inactive_and_raw_currency(self):
        a = self.adapter([response({"results": [product(active=False)], "count": 1, "next": None})])
        a._access = "token"
        rows = a.fetch_products("SUP_LOCAD_01")
        self.assertEqual(("LOCAD", "SUP_LOCAD_01", "2740", 2), (rows[0].system_code, rows[0].supplier_code, rows[0].main_warehouse_code, rows[0].status))
        self.assertEqual((5.08, 500), (rows[0].length, rows[0].weight))
        self.assertEqual("IDR", rows[0].raw_data["cost_price_currency"])

    def test_refresh_expired_access(self):
        a = self.adapter([response(status=401), response({"access": "new"}), response({"results": [], "count": 0, "next": None})])
        a._access, a._refresh = "old", "refresh"
        self.assertEqual([], a.fetch_products("SUP_LOCAD_01"))
        self.assertEqual("new", a._access)
        self.assertIn("/auth/token/refresh/", a.session.request.call_args_list[1].args[1])

    @patch.dict("os.environ", {"LOCAD_USERNAME": "test", "LOCAD_PASSWORD": "test"})
    def test_refresh_expired_reauthenticates(self):
        a = self.adapter([response(status=401), response(status=401), response({"access": "new"}), response({"results": [], "count": 0})])
        a._access, a._refresh = "old", "expired"
        self.assertEqual([], a.fetch_products("SUP_LOCAD_01"))
        self.assertIn("/auth/token/obtain/", a.session.request.call_args_list[2].args[1])

    @patch("adapters.locad_adapter.time.sleep")
    def test_rate_limit_retries(self, sleep):
        a = self.adapter([response(status=429), response({"results": [], "count": 0})])
        a._access = "token"
        self.assertEqual([], a.fetch_products("SUP_LOCAD_01"))
        sleep.assert_called_once()

    def test_failed_second_page_never_saves_partial_snapshot(self):
        a = self.adapter([response({"results": [product()], "count": 2, "next": "?offset=1"}), response(status=403)])
        a._access = "token"
        service = SyncService(Mock())
        service.save_target_items = Mock()
        with patch("services.sync_service.AdapterFactory.get_adapter", return_value=a):
            with self.assertRaises(LocadAPIError):
                service.sync_target_inventory("LOCAD", "2740", "SUP_LOCAD_01")
        service.save_target_items.assert_not_called()

    def test_invalid_pagination_or_brand_fails(self):
        for payload in [
            {"results": [product()], "count": 2, "next": "?offset=0"},
            {"results": [product()], "count": 10, "next": "?offset=9"},
            {"results": [product()], "count": 2, "next": None},
            {"results": [product(brand=999)], "count": 1, "next": None},
        ]:
            with self.subTest(payload=payload):
                a = self.adapter([response(payload)])
                a._access = "token"
                with self.assertRaises(LocadAPIError):
                    a.fetch_products("SUP_LOCAD_01")

    def test_missing_stocks_uses_single_stock_endpoint(self):
        row = product()
        stocks = row.pop("stocks")
        a = self.adapter([response({"results": [row], "count": 1}), response(stocks)])
        a._access = "token"
        self.assertEqual(1, len(a.fetch_inventory("2740", "SUP_LOCAD_01")))
        self.assertIn("/stock/1/", a.session.request.call_args.args[1])

    def test_wrong_warehouse_rejected_before_network(self):
        a = self.adapter([])
        with self.assertRaises(ValueError):
            a.fetch_inventory("OTHER", "SUP_LOCAD_01")
        a.session.request.assert_not_called()

    def test_business_error_is_not_empty_success(self):
        result = response()
        result.json.return_value = {"success": False, "errors": [{"detail": "denied"}]}
        a = self.adapter([result])
        a._access = "token"
        with self.assertRaises(LocadAPIError):
            a.fetch_products("SUP_LOCAD_01")


class SourceIsolationTests(unittest.TestCase):
    def test_product_sync_resolves_default_supplier(self):
        adapter = Mock()
        adapter.fetch_products.return_value = []
        service = SyncService(Mock())
        service._ensure_locad_supplier = Mock()
        with patch("services.sync_service.AdapterFactory.get_adapter", return_value=adapter):
            service.sync_target_products("LOCAD")
        self.assertEqual("SUP_LOCAD_01", adapter.fetch_products.call_args.kwargs["supplier_code"])

    def test_default_and_mismatched_suppliers(self):
        self.assertEqual("SUP_LOCAD_01", resolve_target_supplier("LOCAD"))
        self.assertEqual("SUP_USMILE_01", resolve_target_supplier("YUANCANG"))
        self.assertEqual("SUP_ZTO_AP_01", resolve_target_supplier("ZTO_AP", "SUP_USMILE_01"))
        for system, supplier in [("LOCAD", "SUP_USMILE_01"), ("LOCAD", "SUP_ZTO_AP_01"), ("YUANCANG", "SUP_LOCAD_01"), ("ZTO_AP", "SUP_LOCAD_01")]:
            with self.subTest(system=system):
                with self.assertRaises(ValueError):
                    resolve_target_supplier(system, supplier)

    def test_manual_endpoints_reject_mismatch(self):
        from fastapi import HTTPException
        for endpoint in (trigger_sync_target_inventory, trigger_sync_target_products):
            with self.assertRaises(HTTPException) as raised:
                endpoint(system_code="LOCAD", supplier_code="SUP_USMILE_01", db=Mock())
            self.assertEqual(400, raised.exception.status_code)

    def test_queries_do_not_mix_same_sku_between_sources(self):
        engine = create_engine("sqlite://")
        TargetInventory.__table__.create(engine)
        TargetProduct.__table__.create(engine)
        with Session(engine) as db:
            for index, (system, supplier) in enumerate([("YUANCANG", "SUP_USMILE_01"), ("ZTO_AP", "SUP_ZTO_AP_01"), ("LOCAD", "SUP_LOCAD_01")], 1):
                db.add(TargetInventory(id=index, system_code=system, supplier_code=supplier, warehouse_code="2740", target_sku="SAME-SKU"))
                db.add(TargetProduct(id=index, system_code=system, supplier_code=supplier, customer_sku="SAME-SKU"))
            db.commit()
            for endpoint in (list_target_inventory, list_target_products):
                result = endpoint(system_code="LOCAD", supplier_code="SUP_LOCAD_01", db=db)
                self.assertEqual(1, result["total"])
                self.assertEqual("LOCAD", result["items"][0].system_code)
                self.assertEqual(0, endpoint(system_code="LOCAD", supplier_code="SUP_USMILE_01", db=db)["total"])
        engine.dispose()

    def test_scheduled_product_sync_continues_after_other_source_fails(self):
        from scheduler.manager import scheduled_target_product_job
        service = Mock()
        service.sync_target_products.side_effect = [RuntimeError("source unavailable"), {}, {}]
        sources = [{"system_code": system, "supplier_code": supplier, "enabled": True} for system, supplier in [("YUANCANG", "SUP_USMILE_01"), ("ZTO_AP", "SUP_ZTO_AP_01"), ("LOCAD", "SUP_LOCAD_01")]]
        with patch("scheduler.manager.SessionLocal") as db_factory, patch("scheduler.manager.SyncService", return_value=service), patch("scheduler.manager.warehouse_sources", return_value=sources):
            with self.assertLogs("Scheduler", level="ERROR"):
                scheduled_target_product_job()
            db_factory.return_value.rollback.assert_called_once()
        self.assertEqual("LOCAD", service.sync_target_products.call_args.kwargs["target_system"])


if __name__ == "__main__":
    unittest.main()
