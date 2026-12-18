"""Run as python -m scripts.sync_locad_returns; credentials come from settings/.env."""
import argparse
import json

from adapters.locad_adapter import LocadAdapter
from core.database import engine, SessionLocal
from core.locad_return_schema import ensure_locad_return_schema
from models.entities import LocadReturnOrder, LocadReturnOrderItem
from services.locad_return_service import LocadReturnService


def main():
    parser = argparse.ArgumentParser(description="Locad return mirror download")
    parser.add_argument("--init-tables", action="store_true", help="Create only the two Locad return tables if absent")
    parser.add_argument("--direct", action="store_true", help="Bypass environment HTTP proxies for this run")
    parser.add_argument("--start", help="History start, Asia/Shanghai (requires --end)")
    parser.add_argument("--end", help="History end, Asia/Shanghai (requires --start)")
    parser.add_argument("--max-slices", type=int, default=20)
    args = parser.parse_args()
    if bool(args.start) != bool(args.end) or not 1 <= args.max_slices <= 100:
        parser.error("Provide both --start and --end; max-slices must be 1..100")
    if args.init_tables:
        ensure_locad_return_schema(engine)
    adapter = LocadAdapter()
    if args.direct:
        adapter.session.trust_env = False
    with SessionLocal() as db:
        service = LocadReturnService(db, adapter)
        result = service.sync(args.start, args.end, advance=not bool(args.start), max_slices=args.max_slices)
        result["local_orders"] = db.query(LocadReturnOrder).filter(*service.scope(LocadReturnOrder)).count()
        result["local_items"] = db.query(LocadReturnOrderItem).filter(*service.scope(LocadReturnOrderItem)).count()
        print(json.dumps(result, ensure_ascii=False))
        return 0 if result["success"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
