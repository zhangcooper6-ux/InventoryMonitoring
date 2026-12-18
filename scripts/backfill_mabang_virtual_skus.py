"""Backfill virtual SKU mappings from saved master snapshots."""
import argparse
import json

from core.database import engine, SessionLocal
from models.entities import MabangVirtualSku
from services.mabang_virtual_sku_service import backfill_virtual_skus


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reset", action="store_true", help="Recheck all saved snapshots instead of continuing from the checkpoint")
    parser.add_argument("--batch-size", type=int, default=200)
    args = parser.parse_args()
    if not 1 <= args.batch_size <= 1000:
        parser.error("batch-size must be between 1 and 1000")
    MabangVirtualSku.__table__.create(engine, checkfirst=True)
    with SessionLocal() as db:
        print(json.dumps(backfill_virtual_skus(db, args.batch_size, reset=args.reset)))


if __name__ == "__main__":
    main()
