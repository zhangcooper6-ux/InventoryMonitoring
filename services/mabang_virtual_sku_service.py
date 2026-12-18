"""Parse and maintain virtual SKU aliases without rewriting unchanged mappings."""
import json
import logging
from collections import defaultdict

from sqlalchemy.exc import IntegrityError

from models.entities import MabangSkuMaster, MabangVirtualSku, SystemConfig

logger = logging.getLogger(__name__)
BACKFILL_KEY = "mabang_virtual_sku_backfill_v1"


def parse_virtual_skus(item):
    if "virtualSku" not in item:
        return None
    values = item["virtualSku"]
    if values is None:
        return []
    if not isinstance(values, list):
        raise ValueError("virtualSku must be an array of SKU strings")
    codes = set()
    for value in values:
        if not isinstance(value, str):
            raise ValueError("virtualSku entries must be strings")
        code = value.strip()
        if len(code) > 128:
            raise ValueError("virtualSku exceeds 128 characters")
        if code:
            codes.add(code)
    return sorted(codes)


def update_virtual_skus(db, master_id, codes, existing=None):
    if codes is None:
        return
    if existing is None:
        existing = db.query(MabangVirtualSku).filter(MabangVirtualSku.master_id == master_id).all()
    previous = {row.virtual_sku for row in existing}
    current = set(codes)
    for row in existing:
        if row.virtual_sku not in current:
            db.delete(row)
    for code in sorted(current - previous):
        db.add(MabangVirtualSku(master_id=master_id, virtual_sku=code))


def backfill_virtual_skus(db, batch_size=200, reset=False):
    if not 1 <= batch_size <= 1000:
        raise ValueError("batch_size must be between 1 and 1000")
    state = db.query(SystemConfig).filter(SystemConfig.config_key == BACKFILL_KEY).first()
    if state is None:
        db.add(SystemConfig(config_key=BACKFILL_KEY, config_value="0", description="Virtual SKU backfill: last processed master ID"))
        try:
            db.commit()
        except IntegrityError:
            db.rollback()
    elif reset:
        state.config_value = "0"
        db.commit()
    scanned, invalid = 0, 0
    while True:
        try:
            state = db.query(SystemConfig).filter(SystemConfig.config_key == BACKFILL_KEY).populate_existing().with_for_update().one()
            cursor = int(state.config_value)
            # Lock heads in the same order as live sync, so an older snapshot
            # cannot overwrite aliases saved by a concurrent master update.
            rows = db.query(MabangSkuMaster.id, MabangSkuMaster.raw_data).filter(
                MabangSkuMaster.id > cursor,
            ).order_by(MabangSkuMaster.id).limit(batch_size).with_for_update().all()
            if not rows:
                db.commit()
                return {"scanned": scanned, "invalid": invalid, "last_master_id": cursor}
            aliases = defaultdict(list)
            for row in db.query(MabangVirtualSku).filter(MabangVirtualSku.master_id.in_([row[0] for row in rows])).all():
                aliases[row.master_id].append(row)
            for master_id, raw in rows:
                try:
                    item = json.loads(raw) if raw else {}
                    if not isinstance(item, dict):
                        raise ValueError("Master snapshot must be an object")
                    codes = parse_virtual_skus(item)
                except (TypeError, ValueError):
                    invalid += 1
                    logger.warning("Skipped malformed virtual SKU snapshot for master ID %s", master_id)
                    continue
                update_virtual_skus(db, master_id, codes, existing=aliases[master_id])
            state.config_value = str(rows[-1][0])
            db.commit()
            scanned += len(rows)
        except Exception:
            db.rollback()
            raise
