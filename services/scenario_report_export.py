"""Short-lived report snapshots shared by local application workers."""
import json
import logging
import re
import tempfile
import time
from pathlib import Path
from uuid import uuid4

from fastapi import HTTPException

logger = logging.getLogger(__name__)
SNAPSHOT_DIR = Path(__file__).resolve().parents[1] / "data" / "scenario_report_exports"
SNAPSHOT_TTL = 1800
MAX_SNAPSHOTS = 100
MAX_TOTAL_BYTES = 128 * 1024 * 1024
SNAPSHOT_VERSION = 3


def save_report_snapshot(scenario_id, rows, detailed_order_ids=()):
    temporary_path = None
    try:
        SNAPSHOT_DIR.mkdir(parents=True, exist_ok=True)
        now = time.time()
        files = []
        for path in SNAPSHOT_DIR.glob("*.json"):
            try:
                stat = path.stat()
                if now - stat.st_mtime > SNAPSHOT_TTL:
                    path.unlink(missing_ok=True)
                else:
                    files.append((stat.st_mtime, stat.st_size, path))
            except FileNotFoundError:
                continue
        snapshot = {"version": SNAPSHOT_VERSION, "scenario_id": scenario_id, "rows": rows, "detailed_order_ids": list(detailed_order_ids)}
        payload = json.dumps(snapshot, ensure_ascii=False).encode("utf-8")
        if len(payload) > MAX_TOTAL_BYTES:
            raise ValueError("Report snapshot exceeds storage budget")
        files.sort(reverse=True)
        total_bytes = len(payload)
        for index, (_, size, path) in enumerate(files):
            total_bytes += size
            if index >= MAX_SNAPSHOTS - 1 or total_bytes > MAX_TOTAL_BYTES:
                path.unlink(missing_ok=True)
        token = uuid4().hex
        with tempfile.NamedTemporaryFile(dir=SNAPSHOT_DIR, suffix=".tmp", delete=False) as output:
            temporary_path = Path(output.name)
            output.write(payload)
        temporary_path.replace(SNAPSHOT_DIR / f"{token}.json")
        return token
    except (OSError, ValueError):
        logger.exception("Could not save scenario report export snapshot")
        return None
    finally:
        if temporary_path is not None:
            try:
                temporary_path.unlink(missing_ok=True)
            except OSError:
                pass


def load_report_snapshot(token):
    if not isinstance(token, str) or not re.fullmatch(r"[a-f0-9]{32}", token):
        raise HTTPException(400, "导出标识无效，请重新查询报表")
    path = SNAPSHOT_DIR / f"{token}.json"
    try:
        if time.time() - path.stat().st_mtime > SNAPSHOT_TTL:
            raise FileNotFoundError
        snapshot = json.loads(path.read_text(encoding="utf-8"))
        if snapshot.get("version") != SNAPSHOT_VERSION:
            raise ValueError("Report rules changed; refresh the query")
        return snapshot
    except (OSError, ValueError):
        raise HTTPException(410, "查询结果已过期或已清理，请刷新查询后再导出") from None
