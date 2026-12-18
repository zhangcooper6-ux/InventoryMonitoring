"""Idempotent initialization of the isolated Locad return mirror tables."""
from sqlalchemy import inspect, text

from core.database import Base
from models.entities import LocadReturnOrder, LocadReturnOrderItem, LocadReturnDownload


def ensure_locad_return_schema(engine):
    Base.metadata.create_all(engine, tables=[LocadReturnOrder.__table__, LocadReturnOrderItem.__table__, LocadReturnDownload.__table__])
    if engine.dialect.name != "mysql":
        return
    with engine.begin() as connection:
        columns = {col["name"] for col in inspect(connection).get_columns("locad_return_orders")}
        for name, definition in (("refresh_attempt_time", "DATETIME NULL"), ("refresh_error", "TEXT NULL")):
            if name not in columns:
                connection.execute(text(f"ALTER TABLE locad_return_orders ADD COLUMN {name} {definition}"))
        indexes = {idx["name"] for idx in inspect(connection).get_indexes("locad_return_orders")}
        if "idx_locad_return_attempt" not in indexes:
            connection.execute(text("CREATE INDEX idx_locad_return_attempt ON locad_return_orders (supplier_code, brand_id, refresh_attempt_time)"))
