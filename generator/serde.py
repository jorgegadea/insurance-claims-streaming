from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from typing import Any

from clients.schema import SCHEMA_PATH, load_schema_str

__all__ = ["SCHEMA_PATH", "json_default", "load_schema_str"]


def json_default(obj: Any) -> str:
    """JSON encoding for Avro logical types. Decimal as string: never through float."""
    if isinstance(obj, Decimal):
        return str(obj)
    if isinstance(obj, datetime | date):
        return obj.isoformat()
    raise TypeError(f"not JSON serializable: {type(obj).__name__}")
