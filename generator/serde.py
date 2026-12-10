from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

SCHEMA_PATH = Path(__file__).parents[1] / "schemas" / "insurance_event.v1.avsc"


def json_default(obj: Any) -> str:
    """JSON encoding for Avro logical types. Decimal as string: never through float."""
    if isinstance(obj, Decimal):
        return str(obj)
    if isinstance(obj, datetime | date):
        return obj.isoformat()
    raise TypeError(f"not JSON serializable: {type(obj).__name__}")


def load_schema_str(path: Path = SCHEMA_PATH) -> str:
    return path.read_text(encoding="utf-8")
