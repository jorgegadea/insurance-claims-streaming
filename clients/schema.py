"""The event contract (Avro) as shipped in schemas/. Shared by producer, job and Terraform."""

from __future__ import annotations

from pathlib import Path

SCHEMA_PATH = Path(__file__).parents[1] / "schemas" / "insurance_event.v1.avsc"
SUBJECT_SUFFIX = "-value"  # TopicNameStrategy; also the Glue schema name (Terraform)


def load_schema_str(path: Path = SCHEMA_PATH) -> str:
    return path.read_text(encoding="utf-8")
