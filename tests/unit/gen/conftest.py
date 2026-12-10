from __future__ import annotations

import json

import pytest
from fastavro import parse_schema

from generator import GeneratorConfig, ScenarioBuilder
from generator.serde import SCHEMA_PATH


@pytest.fixture(scope="session")
def schema():
    return parse_schema(json.loads(SCHEMA_PATH.read_text()))


@pytest.fixture(scope="session")
def cfg() -> GeneratorConfig:
    return GeneratorConfig(policies=3000, seed=7)


@pytest.fixture(scope="session")
def events(cfg):
    return ScenarioBuilder(cfg).build()
