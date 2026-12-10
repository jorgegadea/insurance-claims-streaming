"""Synthetic insurance event stream with ground-truth labels and injected transport faults."""

from generator.config import GeneratorConfig
from generator.faults import Emission, FaultInjector
from generator.scenario import LabeledEvent, ScenarioBuilder

__all__ = ["Emission", "FaultInjector", "GeneratorConfig", "LabeledEvent", "ScenarioBuilder"]
