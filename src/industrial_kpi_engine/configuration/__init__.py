"""Configuration public API."""

from industrial_kpi_engine.configuration.loader import load_config
from industrial_kpi_engine.configuration.models import AppConfig

__all__ = ["AppConfig", "load_config"]
