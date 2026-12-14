"""Minimal application initialization without live infrastructure dependencies."""

from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from industrial_kpi_engine.configuration.models import AppConfig
from industrial_kpi_engine.core.exceptions import PluginError
from industrial_kpi_engine.core.logging import get_logger
from industrial_kpi_engine.sdk.plugin import KPIPlugin, StagedReportPlugin, discover_plugins


@dataclass(frozen=True, slots=True)
class Application:
    config: AppConfig
    plugins: dict[str, KPIPlugin | StagedReportPlugin]


def initialize_application(
    config: AppConfig,
    *,
    repository_root: Path | None = None,
    on_plugin_error: Callable[[Path, PluginError], None] | None = None,
) -> Application:
    repository_root = repository_root or Path.cwd()
    plugin_root = config.engine.plugin_root
    if not plugin_root.is_absolute():
        plugin_root = repository_root / plugin_root
    plugins = discover_plugins(plugin_root, on_error=on_plugin_error)
    get_logger("application").info(
        "application_initialized",
        environment=config.engine.environment.value,
        plugin_count=len(plugins),
    )
    return Application(config=config, plugins=plugins)
