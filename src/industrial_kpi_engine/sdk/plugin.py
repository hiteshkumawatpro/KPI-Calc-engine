"""Contract and discovery for trusted, developer-authored KPI plugins."""

import importlib.util
import inspect
import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Protocol, runtime_checkable

from industrial_kpi_engine.core.exceptions import DuplicatePluginError, PluginError
from industrial_kpi_engine.models.kpi import KPIDefinition, KPIResult
from industrial_kpi_engine.sdk.context import KPICalculationContext, KPIOutput

if TYPE_CHECKING:
    from industrial_kpi_engine.configuration.models import AppConfig
    from industrial_kpi_engine.ingestion.staging_manager import StagingManager


@runtime_checkable
class KPIPlugin(Protocol):
    @property
    def definition(self) -> KPIDefinition: ...

    def calculate(
        self, context: KPICalculationContext
    ) -> KPIResult | KPIOutput | Sequence[KPIOutput]: ...


@runtime_checkable
class StagedReportPlugin(Protocol):
    @property
    def definition(self) -> KPIDefinition: ...

    def refresh_staged(
        self, config: "AppConfig", staging: "StagingManager", version: int
    ) -> dict[str, object]: ...


def discover_plugins(
    root: Path, *, on_error: Callable[[Path, PluginError], None] | None = None
) -> dict[str, KPIPlugin | StagedReportPlugin]:
    """Load trusted Python files and instantiate their explicit ``PLUGIN_CLASS``.

    This is not a sandbox. Only administrator-approved repository code belongs in
    the plugin root. Files beginning with an underscore are ignored.
    """
    if not root.is_dir():
        raise PluginError(f"Plugin directory does not exist: {root}")
    discovered: dict[str, KPIPlugin | StagedReportPlugin] = {}
    duplicates: set[str] = set()
    for path in sorted(root.rglob("*.py")):
        if path.name.startswith("_"):
            continue
        try:
            entry = _load_plugin(path)
        except PluginError as exc:
            if on_error is None:
                raise
            on_error(path, exc)
            continue
        if entry is None:
            continue
        kpi_id, plugin = entry
        if kpi_id in discovered or kpi_id in duplicates:
            error = DuplicatePluginError(f"Duplicate KPI ID {kpi_id!r} in {path}")
            if on_error is None:
                raise error
            on_error(path, error)
            duplicates.add(kpi_id)
            discovered.pop(kpi_id, None)
            continue
        discovered[kpi_id] = plugin
    return discovered


def _load_plugin(path: Path) -> tuple[str, KPIPlugin | StagedReportPlugin] | None:
    module_name = f"industrial_kpi_external_{path.stem}_{abs(hash(path.resolve()))}"
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise PluginError(f"Cannot create import specification for {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    try:
        spec.loader.exec_module(module)
    except Exception as exc:
        sys.modules.pop(module_name, None)
        raise PluginError(f"Failed to import trusted plugin {path}: {exc}") from exc
    plugin_class = getattr(module, "PLUGIN_CLASS", None)
    if plugin_class is None:
        return None
    if not inspect.isclass(plugin_class):
        raise PluginError(f"PLUGIN_CLASS in {path} must be a class")
    try:
        plugin = plugin_class()
        if not isinstance(plugin, KPIPlugin | StagedReportPlugin) or not isinstance(
            plugin.definition, KPIDefinition
        ):
            raise PluginError(f"Plugin {path} does not satisfy KPIPlugin")
        return plugin.definition.kpi_id, plugin
    except PluginError:
        raise
    except Exception as exc:
        raise PluginError(f"Failed to instantiate plugin {path}: {exc}") from exc
