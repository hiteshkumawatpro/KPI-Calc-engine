from pathlib import Path

import pytest

from industrial_kpi_engine.core.exceptions import DuplicatePluginError
from industrial_kpi_engine.sdk import discover_plugins

REPOSITORY_ROOT = Path(__file__).parents[2]


def test_example_plugin_is_discovered() -> None:
    plugins = discover_plugins(REPOSITORY_ROOT / "kpis")

    assert set(plugins) == {"production.total_quantity"}
    assert plugins["production.total_quantity"].definition.formula_version == "1.0.0"


def test_duplicate_plugin_ids_fail(tmp_path: Path) -> None:
    plugin = """
from industrial_kpi_engine.models.enums import ResultDataType
from industrial_kpi_engine.models.kpi import KPIDefinition, SourceDependency
class P:
    definition = KPIDefinition(
        kpi_id='test.duplicate', name='x', description='x', category='test',
        formula_version='1', result_type=ResultDataType.INTEGER,
        source_dependencies=(SourceDependency(source_id='s', schema_name='dbo',
            table_name='t', relevant_columns=frozenset({'at'}), event_time_column='at'),))
    def calculate(self, context):
        raise NotImplementedError
PLUGIN_CLASS=P
"""
    (tmp_path / "one.py").write_text(plugin, encoding="utf-8")
    (tmp_path / "two.py").write_text(plugin, encoding="utf-8")

    with pytest.raises(DuplicatePluginError, match="test.duplicate"):
        discover_plugins(tmp_path)
