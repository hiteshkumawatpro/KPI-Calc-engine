from pathlib import Path

import pytest

from industrial_kpi_engine.configuration import load_config
from industrial_kpi_engine.core.exceptions import ConfigurationError

REPOSITORY_ROOT = Path(__file__).parents[2]


def test_default_configuration_loads_without_live_services() -> None:
    config = load_config(REPOSITORY_ROOT / "config", environment={})

    assert config.engine.default_bucket_minutes == 15
    assert config.calendar.timezone == "Asia/Kolkata"
    assert len(config.shifts.shifts) == 3
    assert config.output.kafka_enabled is False


def test_environment_overrides_are_explicit() -> None:
    config = load_config(
        REPOSITORY_ROOT / "config",
        environment={"KPI_ENGINE_ENVIRONMENT": "test", "KPI_ENGINE_LOG_LEVEL": "debug"},
    )

    assert config.engine.environment.value == "test"
    assert config.logging.level == "DEBUG"


def test_invalid_config_has_field_path(tmp_path: Path) -> None:
    (tmp_path / "invalid.yaml").write_text(
        """
engine:
  max_parallel_kpis: 0
shifts:
  shifts:
    - id: a
      name: A
      start: '06:00:00'
      end: '14:00:00'
""",
        encoding="utf-8",
    )

    with pytest.raises(ConfigurationError, match=r"engine\.max_parallel_kpis"):
        load_config(tmp_path, environment={})


def test_missing_environment_substitution_fails(tmp_path: Path) -> None:
    (tmp_path / "config.yaml").write_text(
        """
shifts:
  shifts:
    - {id: a, name: A, start: '00:00:00', end: '00:00:00'}
kpi_overrides:
  test.kpi:
    token: ${REQUIRED_TEST_SECRET}
""",
        encoding="utf-8",
    )

    with pytest.raises(ConfigurationError, match="REQUIRED_TEST_SECRET"):
        load_config(tmp_path, environment={})
