from pathlib import Path

from industrial_kpi_engine.application import initialize_application
from industrial_kpi_engine.cli import run
from industrial_kpi_engine.configuration import load_config

REPOSITORY_ROOT = Path(__file__).parents[2]


def test_application_initializes_without_external_infrastructure() -> None:
    config = load_config(REPOSITORY_ROOT / "config", environment={})
    app = initialize_application(config, repository_root=REPOSITORY_ROOT)

    assert "production.total_quantity" in app.plugins


def test_validate_config_command(capsys: object) -> None:
    status = run(["--config-dir", str(REPOSITORY_ROOT / "config"), "validate-config"])

    assert status == 0
