"""Resolve configured KPI SQL files for calculation and discovery."""

from collections import defaultdict
from pathlib import Path

from industrial_kpi_engine.core.exceptions import ConfigurationError


def index_sql_files(root: Path) -> dict[str, list[Path]]:
    files: dict[str, list[Path]] = defaultdict(list)
    for path in root.resolve().rglob("*.sql"):
        files[path.stem].append(path)
    return files


def read_kpi_sql(root: Path, kpi_id: str, file: str | None, files: dict[str, list[Path]]) -> str:
    root = root.resolve()
    if file is None:
        matches = files.get(kpi_id, [])
        if len(matches) != 1:
            raise ConfigurationError(f"Configure an unambiguous SQL file for {kpi_id}")
        path = matches[0]
    else:
        path = root / file
    path = path.resolve()
    if not path.is_relative_to(root) or path.suffix.lower() != ".sql":
        raise ConfigurationError(f"Configure SQL files inside the KPI folder for {kpi_id}")
    try:
        return path.read_text(encoding="utf-8-sig")
    except (OSError, UnicodeError):
        raise ConfigurationError(f"Cannot read the SQL file for {kpi_id}") from None
