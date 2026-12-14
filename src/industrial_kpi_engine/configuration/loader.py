"""YAML composition and environment substitution with clear errors."""

import os
import re
from collections.abc import Mapping
from copy import deepcopy
from pathlib import Path
from typing import Any

import yaml
from pydantic import ValidationError

from industrial_kpi_engine.configuration.models import AppConfig
from industrial_kpi_engine.core.exceptions import ConfigurationError

_ENV_PATTERN = re.compile(r"\$\{([A-Z][A-Z0-9_]*)(?::-([^}]*))?\}")


def _substitute(value: Any, environment: Mapping[str, str], path: tuple[str, ...] = ()) -> Any:
    if isinstance(value, dict):
        return {key: _substitute(item, environment, (*path, key)) for key, item in value.items()}
    if isinstance(value, list):
        return [_substitute(item, environment, path) for item in value]
    if path[:-1] in {("mssql", "sources"), ("destination", "connection")} and path[-1] in {
        "username",
        "password",
    }:
        return value
    if not isinstance(value, str):
        return value

    def replacement(match: re.Match[str]) -> str:
        name, default = match.group(1), match.group(2)
        if name in environment:
            return environment[name]
        if default is not None:
            return default
        raise ConfigurationError(f"Required environment variable {name!r} is not set")

    return _ENV_PATTERN.sub(replacement, value)


def _deep_merge(base: dict[str, Any], overlay: Mapping[str, Any]) -> dict[str, Any]:
    merged = deepcopy(base)
    for key, value in overlay.items():
        if isinstance(value, Mapping) and isinstance(merged.get(key), dict):
            merged[key] = _deep_merge(merged[key], value)
        else:
            merged[key] = deepcopy(value)
    return merged


def load_config(
    config_dir: Path | str = Path("config"),
    *,
    environment: Mapping[str, str] | None = None,
    replacements: Mapping[Path, dict[str, Any]] | None = None,
) -> AppConfig:
    """Load all named configuration fragments in deterministic order."""
    directory = Path(config_dir)
    if not directory.is_dir():
        raise ConfigurationError(f"Configuration directory does not exist: {directory}")
    merged: dict[str, Any] = {}
    paths = sorted((*directory.glob("*.yaml"), *directory.glob("*.yml")))
    if not paths:
        raise ConfigurationError(f"No YAML configuration files found in {directory}")
    for path in paths:
        try:
            if replacements is not None and path in replacements:
                raw = replacements[path]
            else:
                raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        except yaml.YAMLError as exc:
            mark = getattr(exc, "problem_mark", None)
            location = f" at line {mark.line + 1}, column {mark.column + 1}" if mark else ""
            raise ConfigurationError(f"Invalid YAML in {path}{location}") from None
        except (OSError, UnicodeError):
            raise ConfigurationError(f"Cannot read {path}") from None
        if not isinstance(raw, dict):
            raise ConfigurationError(f"Top-level YAML value in {path} must be a mapping")
        merged = _deep_merge(merged, raw)
    return validate_config_mapping(merged, environment=environment)


def validate_config_mapping(
    raw: dict[str, Any], *, environment: Mapping[str, str] | None = None
) -> AppConfig:
    env = os.environ if environment is None else environment
    try:
        substituted = _substitute(raw, env)
        # A small, explicit operational override surface avoids magic nested env parsing.
        if "KPI_ENGINE_ENVIRONMENT" in env:
            substituted.setdefault("engine", {})["environment"] = env["KPI_ENGINE_ENVIRONMENT"]
        if "KPI_ENGINE_LOG_LEVEL" in env:
            substituted.setdefault("logging", {})["level"] = env["KPI_ENGINE_LOG_LEVEL"]
        return AppConfig.model_validate(substituted)
    except ValidationError as exc:
        details = "; ".join(
            f"{'.'.join(str(part) for part in error['loc'])}: {error['msg']}"
            for error in exc.errors(include_input=False, include_context=False)
        )
        raise ConfigurationError(f"Invalid configuration: {details}") from None
