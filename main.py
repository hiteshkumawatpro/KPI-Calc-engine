"""Native command entry point for the standalone engine."""

from pathlib import Path
from sys import argv, path

_COMMANDS = {
    "--check-config": "validate-config",
    "--discover": "discover-mssql",
    "--initialize": "initialize-cdc",
    "--sync": "sync-cdc",
    "--status": "status",
}

if __name__ == "__main__":
    path.insert(0, str(Path(__file__).resolve().parent / "src"))
    from industrial_kpi_engine.cli import run

    args = argv[1:]
    index = (
        2
        if args[:1] == ["--config-dir"]
        else int(bool(args and args[0].startswith("--config-dir=")))
    )
    if len(args) > index:
        command = args[index]
        if command in _COMMANDS:
            args[index] = _COMMANDS[command]
    raise SystemExit(run(args))
