"""Native process lifecycle for workspace services."""

import argparse
import os
import subprocess
import sys
from json import dumps
from pathlib import Path
from time import monotonic, sleep

from industrial_kpi_engine.configuration.loader import load_config
from industrial_kpi_engine.core.exceptions import KPIEngineError
from industrial_kpi_engine.core.logging import configure_logging
from industrial_kpi_engine.runtime_ipc import LocalClient, LocalEngineStopped, LocalServer, secret


def command(args: argparse.Namespace) -> int:
    role, action = args.command, args.action
    controlled = args.controlled
    if controlled and (role != "duckdb" or action not in {"start", "_serve"}):
        raise KPIEngineError("--controlled applies to duckdb start")
    config = load_config(args.config_dir)
    configure_logging(level=config.logging.level, json_output=config.logging.json_output)
    port = config.ipc.service_port(role)
    directory = config.ipc.run_directory.resolve()
    key_path = directory / "ipc.key"
    log_path = directory / f"{role}.log"
    if action in {"status", "stop"} and not key_path.exists():
        print(dumps({"service": role, "status": "stopped"}))
        return 0
    key = secret(key_path)
    probe = LocalClient(port, key, 2)
    if action == "_serve":
        workers = min(config.duckdb.max_worker_connections - 1, config.calengine.workers) + 3
        server = LocalServer(
            port, key, workers if role == "duckdb" else 3, config.ipc.timeout_seconds
        )
        try:
            if role == "duckdb":
                from industrial_kpi_engine.replication_service import serve_replication

                serve_replication(
                    config, server, controlled=controlled,
                    reload_config=lambda: load_config(args.config_dir),
                )
            else:
                from industrial_kpi_engine.computation.sql_cycle import serve_calculation

                staging = LocalClient(config.ipc.duckdb_port, key, config.ipc.timeout_seconds)
                serve_calculation(config, server, staging, lambda: load_config(args.config_dir))
        finally:
            server.close()
        return 0
    try:
        status = probe.request("status")
    except LocalEngineStopped:
        status = None
    if action == "status":
        print(dumps(status or {"service": role, "status": "stopped"}, default=str, indent=2))
        return 0
    if action == "stop":
        if status:
            try:
                probe.request("stop")
            except LocalEngineStopped:
                print(dumps({"service": role, "status": "stopped"}))
                return 0
            deadline = monotonic() + 30
            while monotonic() < deadline:
                sleep(0.25)
                try:
                    probe.request("status")
                except LocalEngineStopped:
                    break
                except KPIEngineError:
                    # A daemon can close a status connection while its listener shuts down.
                    continue
            else:
                print(dumps({"service": role, "status": "stopping", "log": str(log_path)}))
                return 0
        print(dumps({"service": role, "status": "stopped"}))
        return 0
    if status:
        raise KPIEngineError(f"{role} is already running. Use {role} status or {role} stop")
    if role == "duckdb" and config.calendar.production_day_start is None:
        raise KPIEngineError(
            "Configure calendar.production_day_start or calengine.production_day_start"
        )
    if role == "calengine":
        if config.calendar.production_day_start is None:
            raise KPIEngineError(
                "Configure calendar.production_day_start or calengine.production_day_start"
            )
        if config.calengine.workers >= config.duckdb.max_worker_connections:
            raise KPIEngineError("duckdb.max_worker_connections must exceed calengine.workers")

    main = Path(__file__).resolve().parents[2] / "main.py"
    launch = [
        sys.executable,
        "-u",
        str(main),
        "--config-dir",
        str(args.config_dir.resolve()),
        role,
        "_serve",
    ]
    if controlled:
        launch.append("--controlled")
    if role == "api":
        for name in ("host", "port"):
            value = getattr(args, name, None)
            if value is not None:
                launch.extend((f"--{name}", str(value)))
    with log_path.open("ab") as log:
        process = subprocess.Popen(
            launch,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=subprocess.STDOUT,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            start_new_session=os.name != "nt",
        )
    deadline = monotonic() + 15
    while monotonic() < deadline:
        if process.poll() is not None:
            with log_path.open("rb") as log:
                log.seek(max(0, log_path.stat().st_size - 2048))
                failure = log.read().decode("utf-8", errors="replace").splitlines()
            detail = failure[-1] if failure and failure[-1].startswith("ERROR:") else ""
            raise KPIEngineError(f"{role} could not start. {detail} Log at {log_path}")
        try:
            status = probe.request("status")
        except KPIEngineError:
            sleep(0.2)
            continue
        print(dumps({**status, "log": str(log_path)}, default=str, indent=2))
        return 0
    print(dumps({"service": role, "status": "starting", "log": str(log_path)}))
    return 0
