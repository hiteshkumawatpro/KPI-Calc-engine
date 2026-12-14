"""Standalone read-only HTTP access to committed RocksDB KPI results."""

import os
import socket
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from ipaddress import IPv4Address
from multiprocessing.connection import Connection
from pathlib import Path
from threading import BoundedSemaphore, Event, Lock
from typing import Any
from urllib.parse import parse_qs, urlsplit

from industrial_kpi_engine.api_access import ApiAccess
from industrial_kpi_engine.bucket_engine.calendar import ProductionCalendar
from industrial_kpi_engine.configuration import load_config
from industrial_kpi_engine.configuration.models import AppConfig
from industrial_kpi_engine.core.exceptions import ConfigurationError, KPIEngineError
from industrial_kpi_engine.core.json_response import json_response
from industrial_kpi_engine.core.logging import get_logger
from industrial_kpi_engine.runtime_ipc import LocalClient, LocalEngineStopped, LocalServer, secret, send
from industrial_kpi_engine.state_engine.result_browser import ResultsQuery, read_results_page
from industrial_kpi_engine.state_engine.rocksdb_manager import RocksDBManager
from industrial_kpi_engine.state_engine.state_store import StateStore

_FILTERS = {"kpi", "shift", "date", "from", "to", "offset", "limit", "result_version"}
_RAW_FIELDS = {"source_id", "database", "schema", "table", "offset", "version", "direction"}
_offline_reads = Lock()


def raw_table_page(config: AppConfig, query: str) -> dict[str, Any]:
    filters = parse_qs(query, keep_blank_values=True, max_num_fields=len(_RAW_FIELDS))
    if filters.keys() - _RAW_FIELDS or any(len(values) != 1 for values in filters.values()):
        raise ValueError
    fields = {key: values[0] for key, values in filters.items()}
    source = [fields.get(key, "") for key in ("source_id", "database", "schema", "table")]
    if not any(source == [table.source_id, table.database, table.schema_name, table.table]
               for table in config.mssql.tables):
        raise ValueError
    offset = int(fields.get("offset", "0"))
    version = int(fields["version"]) if "version" in fields else None
    direction = fields.get("direction", "asc")
    if (not 0 <= offset < 2**63 or direction not in {"asc", "desc"}
            or (version is not None and not 0 <= version < 2**63)
            or (offset and version is None)):
        raise ValueError
    key_path = config.ipc.run_directory / "ipc.key"
    key = key_path.read_bytes()
    client = LocalClient(config.ipc.duckdb_port, key, min(15, config.ipc.timeout_seconds))
    return client.request("table_data", source=source, offset=offset, version=version,
                          direction=direction)


def read_saved_results(
    config: AppConfig, calendar: ProductionCalendar, query: ResultsQuery
) -> dict[str, Any]:
    key_path = config.ipc.run_directory / "ipc.key"
    try:
        key = key_path.read_bytes()
    except FileNotFoundError:
        key = None
    if key is not None:
        client = LocalClient(config.ipc.calengine_port, key, min(15, config.ipc.timeout_seconds))
        try:
            return client.request(
                "results_page", kpi=query.kpi, shift=query.shift,
                **{"from": query.first.isoformat(), "to": query.last.isoformat()},
                offset=query.offset, limit=query.limit,
            )
        except LocalEngineStopped:
            pass
    if not config.calengine.state_path.exists():
        return read_results_page(None, calendar, query)
    options = config.rocksdb.model_copy(update={"database_path": config.calengine.state_path})
    with _offline_reads, RocksDBManager(options, read_only=True, create=False) as database:
        return read_results_page(StateStore(database), calendar, query)


class ResultsServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, host: str, port: int, directory: Path) -> None:
        self.directory = directory
        self.slots = BoundedSemaphore(4)
        super().__init__((host, port), ResultsHandler)
        bound = self.server_address[1]
        names = {host, "localhost"} if host == "127.0.0.1" else {host}
        self.hosts = {f"{name}:{bound}" for name in names}
        if bound == 80:
            self.hosts.update(names)

    def server_bind(self) -> None:
        if os.name == "nt":
            self.allow_reuse_address = False
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        super().server_bind()

    def process_request(self, request: Any, address: Any) -> None:
        if not self.slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request: Any, address: Any) -> None:
        try:
            super().process_request_thread(request, address)
        finally:
            self.slots.release()


class ResultsHandler(BaseHTTPRequestHandler):
    server: ResultsServer
    timeout = 10

    def log_message(self, _: str, *args: Any) -> None:
        return

    def _json(self, value: Any, status: HTTPStatus = HTTPStatus.OK) -> None:
        payload = json_response(value)
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        if status == HTTPStatus.UNAUTHORIZED:
            self.send_header("WWW-Authenticate", "Bearer")
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self) -> None:
        if self.headers.get("Host") not in self.server.hosts:
            self._json({"error": "Use the results API address shown at startup"}, HTTPStatus.FORBIDDEN)
            return
        try:
            path = urlsplit(self.path)
        except ValueError:
            self._json({"error": "Invalid request URL"}, HTTPStatus.BAD_REQUEST)
            return
        if path.path == "/health":
            self._json({"status": "running"})
            return
        route = path.path
        raw = route in {"/api/v1/duckdb/tables", "/api/v1/duckdb/rows"}
        if not raw and route not in {"/api/kpis", "/api/results", "/api/v1/kpis", "/api/v1/results"}:
            self._json({"error": "Unknown API endpoint"}, HTTPStatus.NOT_FOUND)
            return
        try:
            config = load_config(self.server.directory)
            scope = ApiAccess(config.ipc.run_directory).check(self.headers.get("Authorization", ""))
        except (KPIEngineError, OSError) as exc:
            self._unavailable(exc)
            return
        if scope is None:
            self._json({"error": "A valid bearer token is required"}, HTTPStatus.UNAUTHORIZED)
            return
        if scope not in ("both", "duckdb" if raw else "kpi"):
            self._json({"error": "Token does not grant access to this endpoint"}, HTTPStatus.FORBIDDEN)
            return
        if raw:
            if route.endswith("/tables"):
                self._json({"tables": [{"source_id": table.source_id, "database": table.database,
                                        "schema": table.schema_name, "table": table.table}
                                       for table in config.mssql.tables]})
                return
            try:
                self._json(raw_table_page(config, path.query))
            except ValueError:
                self._json({"error": "Provide a registered table and valid pagination parameters"},
                           HTTPStatus.BAD_REQUEST)
            except LocalEngineStopped:
                self._json({"error": "Start DuckDB in the portal"}, HTTPStatus.SERVICE_UNAVAILABLE)
            except KPIEngineError as exc:
                if str(exc) == "The staged version changed. Apply the filters again.":
                    self._json({"error": "Staged version changed. Restart at offset 0."},
                               HTTPStatus.CONFLICT)
                else:
                    self._json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
            except OSError:
                self._json({"error": "DuckDB is temporarily unavailable"}, HTTPStatus.SERVICE_UNAVAILABLE)
            return
        calendar = ProductionCalendar(config.calendar, config.shifts, allow_gaps=True)
        if route in {"/api/kpis", "/api/v1/kpis"}:
            self._json({
                "kpis": sorted(config.calengine.kpis),
                "shifts": [{"id": shift.id, "name": shift.name} for shift in config.shifts.shifts],
            })
            return
        try:
            filters = parse_qs(path.query, keep_blank_values=True, max_num_fields=len(_FILTERS))
            if filters.keys() - _FILTERS or any(len(values) != 1 for values in filters.values()):
                raise KPIEngineError("Use one value for each supported results filter")
            expected = filters.pop("result_version", None)
            expected_version = int(expected[0]) if expected else None
            if expected_version is not None and not 0 < expected_version < 2**64:
                raise KPIEngineError("Provide a positive saved result_version")
            query = ResultsQuery.parse({key: values[0] for key, values in filters.items()}, calendar)
        except ValueError:
            self._json({"error": "Invalid results filters"}, HTTPStatus.BAD_REQUEST)
            return
        except KPIEngineError as exc:
            self._json({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
            return
        try:
            results = read_saved_results(config, calendar, query)
        except (KPIEngineError, OSError, OverflowError) as exc:
            self._unavailable(exc)
            return
        if expected_version is not None and results["result_version"] != expected_version:
            self._json({"error": "Results changed. Start again at offset 0.",
                        "result_version": results["result_version"]}, HTTPStatus.CONFLICT)
        else:
            self._json(results)

    def _unavailable(self, exc: Exception) -> None:
        get_logger("results_api").warning("saved_results_unavailable", error_type=type(exc).__name__)
        self._json({"error": "Saved KPI results are temporarily unavailable"},
                   HTTPStatus.SERVICE_UNAVAILABLE)


def serve(directory: Path, port: int | None, *, host: str | None = None) -> int:
    config = load_config(directory)
    try:
        address = config.results_api.host if host is None else IPv4Address(host)
    except ValueError:
        raise ConfigurationError("Choose a specific IPv4 address for the results API") from None
    if address.is_unspecified or address.is_multicast or int(address) == 0xFFFFFFFF:
        raise ConfigurationError("Choose a specific unicast IPv4 address for the results API")
    port = config.results_api.port if port is None else port
    if not 0 <= port <= 65535 or port in {
        config.ipc.api_port, config.ipc.duckdb_port, config.ipc.calengine_port,
    }:
        raise ConfigurationError("Choose a valid results API port")
    try:
        server = ResultsServer(str(address), port, directory)
    except OSError:
        raise ConfigurationError(f"Cannot listen on {address}:{port} for the results API") from None
    control: LocalServer | None = None
    stopping = Event()
    url = f"http://{address}:{server.server_address[1]}"

    def handle(connection: Connection, request: dict[str, Any]) -> None:
        if request.get("action") == "status":
            send(connection, {"service": "api", "status": "stopping" if stopping.is_set() else "running",
                              "url": url})
        elif request.get("action") == "stop":
            stopping.set()
            send(connection, {"status": "stopping"})
        else:
            raise KPIEngineError("Unknown results API control action")

    try:
        with server:
            control = LocalServer(
                config.ipc.api_port, secret(config.ipc.run_directory / "ipc.key"), 2, 10,
            )
            control.start(handle)
            print(f"KPI results API available at {url}", flush=True)
            server.timeout = 0.25
            while not stopping.is_set():
                server.handle_request()
    except KeyboardInterrupt:
        pass
    finally:
        if control is not None:
            control.close()
    return 0
