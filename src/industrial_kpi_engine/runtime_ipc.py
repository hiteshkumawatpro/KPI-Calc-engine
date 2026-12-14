"""Authenticated loopback IPC. Transfer typed bytes and never unpickle client input."""

from collections.abc import Callable, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, suppress
from multiprocessing.connection import Client, Connection, Listener
from multiprocessing.context import AuthenticationError
from os import O_CREAT, O_EXCL, O_WRONLY, fdopen
from os import open as os_open
from pathlib import Path
from secrets import token_bytes
from threading import BoundedSemaphore, Event, Thread
from traceback import extract_tb
from typing import Any

from industrial_kpi_engine.core.exceptions import KPIEngineError
from industrial_kpi_engine.core.logging import get_logger
from industrial_kpi_engine.state_engine.serialization import pack_value, unpack_value

MAX_FRAME = 64 * 1024 * 1024


class LocalEngineStopped(KPIEngineError):
    """The configured local port has no listener."""


def secret(path: Path) -> bytes:
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        handle = os_open(path, O_WRONLY | O_CREAT | O_EXCL, 0o600)
    except FileExistsError:
        value = path.read_bytes()
        if len(value) != 32:
            raise KPIEngineError(f"IPC key file is invalid: {path}") from None
        return value
    value = token_bytes(32)
    with fdopen(handle, "wb") as stream:
        stream.write(value)
    return value


def send(connection: Connection, message: object) -> None:
    connection.send_bytes(pack_value(message))


def receive(connection: Connection, timeout: float) -> dict[str, Any]:
    if not connection.poll(timeout):
        raise KPIEngineError("Local IPC response timed out")
    message = unpack_value(connection.recv_bytes(MAX_FRAME))
    if not isinstance(message, dict):
        raise KPIEngineError("Invalid local IPC message")
    return message


class LocalClient:
    def __init__(self, port: int, key: bytes, timeout: int) -> None:
        self.address = ("127.0.0.1", port)
        self.key, self.timeout = key, timeout

    @contextmanager
    def connect(self) -> Iterator[Connection]:
        try:
            with Client(self.address, authkey=self.key) as connection:
                yield connection
        except ConnectionRefusedError as exc:
            raise LocalEngineStopped(f"Local engine is stopped at port {self.address[1]}") from exc
        except AuthenticationError as exc:
            raise KPIEngineError("Local engine IPC authentication failed") from exc
        except (OSError, EOFError) as exc:
            raise KPIEngineError(f"Local engine IPC unavailable at {self.address[1]}") from exc

    def exchange(self, connection: Connection, request: Mapping[str, Any]) -> dict[str, Any]:
        send(connection, dict(request))
        result = receive(connection, self.timeout)
        if "error" in result:
            raise KPIEngineError(str(result["error"]))
        return result

    def request(self, action: str, **fields: Any) -> dict[str, Any]:
        with self.connect() as connection:
            return self.exchange(connection, {"action": action, **fields})

    @contextmanager
    def cycle(self) -> Iterator[dict[str, Any]]:
        with self.connect() as connection:
            context = self.exchange(connection, {"action": "begin"})
            try:
                yield context
            finally:
                with suppress(OSError, EOFError, KPIEngineError):
                    self.exchange(connection, {"action": "end"})


class LocalServer:
    def __init__(self, port: int, key: bytes, workers: int, timeout: int) -> None:
        self.listener = Listener(("127.0.0.1", port), backlog=workers, authkey=key)
        self.pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="local-ipc")
        self.slots = BoundedSemaphore(workers)
        self.stop = Event()
        self.timeout = timeout

    def start(self, handle: Callable[[Connection, dict[str, Any]], None]) -> None:
        def process(connection: Connection) -> None:
            try:
                with connection:
                    try:
                        handle(connection, receive(connection, self.timeout))
                    except Exception as exc:
                        if not isinstance(exc, KPIEngineError) and exc.__traceback__ is not None:
                            frame = extract_tb(exc.__traceback__)[-1]
                            get_logger("ipc").error(
                                "ipc_request_failed",
                                error=type(exc).__name__,
                                file=frame.filename,
                                line=frame.lineno,
                            )
                        message = (
                            str(exc) if isinstance(exc, KPIEngineError) else type(exc).__name__
                        )
                        with suppress(OSError, EOFError):
                            send(connection, {"error": message})
            finally:
                self.slots.release()

        def accept() -> None:
            while not self.stop.is_set():
                try:
                    connection = self.listener.accept()
                except Exception:
                    if self.stop.is_set():
                        return
                    continue
                if not self.slots.acquire(blocking=False):
                    connection.close()
                    continue
                try:
                    self.pool.submit(process, connection)
                except RuntimeError:
                    connection.close()
                    self.slots.release()
                    return

        Thread(target=accept, name="ipc-listener", daemon=True).start()

    def close(self) -> None:
        self.stop.set()
        self.listener.close()
        self.pool.shutdown(wait=True)
