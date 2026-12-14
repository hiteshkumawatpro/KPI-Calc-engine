"""Persistent API consumer accounts and scoped bearer credentials."""

import re
import sqlite3
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from secrets import token_urlsafe
from typing import Any

from industrial_kpi_engine.core.exceptions import ConfigurationError

_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")
_TOKEN = re.compile(r"kpi_[A-Za-z0-9_-]{43}")
_DURATIONS = {"1": 3600, "24": 86400, "168": 604800, "720": 2592000, "lifetime": None}
_SCOPES = {"kpi", "duckdb", "both"}


class ApiAccess:
    def __init__(self, run_directory: Path) -> None:
        self.path = run_directory / "api_access.sqlite3"

    @contextmanager
    def _database(self, *, create: bool = False):
        if create:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            target = str(self.path)
        else:
            target = self.path.resolve().as_uri() + "?mode=ro"
        try:
            with closing(sqlite3.connect(target, uri=not create, timeout=3)) as db, db:
                db.row_factory = sqlite3.Row
                db.execute("PRAGMA foreign_keys = ON")
                if create:
                    db.executescript("""
                        CREATE TABLE IF NOT EXISTS consumers (
                            name TEXT PRIMARY KEY COLLATE NOCASE,
                            enabled INTEGER NOT NULL DEFAULT 1
                        );
                        CREATE TABLE IF NOT EXISTS tokens (
                            id TEXT PRIMARY KEY, digest TEXT NOT NULL UNIQUE,
                            consumer TEXT NOT NULL REFERENCES consumers(name),
                            scope TEXT NOT NULL, expires INTEGER, revoked INTEGER NOT NULL DEFAULT 0
                        );
                    """)
                yield db
        except sqlite3.IntegrityError:
            raise ConfigurationError("That API user already exists") from None
        except sqlite3.Error:
            raise ConfigurationError("API credential storage is temporarily unavailable") from None

    def check(self, authorization: str) -> str | None:
        scheme, _, value = authorization.partition(" ")
        if scheme.lower() != "bearer" or not _TOKEN.fullmatch(value) or not self.path.is_file():
            return None
        with self._database() as db:
            row = db.execute("""
                SELECT scope FROM tokens JOIN consumers ON consumers.name = tokens.consumer
                WHERE digest = ? AND enabled = 1 AND revoked = 0
                  AND (expires IS NULL OR expires > ?)
            """, (sha256(value.encode()).hexdigest(), int(datetime.now(UTC).timestamp()))).fetchone()
            return row["scope"] if row else None

    def list(self) -> dict[str, Any]:
        if not self.path.is_file():
            return {"users": [], "tokens": []}
        with self._database() as db:
            users = [dict(row) for row in db.execute("SELECT * FROM consumers ORDER BY name")]
            tokens = [dict(row) for row in db.execute(
                "SELECT id, consumer, scope, expires, revoked FROM tokens ORDER BY rowid DESC"
            )]
        now = int(datetime.now(UTC).timestamp())
        for token in tokens:
            expires = token["expires"]
            token["status"] = ("Revoked" if token["revoked"] else
                               "Expired" if expires is not None and expires <= now else "Active")
            token["expires"] = datetime.fromtimestamp(expires, UTC).isoformat() if expires else None
        return {"users": users, "tokens": tokens}

    def update(self, data: dict[str, Any]) -> dict[str, Any]:
        action = data.get("action")
        name = data.get("name", "")
        if action in ("create", "enable", "disable", "issue") and (
            not isinstance(name, str) or not _NAME.fullmatch(name)
        ):
            raise ConfigurationError("Use 1–64 letters, digits, dots, dashes or underscores")
        with self._database(create=True) as db:
            # Acquire the write transaction before looking up a consumer.
            db.execute("BEGIN IMMEDIATE")
            if action == "create":
                db.execute("INSERT INTO consumers (name) VALUES (?)", (name,))
            elif action in ("enable", "disable"):
                result = db.execute("UPDATE consumers SET enabled = ? WHERE name = ?",
                                    (int(action == "enable"), name))
                if not result.rowcount:
                    raise ConfigurationError("Unknown API user")
                if action == "disable":
                    db.execute("UPDATE tokens SET revoked = 1 WHERE consumer = ?", (name,))
            elif action == "issue":
                duration = data.get("duration")
                scope = data.get("scope")
                if not isinstance(duration, str) or duration not in _DURATIONS:
                    raise ConfigurationError("Choose a token validity period")
                if not isinstance(scope, str) or scope not in _SCOPES:
                    raise ConfigurationError("Choose API access for this token")
                consumer = db.execute(
                    "SELECT name FROM consumers WHERE name = ? AND enabled = 1", (name,)
                ).fetchone()
                if consumer is None:
                    raise ConfigurationError("Choose an enabled API user")
                token = "kpi_" + token_urlsafe(32)
                seconds = _DURATIONS[duration]
                expires = int(datetime.now(UTC).timestamp()) + seconds if seconds else None
                db.execute("INSERT INTO tokens VALUES (?, ?, ?, ?, ?, 0)",
                           (token_urlsafe(12), sha256(token.encode()).hexdigest(),
                            consumer["name"], scope, expires))
                return {"token": token}
            elif action == "revoke" and isinstance(data.get("id"), str):
                db.execute("UPDATE tokens SET revoked = 1 WHERE id = ?", (data["id"],))
            else:
                raise ConfigurationError("Unknown API access action")
        return {"saved": True}
