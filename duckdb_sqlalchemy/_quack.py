"""Connection and execution rules specific to a proxied Quack session."""

import re
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

import duckdb
from packaging.version import Version
from sqlalchemy.engine.url import URL
from sqlalchemy.exc import ArgumentError, DisconnectionError, InvalidRequestError

from ._prepared import QuackBindings
from ._statements import _skip_sql_space
from .motherduck import DIALECT_QUERY_KEYS

_BEGIN = re.compile(r"(?:begin|start)\b", re.IGNORECASE)
_ROUTE_CHANGE = re.compile(r"(?:dis)?connect\b", re.IGNORECASE)


@dataclass(frozen=True)
class QuackConfig:
    uri: str
    database: str | None
    token: str = field(repr=False)
    options: dict[str, Any] = field(repr=False)


def quack_config(url: URL) -> QuackConfig:
    if Version(duckdb.__version__) < Version("2.0.0.dev0"):
        raise ArgumentError("duckdb+quack requires DuckDB 2.0 or newer for CONNECT")
    if not url.password:
        raise ArgumentError(
            "Could not find a Quack authentication token. Put the token in the URL password."
        )
    if url.username or not url.host or not url.port:
        raise ArgumentError(
            "Use duckdb+quack://:token@host:port[/database] with no username"
        )
    if not 1 <= url.port <= 65535:
        raise ArgumentError("Invalid Quack port")
    if re.search(r"[\s/?#@\x00]", url.host) or "\x00" in (url.database or ""):
        raise ArgumentError("Invalid Quack host or database")
    host = f"[{url.host}]" if ":" in url.host else url.host
    options: dict[str, Any] = {}
    seen: set[str] = set()
    for key, value in url.query.items():
        if key in DIALECT_QUERY_KEYS:
            continue
        name = key.lower()
        if name == "token":
            raise ArgumentError("Put the Quack token in the URL password")
        if not isinstance(value, str) or name in seen:
            raise ArgumentError(f"Specify Quack option {name!r} only once")
        seen.add(name)
        if name == "disable_ssl":
            if value.lower() not in ("true", "false"):
                raise ArgumentError("disable_ssl must be true or false")
            options[name] = value.lower() == "true"
        elif name == "heartbeat_timeout":
            if (
                not value.isascii()
                or not value.isdecimal()
                or len(value) > 20
                or int(value) >= 2**64
            ):
                raise ArgumentError(
                    "heartbeat_timeout must be an unsigned 64-bit integer"
                )
            options[name] = int(value)
        elif name in ("ssl_fingerprint", "client_id"):
            options[name] = value
        elif name != "type" or value.lower() != "quack":
            raise ArgumentError(f"Unsupported Quack ATTACH option {name!r}")
    if "ssl_fingerprint" in options:
        if not options["ssl_fingerprint"].strip() or options.get("disable_ssl"):
            raise ArgumentError(
                "A Quack ssl_fingerprint requires a nonempty pin and TLS"
            )
        # Even loopback endpoints must use TLS when a pin is requested.
        options["disable_ssl"] = False
    return QuackConfig(
        f"quack:{host}:{url.port}", url.database, str(url.password), options
    )


class QuackSession:
    """Route a new client before SQLAlchemy can begin its first transaction."""

    def __init__(
        self,
        connection: Any,
        config: QuackConfig,
        quote: Callable[[str], str],
        hide_parameters: bool,
    ) -> None:
        # ATTACH runs locally, where real binding works. In particular tokens
        # stay strings, including leading zeroes, and stay out of SQL text.
        options = {"token": config.token, **config.options}
        clauses = ", ".join(f"{name} ?" for name in options)
        connection.execute(
            f"ATTACH ? AS sa_remote ({clauses})", [config.uri, *options.values()]
        )
        connection.execute("CONNECT sa_remote")
        if config.database:
            # One component alone can select a same-named schema in the
            # wrong catalog. The URL path always denotes a database.
            self.use = f"USE {quote(config.database)}.main"
            connection.execute(self.use)
        else:
            # Restore the server default on a pooled connection even if a
            # previous caller selected another catalog or schema.
            db, schema = connection.execute(
                "SELECT current_database(), current_schema()"
            ).fetchone()
            self.use = f"USE {quote(db)}.{quote(schema)}"
        self.bindings = (
            None if self._native_binding(connection) else QuackBindings(hide_parameters)
        )
        self.checked_out = False

    @staticmethod
    def _native_binding(connection: Any) -> bool:
        # Probe outside any transaction. Never retry a user's failed write.
        try:
            return connection.execute("SELECT ?", [1]).fetchone() == (1,)
        except duckdb.InvalidInputException as exc:
            if "Values were not provided for the following parameters" in str(exc) or (
                "Parameterized prepared statements cannot be executed while CONNECT-ed"
                in str(exc)
            ):
                return False
            raise

    def clear_prepared_read(self) -> None:
        if self.bindings is not None:
            self.bindings.last_read = None

    def checkout(self, connection: Any) -> None:
        if self.checked_out:
            # Even a raw driver call can have changed the route or catalog.
            # DISCONNECT fails if already local. Discard such connections
            # (including any remote transaction they left behind).
            try:
                connection.execute("DISCONNECT")
                connection.execute("CONNECT sa_remote")
                connection.execute(self.use)
            except duckdb.Error as exc:
                raise DisconnectionError("Could not restore the Quack session") from exc
        self.checked_out = True

    def execute(
        self,
        connection: duckdb.DuckDBPyConnection,
        statement: str,
        parameters: Any,
        *,
        many: bool = False,
    ) -> bool:
        """Execute one statement and report a successful explicit transaction start."""
        # Keep routing under dialect control. This protects the session
        # contract, not a sandbox for running untrusted SQL.
        if ";" in statement and len(connection.extract_statements(statement)) > 1:
            raise InvalidRequestError("Run one statement at a time over Quack")
        start = _skip_sql_space(statement, 0, separators=True)
        if start >= 0 and _ROUTE_CHANGE.match(statement, start):
            raise InvalidRequestError(
                "The Quack dialect manages CONNECT and DISCONNECT"
            )
        if many and not parameters:
            raise duckdb.InvalidInputException(
                "executemany requires at least one parameter set"
            )
        if not parameters:
            self.clear_prepared_read()
            connection.execute(statement)
            # Let the server parse transaction options, including READ ONLY.
            # Only mark a successful start, never a rejected or nested BEGIN.
            return start >= 0 and _BEGIN.match(statement, start) is not None
        elif self.bindings is not None:
            self.bindings.execute(connection, statement, parameters, many=many)
        elif many:
            connection.executemany(statement, parameters)
        else:
            connection.execute(statement, parameters)
        return False


def checkout_quack(connection: Any, record: Any, proxy: Any) -> None:
    if connection._quack is not None:
        connection._quack.checkout(connection)
