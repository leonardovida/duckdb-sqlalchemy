"""Temporary binding adapter for https://github.com/duckdb/duckdb-quack/issues/323.

Only used after CONNECT, while DuckDB cannot forward native parameters. Keep
the original SQL intact (including comments, quoted text and repeated binds).
Only EXECUTE receives literals. DuckDB handles quoting and type conversion.
"""

from collections.abc import Mapping
from typing import Any
from uuid import uuid4

import duckdb
from sqlalchemy.exc import InvalidRequestError

from ._statements import _is_idempotent_statement, _is_transient_error


def quack_disconnect(error: Exception) -> bool:
    """Distinguish a lost Quack transport from a remote SQL or file error."""
    if isinstance(error, duckdb.InvalidInputException):
        return str(error) == "Invalid Input Error: Invalid connection id"
    if isinstance(error, duckdb.IOException):
        return str(error).startswith(
            "IO Error: Failed to send message:"
        ) and not _is_transient_error(error)
    return False


def _parameter_name(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _render(value: Any) -> str:
    # Compact SQL for common VALUES batches. Bare -2147483648 is
    # parsed as a BIGINT in EXECUTE, so leave it to the typed converter.
    if type(value) is int and -(2**31) < value < 2**31:
        return str(value)
    if type(value) is str:
        return str(duckdb.ConstantExpression(value))

    # Private in DuckDB 2.0. Import lazily so other dialects (including all of
    # DuckDB 1.x) never depend on it. ConstantExpression treats a key/value
    # pair of lists as a STRUCT, whereas DB-API binding makes it a MAP.
    try:
        from duckdb._seam import value_literal
    except ImportError:
        raise InvalidRequestError(
            "This DuckDB client cannot render Quack parameters safely. "
            "Use a client with native CONNECT binding or DuckDB 2.0.1."
        ) from None

    return value_literal(value)


def _arguments(parameters: Any) -> str:
    if isinstance(parameters, Mapping):
        # exec_driver_sql can supply a mapping for DuckDB's $name syntax.
        return ", ".join(
            f"{_parameter_name(name)} := {_render(value)}"
            for name, value in parameters.items()
        )
    return ", ".join(map(_render, parameters))


class QuackBindings:
    """One replaceable prepared statement per physical server session."""

    def __init__(self, hide_parameters: bool) -> None:
        self.name = f"sa_quack_{uuid4().hex}"
        self.hide_parameters = hide_parameters
        self.last_read: str | None = None

    def execute(
        self,
        connection: duckdb.DuckDBPyConnection,
        statement: str,
        parameters: Any,
        *,
        many: bool,
    ) -> None:
        # Reuse only consecutive reads. A new transaction, an intervening
        # unbound statement or raw driver call can change the binding scope.
        if self.last_read != statement:
            self.last_read = None
            connection.execute(f"PREPARE {self.name} AS {statement}")
            if _is_idempotent_statement(statement):
                self.last_read = statement
        try:
            for row in parameters if many else (parameters,):
                args = f"({_arguments(row)})" if row else ""
                connection.execute(f"EXECUTE {self.name}{args}")
        except duckdb.Error as exc:
            self.last_read = None
            if not self.hide_parameters:
                raise
            # Keep only safe metadata. A driver diagnostic can quote the
            # literal EXECUTE arguments, including in its exception context.
            error_type = (
                duckdb.ConnectionException if quack_disconnect(exc) else type(exc)
            )
            redacted = error_type("Quack execution failed (parameters hidden)")
            setattr(redacted, "_duckdb_transient", _is_transient_error(exc))
        else:
            return
        raise redacted
