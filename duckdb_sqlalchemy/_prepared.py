"""Temporary binding adapter for https://github.com/duckdb/duckdb-quack/issues/323.

Only used after CONNECT, while DuckDB cannot forward native parameters. Keep
the original SQL intact (including comments, quoted text and repeated binds).
Only EXECUTE receives literals, using the Python driver's own value converter.
"""

from collections.abc import Mapping
from typing import Any
from uuid import uuid4

import duckdb
from sqlalchemy.exc import InvalidRequestError

from ._statements import _is_idempotent_statement


def _parameter_name(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _arguments(parameters: Any) -> str:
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

    if isinstance(parameters, Mapping):
        # exec_driver_sql can supply a mapping for DuckDB's $name syntax.
        return ", ".join(
            f"{_parameter_name(name)} := {value_literal(value)}"
            for name, value in parameters.items()
        )
    return ", ".join(map(value_literal, parameters))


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
            if self.hide_parameters:
                # The driver may include the EXECUTE text in the diagnostic.
                # Preserve the DB-API exception class for SQLAlchemy.
                raise type(exc)("Quack execution failed (parameters hidden)") from None
            raise
