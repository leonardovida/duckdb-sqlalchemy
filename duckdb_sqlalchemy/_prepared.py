# TEMPORARY: Quack does not forward bound values. It sends ``$N`` placeholders
# to the server without them (https://github.com/duckdb/duckdb-quack/issues/323).
# SQL-level PREPARE/EXECUTE does work, because the values travel inside the
# EXECUTE text. Remove this module once Quack forwards bound values.

import datetime
import decimal
import uuid
from typing import Any, Optional

# Re-prepared before every parameterized statement on a connection.
_STATEMENT_NAME = "sa_stmt"

# DuckDB integer types, smallest first, each with its range (low <= v < high).
_INT_TYPES = (
    ("INTEGER", -(2**31), 2**31),
    ("BIGINT", -(2**63), 2**63),
    ("UBIGINT", 0, 2**64),
    ("HUGEINT", -(2**127), 2**127),
    ("UHUGEINT", 0, 2**128),
)


def _decimal_literal(value: decimal.Decimal) -> str:
    """
    Cast a Decimal to DECIMAL(width, scale) sized from its digits and exponent.
    NaN and infinity become FLOAT; a value wider than 38 digits becomes DOUBLE.
    E.g. 12.5 -> DECIMAL(3,1), 1E+2 -> DECIMAL(3,0), 1E-7 -> DECIMAL(8,7).
    """
    if not value.is_finite():
        return f"'{value}'::FLOAT"
    digits = len(value.as_tuple().digits)
    exponent = int(value.as_tuple().exponent)
    scale = max(-exponent, 0)
    # Width includes trailing zeros from a positive exponent (1E+2 is 100)
    # and a leading zero when every digit is after the point (1E-7).
    width = max(digits + max(exponent, 0), scale + 1)
    if width > 38:
        return f"'{value}'::DOUBLE"
    return f"'{value:f}'::DECIMAL({width},{scale})"


def _literal(value: Any) -> str:  # noqa: C901
    """Write a Python value as a DuckDB SQL literal."""
    # None -> NULL
    if value is None:
        return "NULL"

    # bool -> BOOLEAN. Checked before int, since bool is an int subclass.
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"

    # int -> the smallest integer type that holds it.
    if isinstance(value, int):
        for type_name, low, high in _INT_TYPES:
            if low <= value < high:
                return f"{value}::{type_name}"
        raise ValueError(f"Integer {value} does not fit in 128 bits")

    # float -> DOUBLE. Quoted so NaN and infinity parse too.
    if isinstance(value, float):
        return f"'{value!r}'::DOUBLE"

    # Decimal -> DECIMAL, DOUBLE or FLOAT; see _decimal_literal.
    if isinstance(value, decimal.Decimal):
        return _decimal_literal(value)

    # str -> VARCHAR, with single quotes doubled.
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"

    # bytes, bytearray, memoryview -> BLOB, one \xNN escape per byte.
    if isinstance(value, (bytes, bytearray, memoryview)):
        hexed = "".join(f"\\x{b:02X}" for b in bytes(value))
        return f"'{hexed}'::BLOB"

    # uuid.UUID -> UUID
    if isinstance(value, uuid.UUID):
        return f"'{value}'::UUID"

    # datetime -> TIMESTAMPTZ if it has a time zone, else TIMESTAMP.
    # Checked before date, since datetime is a date subclass.
    if isinstance(value, datetime.datetime):
        cast = "TIMESTAMPTZ" if value.tzinfo is not None else "TIMESTAMP"
        return f"'{value.isoformat()}'::{cast}"

    # date -> DATE
    if isinstance(value, datetime.date):
        return f"'{value.isoformat()}'::DATE"

    # time -> TIMETZ if it has a time zone, else TIME.
    if isinstance(value, datetime.time):
        cast = "TIMETZ" if value.tzinfo is not None else "TIME"
        return f"'{value.isoformat()}'::{cast}"

    # timedelta -> INTERVAL, as a count of microseconds.
    if isinstance(value, datetime.timedelta):
        micros = (value.days * 86400 + value.seconds) * 1_000_000 + value.microseconds
        return f"INTERVAL '{micros} microseconds'"

    # list, tuple -> LIST
    if isinstance(value, (list, tuple)):
        return "[" + ", ".join(_literal(v) for v in value) + "]"

    # dict -> STRUCT, with keys turned into strings.
    if isinstance(value, dict):
        items = ", ".join(
            f"{_literal(str(k))}: {_literal(v)}" for k, v in value.items()
        )
        return "{" + items + "}"

    # Any other type is written as its string form.
    return _literal(str(value))


class PreparedStatementsMixin:
    """Dialect mixin that runs parameterized statements as PREPARE + EXECUTE."""

    def do_execute(
        self,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Optional[Any] = None,
    ) -> None:
        """Inline bound values through ``PREPARE``/``EXECUTE``."""
        if not parameters:
            self.do_execute_no_params(cursor, statement, context)  # type: ignore[attr-defined]
            return
        self._prepare(cursor, statement)
        self._execute_prepared(cursor, parameters, context)

    def do_executemany(
        self,
        cursor: Any,
        statement: Any,
        parameters: Any,
        context: Optional[Any] = None,
    ) -> None:
        """Prepare ``statement`` once, then ``EXECUTE`` it per parameter set."""
        self._prepare(cursor, statement)
        for params in parameters:
            self._execute_prepared(cursor, params, context)

    def _prepare(self, cursor: Any, statement: str) -> None:
        """Prepare ``statement`` on the server under ``_STATEMENT_NAME``."""
        cursor.connection.execute(f"PREPARE {_STATEMENT_NAME} AS {statement}")

    def _execute_prepared(
        self,
        cursor: Any,
        parameters: Any,
        context: Optional[Any] = None,
    ) -> None:
        """Run the prepared statement with ``parameters`` inlined as literals."""
        args = ", ".join(_literal(v) for v in parameters)
        self.do_execute_no_params(  # type: ignore[attr-defined]
            cursor, f"EXECUTE {_STATEMENT_NAME}({args})", context
        )
