"""Convert parameters that DuckDB cannot bind: NumPy scalars and some times."""

import datetime
import importlib
from decimal import Decimal
from typing import Any

import duckdb

from ._supports import duckdb_version

# DuckDB before 1.5 binds integers beyond 64 bits as DOUBLE, which rounds them.
_ROUNDS_INTEGERS = duckdb_version.release < (1, 5)
# DuckDB before 2.0 drops a positive exponent and binds Decimal("1E+3") as 1.000.
_DROPS_EXPONENTS = duckdb_version.release < (2, 0)

# Types DuckDB binds itself. Checked by exact type for speed.
_NATIVE_KINDS = frozenset(
    {
        type(None),
        bool,
        float,
        str,
        bytes,
        datetime.date,
        datetime.datetime,
        datetime.timedelta,
        *(() if _ROUNDS_INTEGERS else (int,)),
        *(() if _DROPS_EXPONENTS else (Decimal,)),
    }
)


def convert_parameters(value: Any, *, typed: bool = True) -> Any:
    """``value`` with every member DuckDB cannot bind replaced.

    These are NumPy scalars, times with a negative UTC offset and, before
    DuckDB 2.0, some integers and decimals. Other parameters are returned
    unchanged. ``typed`` keeps float32 as FLOAT, so that a text column stores
    1.1 instead of 1.100000023841858, as DuckDB does for NumPy and Arrow data.
    """
    return _bind(value, typed)


def _bind_time(value: datetime.time) -> Any:
    # DuckDB rejects the timedelta(days=-1, ...) that Python uses for these.
    offset = value.utcoffset()
    if offset is not None and offset.days < 0:
        return duckdb.Value(value.isoformat(), _TIMETZ)
    return value


def _bind_integer(value: int) -> Any:
    if -(2**63) <= value < 2**64 or not -(2**127) <= value < 2**128:
        return value
    kind = _HUGEINT if value < 2**127 else _UHUGEINT
    return duckdb.Value(str(int(value)), kind)


def without_exponent(value: Decimal) -> Decimal:
    # str() writes a positive exponent as "E+" and is faster than as_tuple().
    return Decimal(format(value, "f")) if "E+" in str(value) else value


def _bind(value: Any, typed: bool) -> Any:
    kind = type(value)
    if kind in _NATIVE_KINDS:
        return value
    if isinstance(value, (list, tuple)):
        if _NATIVE_KINDS.issuperset(map(type, value)):
            return value
        items = [_bind(item, typed) for item in value]
        if all(new is old for new, old in zip(items, value)):
            return value
        return tuple(items) if isinstance(value, tuple) else items
    if isinstance(value, dict):
        if _NATIVE_KINDS.issuperset(map(type, value.values())):
            return value
        members = {key: _bind(item, typed) for key, item in value.items()}
        if all(members[key] is item for key, item in value.items()):
            return value
        return members
    if _ROUNDS_INTEGERS and isinstance(value, int):
        return _bind_integer(value)
    if isinstance(value, Decimal):
        return without_exponent(value) if _DROPS_EXPONENTS else value
    if isinstance(value, datetime.time):
        return _bind_time(value)
    dtype = getattr(value, "dtype", None)
    if dtype is None or not hasattr(dtype, "kind"):
        return value
    if getattr(value, "ndim", 0) > 0:
        # DuckDB converts typed arrays, but not the scalars in an object array.
        if dtype.kind == "O" and hasattr(value, "tolist"):
            return _bind(value.tolist(), typed)
        return value
    if dtype.kind == "b":
        return bool(value)
    if dtype.kind in "iu":
        return int(value)  # 64 bits at most
    if dtype.kind == "f" and not isinstance(value, float):
        if typed and dtype.itemsize <= 4:
            return duckdb.Value(float(value), _FLOAT)
        return float(value)
    if dtype.kind == "M":
        # item() returns an integer for nanoseconds, which DuckDB binds as such.
        if not isinstance(value.item(), int):
            return value
        microseconds = value.astype("datetime64[us]")
        if typed and microseconds != value:
            return duckdb.Value(str(value), _TIMESTAMP_NS)
        return microseconds.item()
    if dtype.kind == "m":
        # item() returns an integer for nanoseconds.
        return value.astype("timedelta64[us]").item()
    return value


def _duckdb_types() -> Any:
    # DuckDB 1.4 renamed duckdb.typing to duckdb.sqltypes.
    try:
        return importlib.import_module("duckdb.sqltypes")
    except ImportError:
        return importlib.import_module("duckdb.typing")


_FLOAT = _duckdb_types().FLOAT
_TIMETZ = _duckdb_types().TIME_TZ
_TIMESTAMP_NS = _duckdb_types().TIMESTAMP_NS
_HUGEINT = _duckdb_types().HUGEINT
_UHUGEINT = duckdb.type("UHUGEINT")
