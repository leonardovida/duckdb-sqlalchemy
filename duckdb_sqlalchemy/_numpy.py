"""Bind NumPy scalars, which DuckDB only accepts inside typed arrays."""

import datetime
import importlib
import sys
from decimal import Decimal
from typing import Any

import duckdb

# Types DuckDB binds itself. Checked by exact type for speed.
_NATIVE_KINDS = frozenset(
    {
        type(None),
        bool,
        int,
        float,
        str,
        bytes,
        Decimal,
        datetime.date,
        datetime.datetime,
        datetime.time,
        datetime.timedelta,
    }
)


def bind_numpy_scalars(value: Any, *, typed: bool = True) -> Any:
    """``value`` with every NumPy scalar DuckDB cannot bind replaced.

    Parameters without such scalars are returned unchanged. ``typed`` keeps
    float32 as FLOAT, so that a text column stores 1.1 instead of
    1.100000023841858, as DuckDB does for NumPy and Arrow data.
    """
    if "numpy" not in sys.modules:
        return value
    return _bind(value, typed)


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
        return int(value)
    if dtype.kind == "f" and not isinstance(value, float):
        if typed and dtype.itemsize <= 4:
            return duckdb.Value(float(value), _FLOAT)
        return float(value)
    if dtype.kind == "m":
        # item() returns an integer for nanoseconds.
        return value.astype("timedelta64[us]").item()
    return value


def _float_type() -> Any:
    # DuckDB 1.4 renamed duckdb.typing to duckdb.sqltypes.
    try:
        return importlib.import_module("duckdb.sqltypes").FLOAT
    except ImportError:
        return importlib.import_module("duckdb.typing").FLOAT


_FLOAT = _float_type()
