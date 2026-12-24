import os
import re
from datetime import timedelta
from decimal import Decimal
from functools import lru_cache
from typing import Any, Dict, List, Mapping, Set, Tuple, Type, Union

import duckdb
from sqlalchemy import Boolean, Float, Integer, String
from sqlalchemy.engine import Dialect
from sqlalchemy.sql.type_api import TypeEngine

from ._query import format_interval
from ._validation import validate_identifier
from .motherduck import MOTHERDUCK_CONFIG_KEYS

TYPES: Dict[Type, TypeEngine] = {
    bool: Boolean(),
    int: Integer(),
    float: Float(),
    str: String(),
}

ConfigValue = Union[
    str,
    int,
    bool,
    float,
    os.PathLike[Any],
    Decimal,
    timedelta,
    List[Any],
    Tuple[Any, ...],
    None,
]


@lru_cache()
def get_native_config() -> Set[str]:
    """Settings ``duckdb.connect(config=...)`` accepts without extensions."""
    with duckdb.connect(":memory:") as conn:
        rows = conn.execute("SELECT name FROM duckdb_settings()").fetchall()
    # DuckDB 2.0 accepts extension_directory without listing it, and LOAD needs
    # it before any SET runs.
    return {name.lower() for (name,) in rows} | {"extension_directory"}


@lru_cache()
def get_core_config() -> Set[str]:
    """Settings passed to ``duckdb.connect`` for a MotherDuck database."""
    return get_native_config() | MOTHERDUCK_CONFIG_KEYS


# Names learned from DuckDB: settings of one connection (search_path), settings of
# a running database (allowed_directories) and settings of extensions that load
# after connect() reads its config (TimeZone).
_SET_ONLY_KEYS: Set[str] = set()
_SET_ONLY_ERROR = re.compile(
    r"could not set option .* as a global option"
    r"|cannot change/set .* before the database is started"
    r"|can only be set when"
    r"|extension needs to be loaded"
    r"|options were not recognized",
    re.IGNORECASE,
)


def set_only_config(exc: BaseException, config: Mapping[str, Any]) -> Set[str]:
    """The keys of ``config`` that need ``SET``, if that is why connecting failed."""
    if not _SET_ONLY_ERROR.search(str(exc)):
        return set()
    keys = set()
    native_keys = get_native_config()
    for key, value in config.items():
        # The MotherDuck extension reads its settings while connecting.
        if key.lower() not in native_keys:
            continue
        # DuckDB's message can name an alias of the setting, so try each one.
        # Autoloading would download the extension and hide the error.
        probe = {"autoload_known_extensions": False, key: value}
        try:
            duckdb.connect(":memory:", config=probe).close()
        except duckdb.Error as error:
            if _SET_ONLY_ERROR.search(str(error)):
                keys.add(key)
    _SET_ONLY_KEYS.update(key.lower() for key in keys)
    return keys


def needs_set(key: str, core_keys: Set[str]) -> bool:
    """Whether a setting is applied with ``SET`` instead of ``connect()``."""
    key = key.lower()
    return key not in core_keys or key in _SET_ONLY_KEYS


def apply_config(
    dialect: Dialect,
    conn: Any,
    ext: Dict[str, ConfigValue],
) -> None:
    processors = _build_literal_processors(dialect)
    string_processor = String().literal_processor(dialect=dialect)
    if any(key.lower() == "lock_configuration" for key in ext):
        _apply_locked_config(conn, ext, processors, string_processor)
        return
    for k, v in ext.items():
        key = validate_identifier(k, kind="config key")
        value_sql = _render_config_value(v, processors, string_processor)
        conn.execute(f"SET {key} = {value_sql}")


# Settings that DuckDB refused to set for the whole database.
_SESSION_ONLY_KEYS: Set[str] = set()


def _has_setting(conn: Any, key: str, value_sql: str) -> bool:
    """Whether the database already has the value that ``SET`` would store."""

    def read(connection: Any) -> Any:
        query = f"SELECT current_setting('{key}')"
        value = connection.execute(query).fetchall()[0][0]
        return sorted(value) if isinstance(value, list) else value

    # DuckDB rewrites sizes and paths, so let it do the same to this value.
    with duckdb.connect(":memory:") as scratch:
        try:
            scratch.execute(f"SET GLOBAL {key} = {value_sql}")
            expected = read(scratch)
        except duckdb.Error:
            # A setting of an extension that this database has not loaded.
            query = f"SELECT CAST({value_sql} AS VARCHAR)"
            expected = scratch.execute(query).fetchall()[0][0]
            return str(read(conn)).lower() == str(expected).lower()
    return read(conn) == expected


def _apply_locked_config(
    conn: Any,
    ext: Dict[str, ConfigValue],
    processors: Dict[type, Any],
    string_processor: Any,
) -> None:
    """Apply settings and then lock them, once per database.

    The lock refuses every later ``SET``, also on other connections to the same
    database. Settings are therefore set for the whole database. A connection
    that finds the lock in place skips the values the database already has, and
    DuckDB refuses any other value.
    """
    locked = conn.execute("SELECT current_setting('lock_configuration')").fetchall()
    for k in sorted(ext, key=lambda name: name.lower() == "lock_configuration"):
        key = validate_identifier(k, kind="config key")
        value_sql = _render_config_value(ext[k], processors, string_processor)
        if key.lower() not in _SESSION_ONLY_KEYS:
            if locked[0][0] and _has_setting(conn, key, value_sql):
                continue
            try:
                conn.execute(f"SET GLOBAL {key} = {value_sql}")
                continue
            except duckdb.Error as exc:
                if "global" not in str(exc).lower():
                    raise
                _SESSION_ONLY_KEYS.add(key.lower())
        conn.execute(f"SET {key} = {value_sql}")


def _build_literal_processors(dialect: Dialect) -> Dict[type, Any]:
    return {
        typ: type_engine.literal_processor(dialect=dialect)
        for typ, type_engine in TYPES.items()
    }


def _render_config_value(
    value: ConfigValue,
    processors: Dict[type, Any],
    string_processor: Any,
) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, (list, tuple)):
        items = (
            _render_config_value(item, processors, string_processor) for item in value
        )
        return f"[{', '.join(items)}]"

    if isinstance(value, os.PathLike):
        path = value.__fspath__()
        if isinstance(path, bytes):
            path = os.fsdecode(path)
        return string_processor(path)
    if isinstance(value, Decimal):
        return string_processor(str(value))
    if isinstance(value, timedelta):
        return string_processor(format_interval(value))

    process = None
    for typ, processor in processors.items():
        if isinstance(value, typ):
            process = processor
            break
    if process is None:
        return string_processor(str(value))
    return process(value)
