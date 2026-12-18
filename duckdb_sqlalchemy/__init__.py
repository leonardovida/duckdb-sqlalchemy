import decimal
import json
import os
import re
import sys
import time
import uuid
import warnings
import weakref
from collections import defaultdict, deque
from functools import lru_cache, partial
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as package_version
from threading import Lock
from types import SimpleNamespace
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Collection,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Set,
    Tuple,
    cast,
)

import duckdb
import sqlalchemy
from packaging.version import Version
from sqlalchemy import event, pool, text, util
from sqlalchemy import schema as sa_schema
from sqlalchemy import types as sqltypes
from sqlalchemy.dialects.postgresql import ENUM, UUID, insert
from sqlalchemy.dialects.postgresql.base import (
    PGCompiler,
    PGDDLCompiler,
    PGDialect,
    PGIdentifierPreparer,
    PGInspector,
    PGTypeCompiler,
)
from sqlalchemy.dialects.postgresql.psycopg2 import PGDialect_psycopg2
from sqlalchemy.engine.default import DefaultDialect, DefaultExecutionContext
from sqlalchemy.engine.url import URL as SAURL
from sqlalchemy.exc import (
    ArgumentError,
    CompileError,
    InvalidRequestError,
    NoSuchTableError,
    ProgrammingError,
)
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.sql import bindparam
from sqlalchemy.sql.compiler import IdentifierPreparer
from sqlalchemy.sql.elements import BindParameter, Cast, ColumnClause
from sqlalchemy.sql.selectable import CompoundSelect, Select, TableClause, TableSample

from ._arrow import DuckDBArrowResult
from ._bulk_insert import build_bulk_insert_data as _build_bulk_insert_data
from ._bulk_insert import has_bulk_insert_data_library as _has_bulk_insert_data_library
from ._bulk_insert import (
    infer_bulk_insert_column_keys as _infer_bulk_insert_column_keys,
)
from ._bulk_insert import pandas_rows_to_analyze as _pandas_rows_to_analyze
from ._checkpoint import checkpoint
from ._pool import (
    _default_pool_class_for_database,
    _looks_like_motherduck,
    _pool_class_from_override,
    _pool_override_from_url,
)
from ._prepared import quack_disconnect
from ._quack import QuackSession, checkout_quack, quack_config
from ._statements import (
    DISCONNECT_ERROR_PATTERNS,
    _dml_count_operation,
    _is_aborted_transaction_error,
    _is_idempotent_statement,
    _is_transient_error,
    _transaction_end,
)
from ._supports import SQLALCHEMY_2, SQLALCHEMY_VERSION, has_comment_support, processors
from ._validation import validate_extension_name
from .bulk import (
    copy_from_csv,
    copy_from_parquet,
    copy_from_rows,
    copy_to_parquet,
    insert_from_arrow,
)
from .capabilities import get_capabilities
from .config import apply_config, get_core_config, get_native_config
from .datatypes import (
    ISCHEMA_NAMES,
    DuckDBArray,
    DuckDBInteger,
    FixedArray,
    Map,
    Struct,
    TimestampTzNs,
    _process_decimal_bind,
    register_extension_types,
)
from .datatypes import Union as UnionType
from .motherduck import (
    DIALECT_QUERY_KEYS,
    MotherDuckURL,
    _normalize_config_aliases,
    append_query_to_database,
    create_engine_from_paths,
    create_motherduck_engine,
    has_explicit_motherduck_credential,
    move_path_query_to_database,
    split_database_and_url_config,
    stable_session_hint,
    stable_session_name,
    validate_motherduck_database_name,
)
from .olap import (
    md_access_tokens,
    md_cancel_flight_run,
    md_cancel_job_run,
    md_create_dive,
    md_create_flight,
    md_create_flight_from_github,
    md_create_guide,
    md_create_job,
    md_delete_dive,
    md_delete_flight,
    md_delete_guide,
    md_delete_job,
    md_flight_logs,
    md_flight_runs,
    md_flight_usage,
    md_flight_versions,
    md_flights,
    md_get_dive,
    md_get_dive_version,
    md_get_flight,
    md_get_flight_logs,
    md_get_flight_run,
    md_get_flight_version,
    md_get_guide,
    md_get_job,
    md_get_job_version,
    md_job_run_logs,
    md_job_runs,
    md_job_versions,
    md_jobs,
    md_list_dive_versions,
    md_list_dives,
    md_list_flight_runs,
    md_list_flight_versions,
    md_list_flights,
    md_list_github_installations,
    md_list_guide_versions,
    md_list_guides,
    md_run_flight,
    md_run_job,
    md_set_guide_access,
    md_update_dive_content,
    md_update_dive_metadata,
    md_update_dive_status,
    md_update_flight,
    md_update_flight_from_github,
    md_update_guide,
    md_update_guide_metadata,
    md_update_job,
    md_user_info,
    pragma_storage_info,
    prompt_jev,
    quack_query,
    read_csv,
    read_csv_auto,
    read_parquet,
    table_function,
)
from .url import URL, make_url

try:
    from sqlalchemy.dialects.postgresql import base as _pg_base
except ImportError:  # pragma: no cover - fallback for older SQLAlchemy
    _PGExecutionContext = DefaultExecutionContext
else:
    _PGExecutionContext = getattr(
        _pg_base, "PGExecutionContext", DefaultExecutionContext
    )

try:
    __version__ = package_version("duckdb-sqlalchemy")
except PackageNotFoundError:  # pragma: no cover - source tree import fallback
    __version__ = "2.0.1.6"
sqlalchemy_version = sqlalchemy.__version__

if TYPE_CHECKING or SQLALCHEMY_2:
    from sqlalchemy.engine.interfaces import ExecuteStyle
    from sqlalchemy.engine.reflection import (
        ObjectKind,
        ObjectScope,
        ReflectionDefaults,
        cache,
    )
else:
    from ._sqlalchemy14 import ObjectKind, ObjectScope, ReflectionDefaults, cache

_EMPTY_NAMED_TYPE_LOADER = SimpleNamespace(enums={}, domains={})
duckdb_version: str = duckdb.__version__
_capabilities = get_capabilities(duckdb_version)
supports_attach: bool = _capabilities.supports_attach
supports_user_agent: bool = _capabilities.supports_user_agent

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection, RowMapping
    from sqlalchemy.engine.interfaces import (  # noqa: F401
        IsolationLevel,
        ReflectedCheckConstraint,
        ReflectedForeignKeyConstraint,
        ReflectedIndex,
        ReflectedPrimaryKeyConstraint,
        ReflectedUniqueConstraint,
    )

    from .capabilities import DuckDBCapabilities

register_extension_types()


__all__ = [
    "Dialect",
    "QuackDialect",
    "ConnectionWrapper",
    "CursorWrapper",
    "DBAPI",
    "DuckDBEngineWarning",
    "insert",  # reexport of sqlalchemy.dialects.postgresql.insert
    "MotherDuckURL",
    "URL",
    "append_query_to_database",
    "create_engine_from_paths",
    "create_motherduck_engine",
    "make_url",
    "stable_session_hint",
    "stable_session_name",
    "table_function",
    "validate_motherduck_database_name",
    "read_parquet",
    "read_csv",
    "read_csv_auto",
    "pragma_storage_info",
    "quack_query",
    "md_user_info",
    "md_list_dives",
    "md_access_tokens",
    "md_list_guides",
    "md_get_guide",
    "md_create_guide",
    "md_update_guide",
    "md_update_guide_metadata",
    "md_set_guide_access",
    "md_list_guide_versions",
    "md_delete_guide",
    "prompt_jev",
    "md_create_flight",
    "md_create_flight_from_github",
    "md_list_flights",
    "md_list_github_installations",
    "md_flights",
    "md_get_flight",
    "md_update_flight",
    "md_update_flight_from_github",
    "md_delete_flight",
    "md_run_flight",
    "md_cancel_flight_run",
    "md_get_flight_run",
    "md_list_flight_runs",
    "md_flight_runs",
    "md_flight_usage",
    "md_get_flight_logs",
    "md_flight_logs",
    "md_list_flight_versions",
    "md_flight_versions",
    "md_get_flight_version",
    "md_create_job",
    "md_jobs",
    "md_get_job",
    "md_update_job",
    "md_delete_job",
    "md_run_job",
    "md_cancel_job_run",
    "md_job_runs",
    "md_job_run_logs",
    "md_job_versions",
    "md_get_job_version",
    "md_create_dive",
    "md_update_dive_metadata",
    "md_update_dive_status",
    "md_update_dive_content",
    "md_get_dive",
    "md_list_dive_versions",
    "md_get_dive_version",
    "md_delete_dive",
    "copy_from_parquet",
    "copy_from_csv",
    "copy_from_rows",
    "insert_from_arrow",
    "copy_to_parquet",
    "checkpoint",
]


_DUCKDB_CONNECTION_EXCEPTIONS: Tuple[type, ...] = tuple(
    cls
    for cls in (getattr(duckdb, "ConnectionException", None),)
    if isinstance(cls, type)
)


class DBAPI:
    # SQLAlchemy 1.4 lacks the numeric_dollar parameter style.
    paramstyle = "numeric_dollar" if SQLALCHEMY_2 else "qmark"
    apilevel = duckdb.apilevel
    threadsafety = duckdb.threadsafety

    # this is being fixed upstream to add a proper exception hierarchy
    Error = getattr(duckdb, "Error", RuntimeError)
    TransactionException = getattr(duckdb, "TransactionException", Error)
    ParserException = getattr(duckdb, "ParserException", Error)

    @staticmethod
    def Binary(x: Any) -> Any:
        return x


class DuckDBInspector(PGInspector):
    if not SQLALCHEMY_2:
        # Inspector gained these convenience methods in 2.0.
        def has_schema(self, schema_name: str, **kw: Any) -> bool:
            with self._operation_context() as conn:
                return self.dialect.has_schema(
                    conn, schema_name, info_cache=self.info_cache, **kw
                )

        def clear_cache(self) -> None:
            self.info_cache.clear()

    def get_enums(self, schema: Optional[str] = None) -> Any:
        """Return the user-defined ENUM types of ``schema`` (``"*"`` for all).

        Without a schema, the current database and schema are listed.
        """
        with self._operation_context() as conn:
            dialect = cast("Dialect", self.dialect)
            return dialect.get_enums(conn, schema, info_cache=self.info_cache)

    def get_triggers(
        self, table_name: str, schema: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        """List the triggers on a table, including DuckDB's SQL for each one."""
        with self._operation_context() as conn:
            dialect = cast("Dialect", self.dialect)
            return dialect.get_triggers(
                conn, table_name, schema, info_cache=self.info_cache
            )

    def get_check_constraints(
        self, table_name: str, schema: Optional[str] = None, **kw: Any
    ) -> Any:
        try:
            return super().get_check_constraints(table_name, schema, **kw)
        except NoSuchTableError:
            raise
        except Exception as e:
            raise NotImplementedError() from e


# DuckDBPyConnection calls that neither run SQL nor replace the open result.
# Every other call (execute, sql, table, from_query, read_parquet, values,
# ...) can run a statement or later run one through the relation it returns,
# so the wrapper buffers the pending result and counts it as transaction work.
_RESULT_PRESERVING_CONNECTION_METHODS = frozenset(
    {
        "array_type",
        "close",
        "cursor",
        "decimal_type",
        "disable_profiling",
        "dtype",
        "duplicate",
        "enable_profiling",
        "enum_type",
        "extract_statements",
        "fetchall",
        "fetchmany",
        "fetchone",
        "filesystem_is_registered",
        "get_profiling_information",
        "interrupt",
        "list_filesystems",
        "list_type",
        "map_type",
        "query_progress",
        "register_filesystem",
        "row_type",
        "sqltype",
        "string_type",
        "struct_type",
        "type",
        "union_type",
        "unregister_filesystem",
    }
)
# Cursor calls that read the open result in a form other than Python rows.
_NATIVE_RESULT_FETCH_METHODS = frozenset(
    {
        "arrow",
        "df",
        "fetch_arrow_reader",
        "fetch_arrow_table",
        "fetch_df",
        "fetch_df_chunk",
        "fetch_record_batch",
        "fetchdf",
        "fetchnumpy",
        "pl",
        "tf",
        "to_arrow_table",
        "to_arrow_reader",
        "torch",
    }
)
# The cursor calls among them that return an Arrow table or batch reader.
_ARROW_TABLE_FETCH_METHODS = frozenset({"fetch_arrow_table", "to_arrow_table"})
_ARROW_READER_FETCH_METHODS = frozenset(
    {"fetch_arrow_reader", "fetch_record_batch", "to_arrow_reader"}
)

# DuckDB 2.0 copies every row of a DB-API result to export it as Arrow, and
# builds the whole copy before the first batch of a reader. Only a relation
# from ``connection.sql()`` exports Arrow directly, so statements executed
# with ``duckdb_arrow=True`` run as relations there.
_ARROW_NEEDS_RELATION = Version(duckdb.__version__) >= Version("2.0.0.dev0")
# Relation methods that replace DB-API fetch names relations do not have.
_RELATION_FETCH_ALIASES = {"fetch_df": "df"}


# Tables and views with their comments, as one relation for reflection queries.
_DUCKDB_RELATION_COMMENTS = """(
    SELECT database_name, schema_name, table_name, comment, internal, temporary,
        'table' AS relation_kind
    FROM duckdb_tables()
    UNION ALL BY NAME
    SELECT database_name, schema_name, view_name AS table_name, comment, internal, temporary,
        'view' AS relation_kind
    FROM duckdb_views()
)"""


def _search_path_relation(
    entry: str, current_database: str, preparer: IdentifierPreparer
) -> Tuple[str, str]:
    parts = preparer.unformat_identifiers(entry.strip())
    if len(parts) == 2:
        return parts[0], parts[1]
    return current_database, parts[0]


def _strip_enclosing_parentheses(expression: str) -> str:
    """Drop parentheses that wrap all of ``expression``: ``(a > 0)`` -> ``a > 0``."""
    expression = expression.strip()
    while expression.startswith("(") and expression.endswith(")"):
        depth = 0
        quote: Optional[str] = None
        for index, char in enumerate(expression):
            if quote is not None:
                if char == quote:
                    quote = None
            elif char in "'\"":
                quote = char
            elif char == "(":
                depth += 1
            elif char == ")":
                depth -= 1
                if depth == 0 and index != len(expression) - 1:
                    return expression
        expression = expression[1:-1].strip()
    return expression


def _generated_column_expression(
    table_sql: str, column_name: str, data_type: str
) -> Optional[str]:
    """The expression of ``column_name`` in a CREATE TABLE statement, if generated.

    DuckDB writes generated columns as ``name TYPE GENERATED ALWAYS AS(expr)``,
    quoting the name only when it needs quotes.
    """
    marker = f" {data_type} GENERATED ALWAYS AS("
    quoted = '"' + column_name.replace('"', '""') + '"'
    for name in (quoted, column_name):
        for separator in ("(", ", "):
            start = table_sql.find(separator + name + marker)
            if start < 0:
                continue
            begin = start + len(separator + name + marker)
            depth = 1
            quote: Optional[str] = None
            for index in range(begin, len(table_sql)):
                char = table_sql[index]
                if quote is not None:
                    if char == quote:
                        quote = None
                elif char in ("'", '"'):
                    quote = char
                elif char == "(":
                    depth += 1
                elif char == ")":
                    depth -= 1
                    if depth == 0:
                        return table_sql[begin:index].strip()
            return None
    return None


class ConnectionWrapper:
    __c: duckdb.DuckDBPyConnection
    notices: List[str]
    # True (isolation_level="AUTOCOMMIT") makes begin() a no-op, so DuckDB
    # commits every statement on its own.
    autocommit = False
    closed = False

    def __init__(self, c: duckdb.DuckDBPyConnection) -> None:
        self.__c = c
        self._quack: Optional[QuackSession] = None
        self.notices = list()
        self._pending_cursor: Optional["weakref.ReferenceType[CursorWrapper]"] = None
        # Arrow reader handed out by a raw to_arrow_reader() call. It can
        # outlive its cursor, and DuckDB 2.0 refuses every statement, COMMIT
        # and ROLLBACK while it holds a partly read result.
        self._raw_reader: Optional["weakref.ReferenceType[Any]"] = None
        # Statements run since begin(); None outside a transaction begun here.
        self._transaction_statements: Optional[int] = None
        # True while DuckDB may still hold a result whose cursor was closed, or
        # dropped without being closed, before reading all of it.
        self._abandoned_result = False

    def cursor(self) -> "CursorWrapper":
        return CursorWrapper(self.__c, self)

    def _set_pending_cursor(self, cursor: Optional["CursorWrapper"]) -> None:
        self._pending_cursor = weakref.ref(cursor) if cursor is not None else None

    def _set_raw_reader(self, reader: Any) -> None:
        self._raw_reader = weakref.ref(reader)

    def _close_raw_reader(self) -> None:
        """Close a raw Arrow reader before another statement replaces its result.

        DuckDB 1.x silently discards the result, and DuckDB 2.0 raises until
        the reader is drained or closed. Closing it makes both behave alike,
        and later reads raise instead of returning rows of another query.
        """
        reader = self._raw_reader() if self._raw_reader is not None else None
        self._raw_reader = None
        if reader is not None:
            reader.close()

    def _buffer_pending_result(
        self, requester: Optional["CursorWrapper"] = None
    ) -> None:
        """Preserve the unread rows of another cursor before they are discarded.

        Every cursor shares one DuckDBPyConnection, which holds a single open
        result, so running a statement while iterating another result (an ORM
        lazy load inside a loop, for example) would silently truncate it. The
        rows the earlier cursor has not fetched yet are moved into Python memory
        instead. That costs memory proportional to the unread part of the
        result, including results fetched incrementally with ``yield_per``, but
        only when another statement actually runs before they are consumed.
        Results nothing references any more are skipped (weak reference).
        """
        pending = self._pending_cursor() if self._pending_cursor is not None else None
        if pending is not None and pending is not requester:
            pending._buffer_result()
        elif pending is None and self._pending_cursor is not None:
            # The cursor was dropped without being closed.
            self._abandoned_result = True
        self._pending_cursor = None
        # After buffering, which refuses to continue while a duckdb_arrow
        # batch reader still owns the result.
        self._close_raw_reader()

    def _discard_abandoned_result(self) -> None:
        """Drop the rest of a result that no cursor can read any more.

        A result stays unfinished when its cursor was closed, or dropped
        without being closed, after reading only part of it. ``execute()``
        replaces such a result, but DuckDB 2.0 refuses ``register()`` and
        running a relation until it is finished, and DuckDB 1.x cuts it short.
        An empty statement discards it the way the next statement would,
        without ``abort()``, which can fail an open transaction.

        Call it after ``_buffer_pending_result``. Results the dialect does not
        track, such as one from ``driver_connection.execute()``, are left alone.
        """
        if self._abandoned_result:
            self._abandoned_result = False
            self.__c.execute("")

    def begin(self) -> None:
        if not self.autocommit:
            self._begin()

    def _begin(self) -> None:
        self._buffer_pending_result()
        self.__c.begin()
        self._transaction_statements = 0

    def commit(self) -> None:
        try:
            self._buffer_pending_result()
        except BaseException:
            # SQLAlchemy treats the transaction as over once commit() raises,
            # and skips the reset rollback on pool checkin. End it here so the
            # next checkout does not inherit an open DuckDB transaction.
            try:
                self.rollback()
            except Exception:
                pass
            raise
        in_transaction = self._transaction_statements is not None
        self._transaction_statements = None
        if self._quack is not None:
            self._quack.clear_prepared_read()
            # After CONNECT, commit() checks the local transaction and does
            # nothing. An explicit COMMIT reaches the server. In AUTOCOMMIT
            # there is no remote transaction to finish.
            if in_transaction:
                self.__c.execute("COMMIT")
        else:
            self.__c.commit()

    def rollback(self) -> None:
        # Rolling back ends the unit of work, and it runs on every pool
        # checkin; buffering here would download the rest of any partly read
        # result. Forget the pending cursor instead.
        pending = self._pending_cursor() if self._pending_cursor is not None else None
        try:
            if pending is not None:
                pending.close()
            elif self._pending_cursor is not None:
                # The cursor was dropped without being closed.
                self._abandoned_result = True
        finally:
            self._pending_cursor = None
            self._transaction_statements = None
            self._close_raw_reader()
            if self._quack is not None:
                self._quack.clear_prepared_read()
            self.__c.rollback()

    def _end_transaction(self, *, commit: bool) -> None:
        """Run a raw COMMIT or ROLLBACK statement, as psycopg2 does.

        SQLAlchemy still has its transaction open afterwards, so the next
        DuckDB transaction begins right away and later writes stay in it.
        Without an open transaction (AUTOCOMMIT, for example) either
        statement does nothing, as the DuckDB ``commit()`` method does.
        """
        in_transaction = self._transaction_statements is not None
        if commit:
            self.commit()
        else:
            try:
                self.rollback()
            except duckdb.TransactionException as exc:
                if not _is_no_active_transaction_rollback(exc):
                    raise
        if in_transaction and not (self._quack is not None and self.autocommit):
            self._begin()

    def _count_statement(self) -> None:
        if self._transaction_statements is not None:
            self._transaction_statements += 1

    def __getattr__(self, name: str) -> Any:
        attribute = getattr(self.__c, name)
        if (
            name in _RESULT_PRESERVING_CONNECTION_METHODS
            or name in _NATIVE_RESULT_FETCH_METHODS
            or not callable(attribute)
        ):
            return attribute

        # Buffer only when the method is called: looking the name up, as
        # hasattr() does, must leave an open result alone.
        def call_native(*args: Any, **kwargs: Any) -> Any:
            self._buffer_pending_result()
            self._discard_abandoned_result()
            self._count_statement()
            if self._quack is not None:
                self._quack.clear_prepared_read()
            return attribute(*args, **kwargs)

        return call_native

    def close(self) -> None:
        pending = self._pending_cursor() if self._pending_cursor is not None else None
        try:
            if pending is not None:
                pending.close()
        finally:
            self._pending_cursor = None
            self._close_raw_reader()
            self.__c.close()
            self.closed = True


_REGISTER_NAME_KEYS = ("name", "view_name", "table")
_REGISTER_DATA_KEYS = ("df", "dataframe", "relation", "data")
_IGNORED_POSTGRES_CONFIG_SETTINGS = frozenset(
    {
        "extra_float_digits",
        "application_name",
        "standard_conforming_strings",
        "client_min_messages",
        "datestyle",
        "ssl_renegotiation_limit",
        "statement_timeout",
    }
)
_SET_POSTGRES_CONFIG_RE = re.compile(r"^set\s+(?:session\s+|local\s+)?(\w+)\b")
_SET_TRANSACTION_ISOLATION_RE = re.compile(
    r"^set\s+(?:session\s+characteristics\s+as\s+)?transaction\s+isolation\s+level\s+"
    r"(?:serializable|repeatable\s+read|read\s+committed|read\s+uncommitted)$"
)
_BEGIN_TRANSACTION_ISOLATION_RE = re.compile(
    r"^begin\s+(?:transaction\s+)?isolation\s+level\s+"
    r"(?:serializable|repeatable\s+read|read\s+committed|read\s+uncommitted)$"
)
_NO_ACTIVE_TRANSACTION_ROLLBACK = (
    "TransactionContext Error: cannot rollback - no transaction is active"
)


def _is_no_active_transaction_rollback(exc: BaseException) -> bool:
    return bool(exc.args) and exc.args[0] == _NO_ACTIVE_TRANSACTION_ROLLBACK


def _first_present_register_value(
    parameters: Mapping[str, Any], keys: Sequence[str]
) -> Optional[Any]:
    for key in keys:
        if key in parameters:
            return parameters[key]
    return None


def _parse_register_params(parameters: Optional[Any]) -> Tuple[str, Any]:
    if parameters is None:
        raise ValueError("register requires a view name and data")
    if isinstance(parameters, dict):
        view_name = _first_present_register_value(parameters, _REGISTER_NAME_KEYS)
        df = _first_present_register_value(parameters, _REGISTER_DATA_KEYS)
        if view_name is None or df is None:
            raise ValueError("register requires a view name and data (tuple or dict)")
        return view_name, df
    if isinstance(parameters, (list, tuple)) and len(parameters) == 2:
        return parameters[0], parameters[1]
    raise ValueError("register requires a view name and data (tuple or dict)")


class CursorWrapper:
    __c: duckdb.DuckDBPyConnection
    __connection_wrapper: "ConnectionWrapper"
    # rows fetchmany() returns without a size (DBAPI default: 1); set from the
    # duckdb_arraysize/arraysize execution options
    arraysize = 1

    def __init__(
        self, c: duckdb.DuckDBPyConnection, connection_wrapper: "ConnectionWrapper"
    ) -> None:
        self.__c = c
        self.__connection_wrapper = connection_wrapper
        # Rows moved out of the shared connection by _buffer_result.
        self._buffered_rows: Optional[deque] = None
        self._buffered_description: Any = None
        self._buffered_rowcount: int = -1
        # Rows changed by the last INSERT/UPDATE/DELETE/MERGE, which DuckDB
        # reports as a "Count" result while its own rowcount stays -1.
        self._dml_rowcount: Optional[int] = None
        self._is_dml_count = False
        # True once rows of the current result were read as Python tuples;
        # DuckDB then cannot return the rest of that result as Arrow.
        self._rows_fetched = False
        self._native_reader_active = False
        self._native_reader: Any = None
        # A reader handed out by a raw fetch_record_batch()/to_arrow_reader()
        # call owns the rest of the result, so there is nothing to buffer.
        self._raw_reader_handed_out = False
        # Set when buffering this result failed; later fetches re-raise it
        # instead of reading whatever result the connection holds next.
        self._buffer_error: Optional[BaseException] = None
        # Set by the execution context when the statement should run as a
        # relation (see _ARROW_NEEDS_RELATION). The relation is held in
        # ``_relation`` until its result is read. A statement that only reads
        # has not run yet at that point: DuckDB runs it on every read, so it
        # is read exactly once and then dropped.
        self._relation_requested = False
        self._relation: Any = None
        # True once this cursor's result was read from a relation. Errors a
        # DB-API execute() would have raised then surface on that read.
        self._relation_read = False
        # SQLAlchemy needs rows for implicit defaults and insertmanyvalues.
        # Keep DuckDB's Arrow export alongside those rows for the caller.
        self._returning_arrow_batches: Optional[List[Tuple[List[Any], Any]]] = None

    def _clear_result(self) -> None:
        self.__c.execute("")

    def _before_execute(self) -> None:
        if self._native_reader_active:
            raise InvalidRequestError(
                "Consume or close the Arrow batch reader before executing another statement"
            )
        self.__connection_wrapper._buffer_pending_result(self)
        # The statement about to run replaces whatever result is left.
        self.__connection_wrapper._abandoned_result = False
        self._relation = None
        self._relation_read = False
        self._buffered_rows = None
        self._buffered_description = None
        self._dml_rowcount = None
        self._is_dml_count = False
        self._rows_fetched = False
        self._raw_reader_handed_out = False
        self._buffer_error = None

    def _capture_dml_rowcount(self, statement: str) -> bool:
        """Read the "Count" result of a DML statement into ``rowcount``.

        The count row stays readable, buffered like any other result. A
        RETURNING clause yields its own columns instead, so it is left alone.
        """
        description = getattr(self, "description", None)
        if not description or len(description) != 1 or description[0][0] != "Count":
            return False
        if _dml_count_operation(statement) is None:
            return False
        rows = self.__c.fetchall()
        if len(rows) == 1 and isinstance(rows[0][0], int):
            self._dml_rowcount = rows[0][0]
        self._store_buffered_result(rows, description, -1)
        self._is_dml_count = True
        return True

    def _execute_relation(self, statement: str, parameters: Any) -> None:
        # A relation cannot run while the connection holds an unfinished
        # DB-API result.
        self._clear_result()
        if parameters is None:
            self._relation = self.__c.sql(statement)
        else:
            self._relation = self.__c.sql(statement, params=parameters)

    def _take_relation(self) -> Tuple[Any, Any]:
        """Stop tracking the relation and return it with its description."""
        relation = self._relation
        description = self.description
        self._relation = None
        self._relation_read = True
        return relation, description

    def _materialize_relation(self) -> None:
        """Read the relation into Python rows, for row fetches and buffering."""
        relation, description = self._take_relation()
        try:
            rows = relation.fetchall()
            if self._returning_arrow_batches is not None:
                # INSERT ... RETURNING ran when the relation was created, and
                # DuckDB keeps its rows, so this second read runs nothing.
                self._returning_arrow_batches.append(
                    (rows, _relation_arrow_table(relation))
                )
        except BaseException as exc:
            self._store_buffered_result([], description, -1)
            self._buffer_error = exc
            self._result_consumed()
            raise
        self._store_buffered_result(rows, description, -1)
        # The rows now live in this cursor, so the connection has no open result.
        self._result_consumed()

    def _after_execute(self) -> None:
        if self._relation is not None or getattr(self, "description", None) is not None:
            self.__connection_wrapper._set_pending_cursor(self)

    def _buffer_result(self) -> None:
        """Fetch this cursor's unread rows before another statement replaces them."""
        if self._native_reader_active:
            raise InvalidRequestError(
                "Consume or close the Arrow batch reader before executing another statement"
            )
        if self._relation is not None:
            self._materialize_relation()
            return
        description = self.description
        rowcount = self.__c.rowcount
        if self._raw_reader_handed_out:
            self._store_buffered_result([], description, rowcount)
            return
        try:
            rows = self.__c.fetchall()
        except BaseException as exc:
            self._store_buffered_result([], description, rowcount)
            self._buffer_error = exc
            raise
        self._store_buffered_result(rows, description, rowcount)

    def _raise_buffer_error(self) -> None:
        if self._buffer_error is not None:
            raise InvalidRequestError(
                "This result could not be read to the end before another "
                "statement ran on the connection"
            ) from self._buffer_error

    def _store_buffered_result(
        self, rows: Iterable[Tuple[Any, ...]], description: Any, rowcount: int
    ) -> None:
        """Keep buffered rows together with their original result metadata."""
        self._buffered_rows = deque(rows)
        self._buffered_description = description
        self._buffered_rowcount = rowcount

    def _result_consumed(self, *, abandoned: bool = False) -> None:
        pending = self.__connection_wrapper._pending_cursor
        if pending is not None and pending() is self:
            self.__connection_wrapper._set_pending_cursor(None)
            if abandoned:
                self.__connection_wrapper._abandoned_result = True

    def executemany(
        self,
        statement: str,
        parameters: Optional[List[Dict]] = None,
        context: Optional[Any] = None,
    ) -> None:
        if not parameters:
            params = []
        elif isinstance(parameters, list):
            params = parameters
        else:
            params = list(parameters)
        self._before_execute()
        self.__connection_wrapper._count_statement()
        quack = self.__connection_wrapper._quack
        if quack is not None:
            quack.execute(self.__c, statement, params, many=True)
        else:
            self.__c.executemany(statement, params)
        if self._capture_dml_rowcount(statement):
            # DuckDB exposes only the final count for executemany, not a total.
            self._dml_rowcount = None
        else:
            self._after_execute()

    def execute(
        self,
        statement: str,
        parameters: Optional[Tuple] = None,
        context: Optional[Any] = None,
    ) -> None:
        self._before_execute()
        norm = statement.strip().lower().rstrip(";")
        # A raw COMMIT or ROLLBACK (ipython-sql sends COMMIT) ends DuckDB's
        # transaction behind SQLAlchemy's back; keep the two in step.
        if command := _transaction_end(norm):
            self.__connection_wrapper._end_transaction(
                commit=command in {"commit", "end"}
            )
            return
        if _BEGIN_TRANSACTION_ISOLATION_RE.fullmatch(norm):
            self.__connection_wrapper._begin()
            if self.__connection_wrapper._quack is not None:
                self.__connection_wrapper._count_statement()
            return
        self.__connection_wrapper._count_statement()
        if _SET_TRANSACTION_ISOLATION_RE.fullmatch(norm):
            self._clear_result()
        elif _is_ignored_postgres_config_set(norm):
            self._clear_result()
        elif norm.startswith("register"):
            if self.__connection_wrapper._quack is not None:
                raise InvalidRequestError(
                    "Cannot register client data in a Quack session"
                )
            view_name, df = _parse_register_params(parameters)
            # register() is not execute(): DuckDB 2.0 refuses it while an
            # earlier result is unfinished.
            self._clear_result()
            self.__c.register(view_name, df)
            self._clear_result()
            return
        else:
            if norm == "show transaction isolation level":
                statement = "select 'read committed' as transaction_isolation"
                parameters = None
            elif norm == "show standard_conforming_strings":
                statement = "select 'on' as standard_conforming_strings"
                parameters = None
            quack = self.__connection_wrapper._quack
            if quack is not None:
                # Retain the original SQL below for DML counts, including
                # UPDATE/DELETE version checks and RETURNING.
                if quack.execute(self.__c, statement, parameters):
                    # SQLAlchemy skips begin() in AUTOCOMMIT. A user's BEGIN
                    # still needs a remote COMMIT. Count the BEGIN itself so
                    # a retry never replaces this caller-owned transaction.
                    self.__connection_wrapper._transaction_statements = 1
            elif self._relation_requested and (
                self._returning_arrow_batches is not None
                or _dml_count_operation(norm) is None
            ):
                self._execute_relation(statement, parameters)
            elif parameters is None:
                self.__c.execute(statement)
            else:
                self.__c.execute(statement, parameters)
        if self._relation is None and self._capture_dml_rowcount(norm):
            return
        self._after_execute()

    @property
    def connection(self) -> Any:
        return self.__connection_wrapper

    def close(self) -> None:
        if self._native_reader is not None:
            self._native_reader.close()
        # Preserve an exhausted result so an old cursor cannot read a new query.
        description, rowcount = self.description, self.rowcount
        self._relation = None
        self._store_buffered_result([], description, rowcount)
        # Still pending means DuckDB may hold rows this cursor never read.
        self._result_consumed(abandoned=True)

    @property
    def description(self) -> Any:
        # DuckDB reconstructs the descriptor tuples on every access. Reuse
        # them through result setup, buffering and close for this execution.
        if self._buffered_rows is not None or self._buffered_description is not None:
            return self._buffered_description
        source = self._relation if self._relation is not None else self.__c
        desc = source.description
        if desc is None:
            return None
        fixed = []
        for col in desc:
            if len(col) >= 2:
                type_code = col[1]
                try:
                    hash(type_code)
                except TypeError:
                    col = (col[0], str(type_code), *col[2:])
            fixed.append(col)
        self._buffered_description = fixed
        return fixed

    if not SQLALCHEMY_2:

        @description.setter
        def description(self, value: Any) -> None:
            # Superset 6.1 writes back the original description after fetchall.
            # We already retain it. Never let a caller replace the metadata,
            # including restoring a stale description after another execute.
            if value is not self._buffered_description:
                raise AttributeError("cursor description is read-only")

    @property
    def rowcount(self) -> int:
        if self._dml_rowcount is not None:
            return self._dml_rowcount
        if self._buffered_rows is not None:
            return self._buffered_rowcount
        if self._relation is not None:
            return -1
        return self.__c.rowcount

    def _dml_count_arrow(self, *args: Any, reader: bool, **kwargs: Any) -> Any:
        """Return the buffered "Count" row of a DML statement as Arrow.

        ``_capture_dml_rowcount`` reads that row into Python to set
        ``rowcount``. DuckDB reports it as one BIGINT column, so the Arrow
        table matches what DuckDB itself would have exported.
        """
        import pyarrow as pa

        assert self._buffered_rows is not None
        counts = [row[0] for row in self._buffered_rows]
        self._buffered_rows.clear()
        self._rows_fetched = True
        name = self._buffered_description[0][0]
        table = pa.table({name: pa.array(counts, type=pa.int64())})
        if not reader:
            return table
        batch_size = args[0] if args else next(iter(kwargs.values()), None)
        return pa.RecordBatchReader.from_batches(
            table.schema, table.to_batches(max_chunksize=batch_size)
        )

    def __getattr__(self, name: str) -> Any:
        if self._buffered_rows is not None and name in _NATIVE_RESULT_FETCH_METHODS:
            if self._is_dml_count and name in _ARROW_TABLE_FETCH_METHODS:
                return partial(self._dml_count_arrow, reader=False)
            if self._is_dml_count and name in _ARROW_READER_FETCH_METHODS:
                return partial(self._dml_count_arrow, reader=True)
            raise NotImplementedError(
                f"{name}() is unavailable: another statement ran on this connection "
                "before the result was consumed, so its remaining rows were "
                "buffered as Python tuples"
            )
        if self._relation is not None and name in _NATIVE_RESULT_FETCH_METHODS:
            method = getattr(
                self._relation, _RELATION_FETCH_ALIASES.get(name, name), None
            )
            if method is None:
                raise NotImplementedError(
                    f"{name}() is unavailable for a statement executed with "
                    "duckdb_arrow=True on this DuckDB version. Use df(), "
                    "to_arrow_table() or to_arrow_reader(), or execute the "
                    "statement without duckdb_arrow"
                )
        else:
            method = getattr(self.__c, name)
        if name not in _NATIVE_RESULT_FETCH_METHODS:
            if (
                callable(method)
                and name not in _RESULT_PRESERVING_CONNECTION_METHODS
                # begin(), commit() and rollback() stay DuckDB's own.
                and not hasattr(ConnectionWrapper, name)
            ):
                # Every cursor is the same DuckDB connection, so a raw call
                # here replaces the open result like one on the connection.
                # Buffer only when it is called: looking the name up, as
                # hasattr() does, must leave an open result alone.
                connection_wrapper = self.__connection_wrapper

                def call_through_connection(*args: Any, **kwargs: Any) -> Any:
                    return getattr(connection_wrapper, name)(*args, **kwargs)

                return call_through_connection
            return method

        def fetch_native(*args: Any, **kwargs: Any) -> Any:
            if self._buffered_rows is not None:
                raise NotImplementedError(
                    "Native results are unavailable after buffering"
                )
            if self._native_reader_active:
                raise InvalidRequestError(
                    "An Arrow batch reader already owns this result"
                )
            if self._relation is not None:
                # Reading the relation again would run the statement again,
                # so this read is its only one.
                _, description = self._take_relation()
                self._rows_fetched = True
                self._store_buffered_result([], description, -1)
                try:
                    value = method(*args, **kwargs)
                except BaseException:
                    # Nothing is left on the connection for this cursor.
                    self._result_consumed()
                    raise
                if hasattr(value, "read_next_batch"):
                    # The reader owns the result until something closes it.
                    self._raw_reader_handed_out = True
                    self.__connection_wrapper._set_raw_reader(value)
                else:
                    self._result_consumed()
                return value
            value = method(*args, **kwargs)
            self._rows_fetched = True
            if hasattr(value, "read_next_batch"):
                self._raw_reader_handed_out = True
                self.__connection_wrapper._set_raw_reader(value)
                return value
            if name != "fetch_df_chunk":
                self._store_buffered_result([], self.description, self.rowcount)
                self._result_consumed()
            return value

        return fetch_native

    def fetchone(self) -> Optional[Tuple[Any, ...]]:
        if self._native_reader_active:
            raise InvalidRequestError("An Arrow batch reader already owns this result")
        if self._relation is not None:
            self._rows_fetched = True
            self._materialize_relation()
        if self._buffered_rows is not None:
            self._raise_buffer_error()
            return self._buffered_rows.popleft() if self._buffered_rows else None
        self._rows_fetched = True
        row = self.__c.fetchone()
        if row is None:
            self._store_buffered_result([], self.description, self.__c.rowcount)
            self._result_consumed()
        return row

    def fetchall(self) -> List:
        if self._native_reader_active:
            raise InvalidRequestError("An Arrow batch reader already owns this result")
        if self._relation is not None:
            self._rows_fetched = True
            self._materialize_relation()
        if self._buffered_rows is not None:
            self._raise_buffer_error()
            rows = list(self._buffered_rows)
            self._buffered_rows.clear()
            return rows
        self._rows_fetched = True
        rows = self.__c.fetchall()
        self._store_buffered_result([], self.description, self.__c.rowcount)
        self._result_consumed()
        return rows

    def fetchmany(self, size: Optional[int] = None) -> List:
        if self._native_reader_active:
            raise InvalidRequestError("An Arrow batch reader already owns this result")
        count = self.arraysize if size is None else size
        if self._relation is not None:
            self._rows_fetched = True
            self._materialize_relation()
        if self._buffered_rows is not None:
            self._raise_buffer_error()
            buffered = self._buffered_rows
            return [buffered.popleft() for _ in range(min(count, len(buffered)))]
        self._rows_fetched = True
        rows = self.__c.fetchmany(count)
        if not rows and count != 0:
            self._store_buffered_result([], self.description, self.__c.rowcount)
            self._result_consumed()
        return rows


def _is_ignored_postgres_config_set(statement: str) -> bool:
    match = _SET_POSTGRES_CONFIG_RE.match(statement)
    if match is None:
        return False
    return match.group(1) in _IGNORED_POSTGRES_CONFIG_SETTINGS


class DuckDBEngineWarning(Warning):
    pass


_RESERVED_WORDS_LOCK = Lock()


@lru_cache()
def _load_reserved_words() -> frozenset[str]:
    return frozenset(
        keyword_name
        for (keyword_name,) in duckdb.cursor()
        .execute(
            # type_function keywords (at, by, semi, ...) are not valid bare
            # column or table names either.
            "select keyword_name from duckdb_keywords()"
            " where keyword_category in ('reserved', 'type_function')"
        )
        .fetchall()
    )


def _get_reserved_words() -> frozenset[str]:
    with _RESERVED_WORDS_LOCK:
        return _load_reserved_words()


def _normalize_execution_options(execution_options: Dict[str, Any]) -> Dict[str, Any]:
    if execution_options.get("duckdb_arrow") and execution_options.get(
        "stream_results"
    ):
        # SQLAlchemy's row streaming strategy fetches a tuple during setup.
        # Leave the cursor untouched for Arrow and let batches() size reads.
        execution_options = {**execution_options, "stream_results": False}
    if (
        "duckdb_insertmanyvalues_page_size" in execution_options
        and "insertmanyvalues_page_size" not in execution_options
    ):
        execution_options = dict(execution_options)
        warnings.warn(
            "`duckdb_insertmanyvalues_page_size` is deprecated; use "
            "`insertmanyvalues_page_size` instead.",
            DeprecationWarning,
            stacklevel=3,
        )
        execution_options["insertmanyvalues_page_size"] = execution_options[
            "duckdb_insertmanyvalues_page_size"
        ]
    return execution_options


class DuckDBExecutionContext(_PGExecutionContext):
    def pre_exec(self) -> None:
        super().pre_exec()
        cursor = getattr(self, "cursor", None)
        if isinstance(cursor, CursorWrapper):
            arrow = bool(self.execution_options.get("duckdb_arrow"))
            if arrow and cursor.connection._quack is not None:
                raise InvalidRequestError(
                    "DuckDB cannot export Arrow results while CONNECT-ed. "
                    "Disable duckdb_arrow for Quack."
                )
            # SQLAlchemy consumes implicit RETURNING rows for generated
            # primary keys and return_defaults(), including single writes.
            # A write relation provides both those rows and typed Arrow
            # without executing the statement twice, even on DuckDB 1.x.
            needs_rows = arrow and (
                self._is_implicit_returning
                or (
                    not SQLALCHEMY_2
                    and self.executemany
                    and bool(getattr(self.compiled, "returning", None))
                )
                or (
                    SQLALCHEMY_2
                    and self.execute_style is ExecuteStyle.INSERTMANYVALUES
                    and bool(getattr(self.compiled, "effective_returning", None))
                )
            )
            cursor._relation_requested = (_ARROW_NEEDS_RELATION and arrow) or needs_rows
            cursor._returning_arrow_batches = [] if needs_rows else None

    @classmethod
    def _init_compiled(
        cls,
        dialect: "Dialect",
        connection: Any,
        dbapi_connection: Any,
        execution_options: Dict[str, Any],
        compiled: Any,
        parameters: Any,
        invoked_statement: Any,
        extracted_parameters: Any,
        cache_hit: Any = None,
        **kwargs: Any,
    ) -> Any:
        execution_options = _normalize_execution_options(execution_options)
        context = super()._init_compiled(
            dialect,
            connection,
            dbapi_connection,
            execution_options,
            compiled,
            parameters,
            invoked_statement,
            extracted_parameters,
            cache_hit,
            **kwargs,
        )
        if (
            SQLALCHEMY_2
            and context.execute_style is ExecuteStyle.INSERTMANYVALUES
            and dialect._routes_insertmanyvalues_to_register(context)
        ):
            context.execute_style = ExecuteStyle.EXECUTEMANY
        return context

    @classmethod
    def _init_statement(
        cls,
        dialect: "Dialect",
        connection: Any,
        dbapi_connection: Any,
        execution_options: Dict[str, Any],
        statement: str,
        parameters: Any,
    ) -> Any:
        execution_options = _normalize_execution_options(execution_options)
        return super()._init_statement(
            dialect,
            connection,
            dbapi_connection,
            execution_options,
            statement,
            parameters,
        )

    def get_insert_default(self, column: Any) -> Any:
        # PostgreSQL truncates generated SERIAL names and older releases
        # interpolate schema names directly into the nextval literal. Use
        # the same full sequence name and quoting as DuckDB's DDL.
        if not _column_needs_implicit_sequence(column):
            return super().get_insert_default(column)
        preparer = self.identifier_preparer
        qualified = preparer.quote(_implicit_sequence_name(column))
        schema = self.connection.schema_for_object(column.table)
        if schema:
            qualified = f"{preparer.quote_schema(schema)}.{qualified}"
        literal = self.dialect.statement_compiler(
            self.dialect, None
        ).render_literal_value(qualified, sqltypes.String())
        return self._execute_scalar(f"select nextval({literal})", column.type)

    def _setup_result_proxy(self) -> Any:
        arraysize = self.execution_options.get("duckdb_arraysize")
        if arraysize is None:
            arraysize = self.execution_options.get("arraysize")
        cursor = getattr(self, "cursor", None)
        if arraysize is not None and hasattr(cursor, "arraysize"):
            cursor.arraysize = arraysize
        if (
            cursor is not None
            and getattr(cursor, "_is_dml_count", False)
            and (self.isinsert or self.isupdate or self.isdelete)
        ):
            # Count is DuckDB's DML acknowledgement, not a RETURNING result.
            # Preserve rowcount while following SQLAlchemy's non-row contract.
            cursor._buffered_description = None
            cursor._buffered_rows.clear()
            cursor._result_consumed()
        if (
            cursor is not None
            and not getattr(cursor, "_is_dml_count", False)
            and (self.isinsert or self.isupdate or self.isdelete)
            and getattr(self.compiled, "returning", None)
        ):
            # Native RETURNING rowcount is -1. Materialize its write result
            # so ORM version checks can verify affected rows on SQLAlchemy 2.0.
            returning_rows = getattr(self, "_insertmanyvalues_rows", None)
            if not SQLALCHEMY_2 and self.executemany:
                returning_rows = cursor._buffered_rows
            if returning_rows is not None:
                self._rowcount = len(returning_rows)
                batches = getattr(cursor, "_returning_arrow_batches", None)
                if self.execution_options.get("duckdb_arrow") and batches:
                    self._duckdb_returning_arrow = _returning_arrow_table(
                        batches,
                        returning_rows,
                        getattr(self, "_num_sentinel_cols", 0),
                    )
                elif self.execution_options.get("duckdb_arrow"):
                    self._duckdb_returning_arrow = _rows_to_arrow(
                        returning_rows, cursor.description
                    )
            elif (
                self.execution_options.get("duckdb_arrow")
                and not self._is_implicit_returning
            ):
                fetch_arrow = getattr(cursor, "to_arrow_table", None)
                if fetch_arrow is None:
                    fetch_arrow = cursor.fetch_arrow_table
                arrow_table = fetch_arrow()
                self._duckdb_returning_arrow = arrow_table
                cursor._store_buffered_result(
                    (), cursor.description, arrow_table.num_rows
                )
                self._rowcount = arrow_table.num_rows
            else:
                cursor._buffer_result()
                self._rowcount = len(cursor._buffered_rows)
                if self.execution_options.get("duckdb_arrow"):
                    # Leave the Python rows for SQLAlchemy's default handling.
                    self._duckdb_returning_arrow = cursor._returning_arrow_batches[0][1]
            cursor._dml_rowcount = self._rowcount
            cursor._result_consumed()
        result = super()._setup_result_proxy()
        if self.execution_options.get("duckdb_arrow") and getattr(
            result, "returns_rows", False
        ):
            arrow_result = DuckDBArrowResult(result)
            returning_arrow = getattr(self, "_duckdb_returning_arrow", None)
            if returning_arrow is not None:
                arrow_result._arrow = returning_arrow
                result.close()
            return arrow_result
        return result


def _rows_to_arrow(rows: Sequence[Sequence[Any]], description: Any) -> Any:
    """Arrow from Python rows, with types inferred from the values.

    Only a fallback: prefer Arrow that DuckDB exports itself, which keeps the
    column types and holds values such as HUGEINT that do not fit int64.
    """
    import pyarrow as pa

    names = [column[0] for column in description or ()]
    columns = list(zip(*rows)) if rows else [()] * len(names)
    return pa.Table.from_arrays([pa.array(list(c)) for c in columns], names=names)


def _relation_arrow_table(relation: Any) -> Any:
    """Read a relation as an Arrow table, under this DuckDB version's name."""
    for name in ("to_arrow_table", "fetch_arrow_table", "arrow"):
        fetch = getattr(relation, name, None)
        if fetch is not None:
            table = fetch()
            return table.read_all() if hasattr(table, "read_all") else table
    raise NotImplementedError("Arrow results are not available on this relation")


def _returning_arrow_table(
    batches: Sequence[Tuple[Sequence[Any], Any]],
    rows: Sequence[Any],
    num_sentinel_cols: int,
) -> Any:
    """Join the Arrow tables of RETURNING batches in the order of ``rows``.

    SQLAlchemy may sort each batch into parameter order and keeps the row
    objects it read, so their positions give the order of the table rows.
    Sentinel columns it added to RETURNING are dropped, as from the rows.
    """
    import pyarrow as pa

    table = pa.concat_tables([batch_table for _, batch_table in batches])
    # SQLAlchemy only reorders rows when it added sentinel columns.
    if not num_sentinel_cols:
        return table
    position = {
        id(row): index
        for index, row in enumerate(
            row for batch_rows, _ in batches for row in batch_rows
        )
    }
    order = [position.get(id(row)) for row in rows]
    if (
        len(order) == table.num_rows
        and None not in order
        and order != list(range(len(order)))
    ):
        table = table.take(order)
    return table.select(list(range(table.num_columns - num_sentinel_cols)))


def _apply_motherduck_defaults(config: Dict[str, Any], database: Optional[str]) -> None:
    if _looks_like_motherduck(database) and not has_explicit_motherduck_credential(
        database, config
    ):
        token = os.getenv("MOTHERDUCK_TOKEN") or os.getenv("motherduck_token")
        if token:
            config["motherduck_token"] = token

    if "motherduck_token" in config and not isinstance(config["motherduck_token"], str):
        raise TypeError("motherduck_token must be a string")


def _normalize_motherduck_config(config: Dict[str, Any]) -> None:
    _normalize_config_aliases(config)


def _pop_application_name(config: Dict[str, Any]) -> Optional[str]:
    application_name = config.pop("application_name", None)
    if application_name is None:
        return None
    return str(application_name)


def _prepare_connection_params(
    cparams: Dict[str, Any],
) -> Tuple[Dict[str, Any], Optional[str]]:
    config = dict(cparams.get("config", {}))
    cparams["config"] = config
    config.update(cparams.pop("url_config", {}))
    for key, value in config.items():
        # Repeated URL query keys arrive as tuples. DuckDB takes lists.
        if isinstance(value, tuple):
            config[key] = list(value)
    for key in DIALECT_QUERY_KEYS:
        config.pop(key, None)
    if cparams.get("database") in {None, ""}:
        cparams["database"] = ":memory:"
    _apply_motherduck_defaults(config, cparams.get("database"))
    cparams["database"] = move_path_query_to_database(cparams.get("database"), config)
    _normalize_motherduck_config(config)
    application_name = _pop_application_name(config)
    # With no settings to partition, avoid opening a throwaway database to
    # enumerate duckdb_settings() on the first connection.
    if not config:
        return {}, application_name
    if _looks_like_motherduck(cparams["database"]):
        core_keys = get_core_config()
    else:
        # Without the motherduck extension loaded, connect() rejects its
        # settings. SET them after preload_extensions instead, under the
        # setting names the extension registers.
        if "token" in config:
            config.setdefault("motherduck_token", config.pop("token"))
        config.pop("dbinstance_inactivity_ttl", None)
        core_keys = get_native_config()
    ext = {k: config.pop(k) for k in list(config) if k not in core_keys}
    return ext, application_name


def _redacted_connect_error(exc: TypeError, cparams: Dict[str, Any]) -> TypeError:
    # pybind11 appends "Invoked with: kwargs: ..." to the message, which
    # echoes config values such as motherduck_token. Keep only the signature.
    message = str(exc).split("Invoked with", 1)[0].rstrip()
    return TypeError(
        f"{message}\nduckdb.connect() received the arguments "
        f"{sorted(cparams)} (values hidden). Pass DuckDB settings through "
        'connect_args={"config": {...}} or the URL query.'
    )


class DuckDBIdentifierPreparer(PGIdentifierPreparer):
    def __init__(self, dialect: "Dialect", **kwargs: Any) -> None:
        super().__init__(dialect, **kwargs)
        # A new set: updating the inherited one would change PostgreSQL's.
        self.reserved_words = set(self.reserved_words) | _get_reserved_words()

    def _separate(self, name: Optional[str]) -> Tuple[Optional[Any], Optional[str]]:
        """
        Get database name and schema name from schema if it contains a database name
            Format:
              <db_name>.<schema_name>
              Components may be double quoted to preserve spaces, dots, or quotes.
        """
        if name is None:
            return None, None
        if getattr(name, "quote", None) is True:
            # quoted_name(..., quote=True) is one identifier, dots included.
            return None, name
        identifiers = self.unformat_identifiers(name)
        if len(identifiers) == 1:
            return None, identifiers[0]
        if len(identifiers) == 2:
            return identifiers[0], identifiers[1]
        raise ValueError(
            "DuckDB schema names must contain at most a database and schema"
        )

    def format_schema(self, name: str) -> str:
        """Prepare a quoted schema name."""
        database_name, schema_name = self._separate(name)
        if database_name is None or schema_name is None:
            if getattr(name, "quote", None) is not None or schema_name is None:
                # keeps explicit quoting, e.g. schema_translate_map placeholders
                return self.quote(name)
            # quote the unquoted form so '"my.schema"' is not quoted twice
            return self.quote(schema_name)
        return ".".join(self.quote(str(_n)) for _n in [database_name, schema_name])

    def quote_schema(self, schema: str, force: Any = None) -> str:
        """
        Conditionally quote a schema name.

        :param schema: string schema name
        :param force: unused
        """
        return self.format_schema(schema)


def _column_needs_implicit_sequence(column: Any) -> bool:
    """Columns that PostgreSQL would render as SERIAL/BIGSERIAL.

    DuckDB has no SERIAL type, so these columns are backed by an explicitly
    created sequence instead (see :class:`DuckDBDDLCompiler` and the
    ``before_create``/``after_drop`` hooks below).
    """
    table = getattr(column, "table", None)
    if table is None:
        return False
    if not column.primary_key or column is not table._autoincrement_column:
        return False
    if column.default is not None and not (
        isinstance(column.default, sa_schema.Sequence) and column.default.optional
    ):
        return False
    if column.server_default is not None and not isinstance(
        column.server_default, sa_schema.Identity
    ):
        return False
    identity = getattr(column, "identity", None)
    if identity is not None and (
        any(
            getattr(identity, option, None) is not None
            for option in ("start", "increment", "minvalue", "maxvalue", "cache")
        )
        or any(
            getattr(identity, option, None)
            for option in (
                "always",
                "nominvalue",
                "nomaxvalue",
                "cycle",
                "order",
                "on_null",
            )
        )
    ):
        raise CompileError(
            "DuckDB cannot honor Identity options; use an explicit Sequence"
        )
    return True


def _sequence_name_option(column: Any) -> Optional[str]:
    """The sequence name a column chose with ``duckdb_sequence_name``, if any."""
    return column.dialect_options["duckdb"]["sequence_name"]


def _implicit_sequence_name(column: Any) -> str:
    """The unqualified name of the sequence backing an implicit-sequence column.

    ``duckdb_sequence_name`` chooses it. Otherwise it is ``<table>_<column>_seq``,
    the name PostgreSQL gives a SERIAL column's sequence.
    """
    name = _sequence_name_option(column)
    if name is None:
        return f"{column.table.name}_{column.name}_seq"
    return name


def _implicit_sequence_ddl_name(
    preparer: IdentifierPreparer,
    column: Any,
    schema_translate_map: Optional[Mapping[Any, Any]] = None,
) -> str:
    name = preparer.quote(_implicit_sequence_name(column))
    schema = preparer.schema_for_object(column.table)
    if not schema:
        return name
    prefix = preparer.quote_schema(schema)
    if schema_translate_map:
        # DDL is compiled per execution. Resolve the schema before quoting
        # nextval's string argument so apostrophes in the physical name are
        # escaped and SQLAlchemy never receives a placeholder in a literal.
        prefix = preparer._render_schema_translates(prefix, dict(schema_translate_map))
    return f"{prefix}.{name}"


def _uses_reflected_implicit_sequence(
    preparer: IdentifierPreparer,
    column: Any,
    schema_translate_map: Optional[Mapping[Any, Any]] = None,
) -> bool:
    """Whether a reflected default is ``nextval`` of this column's implicit sequence.

    A table reflected from DuckDB keeps that default instead of the implicit
    sequence, so creating it elsewhere must create the sequence too.
    """
    server_default = column.server_default
    arg = getattr(server_default, "arg", None)
    if not isinstance(server_default, sa_schema.DefaultClause) or arg is None:
        return False
    default = arg if isinstance(arg, str) else getattr(arg, "text", None)
    if not isinstance(default, str):
        return False
    name = _implicit_sequence_ddl_name(preparer, column, schema_translate_map).replace(
        "'", "''"
    )
    return default.strip() == f"nextval('{name}')"


def _execute_implicit_sequence_ddl(
    target: Any,
    connection: Any,
    statement_prefix: str,
    *,
    named_statement_prefix: Optional[str] = None,
    include_reflected: bool = False,
) -> None:
    if connection.dialect.name != "duckdb":
        return
    preparer = connection.dialect.identifier_preparer
    # a MockConnection (create_mock_engine, Alembic's --sql mode) has neither
    # execution options nor exec_driver_sql
    mock = not hasattr(connection, "exec_driver_sql")
    schema_translate_map = (
        None if mock else connection.get_execution_options().get("schema_translate_map")
    )
    if schema_translate_map:
        preparer = preparer._with_schema_translate(schema_translate_map)
    for column in target.columns:
        if _column_needs_implicit_sequence(column) or (
            include_reflected
            and _uses_reflected_implicit_sequence(
                preparer, column, schema_translate_map
            )
        ):
            prefix = statement_prefix
            if (
                named_statement_prefix is not None
                and _sequence_name_option(column) is not None
            ):
                prefix = named_statement_prefix
            name = _implicit_sequence_ddl_name(preparer, column, schema_translate_map)
            statement = f"{prefix} {name}"
            if mock:
                connection.execute(sa_schema.DDL(statement.replace("%", "%%")))
            else:
                connection.exec_driver_sql(statement)


def _check_sequence_name_option(column: Any) -> None:
    """Reject ``duckdb_sequence_name`` on a column without an implicit sequence."""
    if _sequence_name_option(
        column
    ) is not None and not _column_needs_implicit_sequence(column):
        raise CompileError(
            f"duckdb_sequence_name is set on column {column}, but DuckDB "
            "creates a sequence only for an autoincrement integer "
            "primary key. Remove duckdb_sequence_name, or declare an "
            "explicit Sequence."
        )


def _create_implicit_sequences(target: Any, connection: Any, **kw: Any) -> None:
    if connection.dialect.name != "duckdb":
        return
    # Checked before any sequence is created, which a later CompileError from
    # CREATE TABLE would leave behind outside a transaction.
    for column in target.columns:
        _check_sequence_name_option(column)
    temporary = any(
        str(prefix).upper() in {"TEMP", "TEMPORARY"} for prefix in target._prefixes
    )
    statement = "CREATE TEMPORARY SEQUENCE" if temporary else "CREATE SEQUENCE"
    # A sequence named with duckdb_sequence_name is created without IF NOT
    # EXISTS, so creating the table fails, as on PostgreSQL, rather than adopt a
    # sequence another table may use and then drop it with this one.
    _execute_implicit_sequence_ddl(
        target,
        connection,
        f"{statement} IF NOT EXISTS",
        named_statement_prefix=statement,
        include_reflected=True,
    )


def _drop_implicit_sequences(target: Any, connection: Any, **kw: Any) -> None:
    # A reflected nextval() default does not own its sequence: Alembic batch
    # recreates and autogenerated migrations drop such tables while another
    # table still uses it. Only sequences the dialect implied are dropped.
    if target.info.get("_duckdb_preserve_implicit_sequence"):
        return
    _execute_implicit_sequence_ddl(target, connection, "DROP SEQUENCE IF EXISTS")


event.listen(sa_schema.Table, "before_create", _create_implicit_sequences)
event.listen(sa_schema.Table, "after_drop", _drop_implicit_sequences)


class DuckDBDDLCompiler(PGDDLCompiler):
    def visit_computed_column(self, generated: Any, **kw: Any) -> str:
        # DuckDB generated columns are always virtual. PostgreSQL's compiler
        # renders STORED, which DuckDB rejects.
        if generated.persisted is True:
            raise CompileError(
                "DuckDB supports only virtual generated columns. Use "
                "Computed(..., persisted=False) or leave 'persisted' unset."
            )
        return "GENERATED ALWAYS AS (%s)" % self.sql_compiler.process(
            generated.sqltext, include_table=False, literal_binds=True
        )

    def get_column_specification(self, column: Any, **kwargs: Any) -> str:
        _check_sequence_name_option(column)
        if not _column_needs_implicit_sequence(column):
            # PostgreSQL renders SERIAL for reflected sequence-backed keys,
            # even when a server default is present. DuckDB has no SERIAL.
            from sqlalchemy.sql.compiler import DDLCompiler

            return DDLCompiler.get_column_specification(self, column, **kwargs)
        colspec = self.preparer.format_column(column)
        colspec += " " + self.dialect.type_compiler_instance.process(
            column.type, type_expression=column
        )
        seq_name = _implicit_sequence_ddl_name(
            self.preparer, column, self.schema_translate_map
        )
        colspec += " DEFAULT nextval(%s)" % self.sql_compiler.render_literal_value(
            seq_name, sqltypes.String()
        )
        if not column.nullable:
            colspec += " NOT NULL"
        return colspec


class DuckDBENUM(ENUM):
    """ENUM that renders inline as ``ENUM('a', ...)`` when it has no name.

    DuckDB does not report which named type an ENUM column uses, so reflected
    ENUM columns have no name. Unnamed ENUMs need no CREATE/DROP TYPE.
    """

    def create(self, bind: Any, checkfirst: bool = True) -> None:
        if self.name:
            super().create(bind, checkfirst=checkfirst)

    def drop(self, bind: Any, checkfirst: bool = True) -> None:
        if self.name:
            super().drop(bind, checkfirst=checkfirst)


class DuckDBTypeCompiler(PGTypeCompiler):
    def visit_ENUM(self, type_: Any, identifier_preparer: Any = None, **kw: Any) -> str:
        # duckdb_inline_enum renders named ENUMs by their labels too, which is
        # how DuckDB reports them inside nested types.
        if not type_.name or kw.get("duckdb_inline_enum"):
            render = sqltypes.String().literal_processor(self.dialect)
            return "ENUM(%s)" % ", ".join(render(label) for label in type_.enums)
        return super().visit_ENUM(type_, identifier_preparer=identifier_preparer, **kw)

    def visit_FLOAT(self, type_: Any, **kw: Any) -> str:
        # Generic Float(None) must preserve Python's 64-bit float precision.
        return (
            "FLOAT"
            if type_.precision is not None and type_.precision <= 24
            else "DOUBLE"
        )


def _json_pointer(value: Any) -> str:
    parts = value if isinstance(value, (tuple, list)) else (value,)
    if not parts:
        return "$"
    if any(isinstance(part, int) and part < 0 for part in parts):
        return "$" + "".join(
            (f"[#{part}]" if part < 0 else f"[{part}]")
            if isinstance(part, int)
            else "." + json.dumps(str(part), ensure_ascii=False)
            for part in parts
        )
    return "/" + "/".join(
        str(part).replace("~", "~0").replace("/", "~1") for part in parts
    )


class DuckDBJSONIndex(sqltypes.JSON.JSONIndexType):
    def bind_processor(self, dialect: Any) -> Any:
        return _json_pointer

    def literal_processor(self, dialect: Any) -> Any:
        render = sqltypes.String().literal_processor(dialect)
        return lambda value: render(_json_pointer(value))


class DuckDBJSONPath(sqltypes.JSON.JSONPathType):
    def bind_processor(self, dialect: Any) -> Any:
        return _json_pointer

    def literal_processor(self, dialect: Any) -> Any:
        render = sqltypes.String().literal_processor(dialect)
        return lambda value: render(_json_pointer(value))


class _SampleNumber(sqltypes.TypeDecorator):
    """Render a numeric constant even when bindparam() has no declared type."""

    impl = sqltypes.Numeric
    cache_ok = True

    def process_literal_param(self, value: Any, dialect: Any) -> str:
        number = decimal.Decimal(str(value))
        if not number.is_finite():
            raise ValueError("Sampling requires a finite number")
        return str(number)


class DuckDBCompiler(PGCompiler):
    @util.memoized_property
    def _constant_binds(self) -> Set[str]:
        # A bind key can occur both in a filter and in a constant-only clause.
        # SQLAlchemy needs the same rendering mode at every occurrence, even
        # when the first use precedes a subquery's LIMIT or TABLESAMPLE.
        keys: Set[str] = set()
        # Shared subqueries can have many references. Walk each node at
        # most once, and stop at leaf columns and bind parameters.
        pending: List[Any] = [entry["selectable"] for entry in self.stack]
        seen: Set[int] = set()
        while pending:
            node = pending.pop()
            if id(node) in seen:
                continue
            seen.add(id(node))
            if isinstance(node, TableSample):
                for arg in (*node._get_method().clauses, node.seed):
                    if isinstance(arg, BindParameter):
                        keys.add(arg.key)
            elif isinstance(node, (Select, CompoundSelect)):
                if (node._fetch_clause_options or {}).get("percent") and isinstance(
                    node._fetch_clause, BindParameter
                ):
                    keys.add(node._fetch_clause.key)
            if not isinstance(node, (ColumnClause, BindParameter, TableClause)):
                pending.extend(node.get_children())
        return keys

    def visit_bindparam(self, bindparam: Any, *args: Any, **kw: Any) -> str:
        if (
            self.stack
            and not bindparam._is_crud
            and bindparam.key in self._constant_binds
        ):
            bindparam = bindparam.render_literal_execute()
            if isinstance(bindparam.type, (sqltypes.NullType, sqltypes.Numeric)):
                bindparam.type = _SampleNumber()
        return super().visit_bindparam(bindparam, *args, **kw)

    def _json_extract(self, binary: Any, **kw: Any) -> str:
        as_json = isinstance(binary.type, sqltypes.JSON)
        function = "json_extract" if as_json else "json_extract_string"
        expression = f"{function}({self.process(binary.left, **kw)}, {self.process(binary.right, **kw)})"
        if as_json:
            return expression
        target_type = self.dialect.type_compiler_instance.process(binary.type)
        return f"CAST({expression} AS {target_type})"

    def visit_json_getitem_op_binary(
        self, binary: Any, operator: Any, _cast_applied: bool = False, **kw: Any
    ) -> str:
        return self._json_extract(binary, **kw)

    def visit_json_path_getitem_op_binary(
        self, binary: Any, operator: Any, _cast_applied: bool = False, **kw: Any
    ) -> str:
        return self._json_extract(binary, **kw)

    # DuckDB's ``~`` operator is a full-string match (regexp_full_match) and it
    # has no ``~*``; regexp_matches() searches like PostgreSQL's ``~`` and takes
    # the flags as options.
    def _regexp_matches(self, binary: Any, **kw: Any) -> str:
        args = [self.process(binary.left, **kw), self.process(binary.right, **kw)]
        flags = binary.modifiers["flags"]
        if flags is not None:
            # SQLAlchemy before 2.0.18 passes the flags as a bound parameter
            value = flags.value if isinstance(flags, BindParameter) else flags
            args.append(self.render_literal_value(value, sqltypes.STRINGTYPE))
        return "regexp_matches(%s)" % ", ".join(args)

    def visit_regexp_match_op_binary(
        self, binary: Any, operator: Any, **kw: Any
    ) -> str:
        return self._regexp_matches(binary, **kw)

    def visit_not_regexp_match_op_binary(
        self, binary: Any, operator: Any, **kw: Any
    ) -> str:
        return "NOT %s" % self._regexp_matches(binary, **kw)

    def visit_bitwise_xor_op_binary(self, binary: Any, operator: Any, **kw: Any) -> str:
        # PostgreSQL's ``#`` is not a DuckDB operator, and ``^`` is power.
        return "xor(%s, %s)" % (
            self.process(binary.left, **kw),
            self.process(binary.right, **kw),
        )

    def for_update_clause(self, select: Any, **kw: Any) -> str:
        # DuckDB has no row locks: concurrent writes to the same rows fail
        # with a TransactionException instead. Like SQLite, ignore the clause.
        return ""

    def fetch_clause(self, select: Any, **kw: Any) -> str:
        options = select._fetch_clause_options
        if select._fetch_clause is None or not (
            options["percent"] or options["with_ties"]
        ):
            return super().fetch_clause(select, **kw)
        if options["with_ties"]:
            raise CompileError("DuckDB does not support FETCH ... WITH TIES")
        # DuckDB needs a constant percentage. Render it at execution time so
        # cached statements don't reuse the first value. OFFSET accepts binds.
        percent = self.process(select._fetch_clause, **dict(kw, literal_execute=True))
        text = f"\n LIMIT {percent} PERCENT"
        if select._offset_clause is not None:
            text += " OFFSET %s" % self.process(select._offset_clause, **kw)
        return text

    def visit_tablesample(
        self, tablesample: Any, asfrom: bool = False, **kw: Any
    ) -> str:
        # SQL's TABLESAMPLE SYSTEM(10) samples 10 percent, but DuckDB reads a
        # bare number as a row count, and it accepts only constants.
        method = tablesample._get_method()
        literal_kw = dict(kw, literal_execute=True)
        arguments = ", ".join(
            f"{self.process(argument, **literal_kw)} PERCENT"
            for argument in method.clauses
        )
        text = "%s TABLESAMPLE %s(%s)" % (
            self.visit_alias(tablesample, asfrom=True, **kw),
            method.name,
            arguments,
        )
        if tablesample.seed is not None:
            text += " REPEATABLE (%s)" % self.process(tablesample.seed, **literal_kw)
        return text

    def visit_truediv_binary(self, binary: Any, operator: Any, **kw: Any) -> str:
        if getattr(self.dialect, "exact_decimal_division", False):
            exact = self._exact_decimal_division(binary, **kw)
            if exact is not None:
                return exact
        return super().visit_truediv_binary(binary, operator, **kw)

    def _exact_decimal_division(self, binary: Any, **kw: Any) -> Optional[str]:
        # DuckDB divides DECIMALs in DOUBLE. With declared precision and
        # scale on both sides, divide the unscaled HUGEINTs instead and round
        # half away from zero to R fractional digits, as DECIMAL(38, R).
        result = binary.type
        if not isinstance(result, sqltypes.Numeric) or isinstance(
            result, sqltypes.Float
        ):
            return None
        left = _exact_decimal_operand(binary.left)
        right = _exact_decimal_operand(binary.right)
        if left is None or right is None or left[2] and right[2]:
            return None
        (p1, s1, _), (_, s2, _) = left, right
        # The quotient has at most p1 - s1 + s2 integer digits. Keep at least
        # 16 fractional digits, otherwise fall back to DuckDB's DOUBLE.
        integer_digits = p1 - s1 + s2
        if integer_digits > 22:
            return None
        scale = min(max(s1, s2, 16), 38 - integer_digits)
        numerator = "(%s * CAST(%d AS HUGEINT))" % (
            self._unscaled_decimal(binary.left, left, **kw),
            10 ** (scale + s2 - s1),
        )
        # NULLIF keeps division by zero NULL: DuckDB 2.0 raises on `x // 0`.
        divisor = "nullif(%s, 0)" % self._unscaled_decimal(binary.right, right, **kw)
        quotient = f"({numerator} // {divisor})"
        remainder = f"({numerator} - {quotient} * {divisor})"
        rounded = (
            f"{quotient} + CASE WHEN abs({remainder}) >= (abs({divisor}) + 1) >> 1 "
            f"THEN sign({numerator}) * sign({divisor}) ELSE 0 END"
        )
        unit = f"CAST('{decimal.Decimal(1).scaleb(-scale):f}' AS DECIMAL(38, {scale}))"
        return f"(CAST({rounded} AS DECIMAL(38, 0)) * {unit})"

    def _unscaled_decimal(
        self, element: Any, shape: Tuple[int, int, bool], **kw: Any
    ) -> str:
        precision, scale, _ = shape
        value = self.process(element, **kw)
        if not scale:
            return f"CAST({value} AS HUGEINT)"
        # DECIMAL(p, s) renders exactly s fractional digits, so dropping the
        # point yields the unscaled integer even when p + s exceeds 38.
        return (
            f"CAST(replace(CAST(CAST({value} AS DECIMAL({precision}, {scale})) "
            f"AS VARCHAR), '.', '') AS HUGEINT)"
        )


def _exact_decimal_operand(element: Any) -> Optional[Tuple[int, int, bool]]:
    """Return (precision, scale, is_integer) when the SQL type is declared.

    Only columns and casts of columns or bound values qualify: other
    expressions may have a different DuckDB type, or a volatile value that the
    exact rewrite would evaluate more than once.
    """
    if isinstance(element, Cast):
        if not isinstance(element.clause, (ColumnClause, BindParameter)):
            return None
    elif not isinstance(element, ColumnClause) or element.is_literal:
        return None
    type_ = element.type
    if isinstance(type_, sqltypes.Numeric):
        if (
            isinstance(type_, sqltypes.Float)
            or type_.precision is None
            or type_.scale is None
            or not 0 <= type_.scale <= type_.precision <= 38
        ):
            return None
        return type_.precision, type_.scale, False
    if isinstance(type_, DuckDBInteger):
        # unsigned, HUGEINT and VARINT ranges may not fit the quotient
        return None
    if isinstance(type_, sqltypes.SmallInteger):
        return 5, 0, True
    if isinstance(type_, sqltypes.BigInteger):
        return 19, 0, True
    if isinstance(type_, sqltypes.Integer):
        return 10, 0, True
    return None


class DuckDBNumeric(sqltypes.Numeric):
    """Numeric for a DBAPI that binds and returns ``Decimal`` natively.

    DECIMAL columns come back as exact ``Decimal`` values, but expressions
    SQLAlchemy types as Numeric (``avg()`` over a DECIMAL column, for example)
    may return DOUBLE or integer values, so only those are converted.
    """

    def bind_processor(self, dialect: Any) -> Any:
        return _process_decimal_bind

    def literal_processor(self, dialect: Any) -> Any:
        base = super().literal_processor(dialect)

        def process(value: Any) -> str:
            # DuckDB parses 1.5E-7 as DOUBLE. Plain notation keeps it DECIMAL.
            if isinstance(value, decimal.Decimal) and value.is_finite():
                return format(value, "f")
            return base(value)

        return process

    def result_processor(self, dialect: Any, coltype: object) -> Any:
        if not self.asdecimal:
            return processors.to_float
        float_to_decimal = processors.to_decimal_processor_factory(
            decimal.Decimal,
            self._effective_decimal_return_scale,
        )

        def process(value: Any) -> Any:
            if isinstance(value, float):
                return float_to_decimal(value)
            if isinstance(value, int) and not isinstance(value, bool):
                return decimal.Decimal(value)
            return value

        return process


class DuckDBFloat(sqltypes.Float):
    def bind_processor(self, dialect: Any) -> Any:
        return _process_decimal_bind


class DuckDBNullType(sqltypes.NullType):
    def result_processor(self, dialect: Any, coltype: object) -> Any:
        if coltype == "JSON":
            return sqltypes.JSON().result_processor(dialect, coltype)
        else:
            return super().result_processor(dialect, coltype)


class Dialect(PGDialect_psycopg2):
    name = "duckdb"
    driver = "duckdb_sqlalchemy"
    if TYPE_CHECKING or SQLALCHEMY_2:
        type_compiler_cls = DuckDBTypeCompiler
    else:
        type_compiler = DuckDBTypeCompiler
    supports_identity_columns = False
    # duckdb_sequence_name names the sequence the dialect creates for an
    # autoincrement integer primary key instead of <table>_<column>_seq. A Column
    # option, as Identity accepts no dialect options before SQLAlchemy 2.1.
    construct_arguments = [
        *PGDialect.construct_arguments,
        (sa_schema.Column, {"sequence_name": None}),
    ]
    _has_events = False
    supports_statement_cache = True
    supports_comments = has_comment_support()
    supports_constraint_comments = False
    # single-statement DML rowcount comes from DuckDB's "Count" result
    supports_sane_rowcount = True
    supports_sane_multi_rowcount = False
    supports_sane_rowcount_returning = True
    supports_server_side_cursors = False
    # duckdb binds and returns decimal.Decimal without going through float
    supports_native_decimal = True
    execution_ctx_cls = DuckDBExecutionContext
    # `/` is float division in every supported DuckDB version.
    div_is_floordiv = False
    inspector = DuckDBInspector
    insertmanyvalues_page_size = 1000
    use_insertmanyvalues = True
    use_insertmanyvalues_wo_returning = True
    duckdb_copy_threshold = 10000
    _capabilities: "DuckDBCapabilities"
    colspecs = util.update_copy(
        PGDialect.colspecs,
        {
            # the psycopg2 driver registers a _PGNumeric with custom logic for
            # postgres type_codes (such as 701 for float) that duckdb doesn't have
            sqltypes.Numeric: DuckDBNumeric,
            sqltypes.Float: DuckDBFloat,
            sqltypes.Integer: DuckDBInteger,
            sqltypes.ARRAY: DuckDBArray,
            sqltypes.Enum: DuckDBENUM,
            sqltypes.JSON: sqltypes.JSON,
            sqltypes.JSON.JSONIndexType: DuckDBJSONIndex,
            sqltypes.JSON.JSONIntIndexType: DuckDBJSONIndex,
            sqltypes.JSON.JSONStrIndexType: DuckDBJSONIndex,
            sqltypes.JSON.JSONPathType: DuckDBJSONPath,
            UUID: UUID,
        },
    )
    ischema_names = util.update_copy(
        PGDialect.ischema_names,
        ISCHEMA_NAMES,
    )
    preparer = DuckDBIdentifierPreparer
    identifier_preparer: DuckDBIdentifierPreparer
    statement_compiler = DuckDBCompiler
    ddl_compiler = DuckDBDDLCompiler

    def __init__(
        self, exact_decimal_division: bool = False, *args: Any, **kwargs: Any
    ) -> None:
        kwargs["use_native_hstore"] = False
        super().__init__(*args, **kwargs)
        if not SQLALCHEMY_2:
            # In 1.4 the instance replaces the compiler class on construction.
            self.type_compiler_instance = self.type_compiler
        self.exact_decimal_division = exact_decimal_division
        self._backslash_escapes = False
        self._capabilities = get_capabilities(duckdb.__version__)

    @classmethod
    def load_provisioning(cls) -> None:
        # The dialect lives in a package __init__, unlike built-in dialects.
        from . import provision  # noqa: F401

    def initialize(self, connection: "Connection") -> None:
        _register_alembic_support()
        DefaultDialect.initialize(self, connection)
        self._capabilities = get_capabilities(duckdb.__version__)

    @property
    def capabilities(self) -> "DuckDBCapabilities":
        return self._capabilities

    def type_descriptor(
        self, typeobj: sqltypes.TypeEngine[Any]
    ) -> sqltypes.TypeEngine[Any]:
        res = super().type_descriptor(typeobj)

        if isinstance(res, sqltypes.NullType):
            return DuckDBNullType()

        return res

    def connect(self, *cargs: Any, **cparams: Any) -> Any:
        preload_extensions = cparams.pop("preload_extensions", [])
        if isinstance(preload_extensions, str):
            preload_extensions = [preload_extensions]
        ext, application_name = _prepare_connection_params(cparams)
        config = cparams["config"]
        if supports_user_agent:
            user_agent = (
                f"duckdb-sqlalchemy/{__version__}(sqlalchemy/{sqlalchemy_version})"
            )
            if application_name:
                user_agent = f"{user_agent} application_name({application_name})"
            if "custom_user_agent" in config:
                user_agent = f"{user_agent} {config['custom_user_agent']}"
            config["custom_user_agent"] = user_agent

        filesystems = cparams.pop("register_filesystems", [])

        try:
            conn = duckdb.connect(*cargs, **cparams)
        except TypeError as exc:
            raise _redacted_connect_error(exc, cparams) from None

        try:
            for extension in preload_extensions:
                conn.execute(f"LOAD {validate_extension_name(extension)}")

            for filesystem in filesystems:
                conn.register_filesystem(filesystem)

            if ext:
                apply_config(self, conn, ext)
        except BaseException:
            # Do not leak the connection (and its file lock) on setup failure.
            try:
                conn.close()
            except Exception:
                pass
            raise

        return ConnectionWrapper(conn)

    def on_connect(self) -> Optional[Callable[[Any], None]]:
        # 2.x applies the engine isolation level itself. In 1.4 this hook
        # belongs to the dialect, and psycopg2's hook expects a PG connection.
        if not SQLALCHEMY_2 and self.isolation_level is not None:
            return partial(self.set_isolation_level, level=self.isolation_level)
        return None

    @classmethod
    def get_pool_class(cls, url: SAURL) -> type[pool.Pool]:
        pool_class = _pool_class_from_override(_pool_override_from_url(url))
        if pool_class is not None:
            return pool_class
        return _default_pool_class_for_database(url.database, dict(url.query))

    @staticmethod
    def dbapi(**kwargs: Any) -> type[DBAPI]:
        return DBAPI

    def _get_server_version_info(self, connection: "Connection") -> Tuple[int, int]:
        return (8, 0)

    # DuckDB has a single transaction mode (snapshot isolation). It is reported
    # as READ COMMITTED, like the "show transaction isolation level" emulation,
    # so PostgreSQL-oriented tools keep working. AUTOCOMMIT skips BEGIN so that
    # every statement commits on its own.
    _transaction_isolation_level: "IsolationLevel" = "READ COMMITTED"

    def get_isolation_level_values(
        self, dbapi_connection: Any
    ) -> Sequence["IsolationLevel"]:
        return ["AUTOCOMMIT", self._transaction_isolation_level]

    def get_default_isolation_level(self, dbapi_conn: Any) -> "IsolationLevel":
        # a constant, so connecting does not probe the isolation level
        return self._transaction_isolation_level

    def get_isolation_level(self, dbapi_connection: Any) -> "IsolationLevel":
        if getattr(dbapi_connection, "autocommit", False):
            return "AUTOCOMMIT"
        return self._transaction_isolation_level

    def set_isolation_level(self, dbapi_connection: Any, level: str) -> None:
        if not SQLALCHEMY_2:
            level = level.replace("_", " ").upper()
            if level not in self.get_isolation_level_values(dbapi_connection):
                raise ArgumentError(f"Invalid DuckDB isolation level {level!r}")
        dbapi_connection.autocommit = level == "AUTOCOMMIT"

    def do_rollback(self, dbapi_connection: Any) -> None:
        try:
            super().do_rollback(dbapi_connection)
        except DBAPI.TransactionException as e:
            if not _is_no_active_transaction_rollback(e):
                raise e

    def do_begin(self, dbapi_connection: Any) -> None:
        dbapi_connection.begin()

    def do_savepoint(self, connection: Any, name: str) -> None:
        # DuckDB has no SAVEPOINT, and since DuckDB 2.0 a failed statement
        # aborts the open transaction. Raise the same ProgrammingError without
        # sending the statement, so the outer transaction stays usable.
        raise ProgrammingError(
            f"SAVEPOINT {name}",
            None,
            DBAPI.ParserException(
                "Parser Error: DuckDB does not support SAVEPOINT. "
                "Connection.begin_nested() and Session.begin_nested() are unavailable."
            ),
        )

    @cache  # type: ignore[call-arg]
    def get_view_names(
        self,
        connection: Any,
        schema: Optional[Any] = None,
        include: Optional[Any] = None,
        **kw: Any,
    ) -> Any:
        s = """
            SELECT table_name
            FROM (
                SELECT database_name, schema_name, view_name AS table_name, internal
                FROM duckdb_views()
            )
            WHERE internal = false
            """
        sql, params = self._build_query_where(
            schema_name=schema, default_to_current_schema=True
        )
        s += sql
        rs = connection.execute(text(s), params)
        return [view for (view,) in rs]

    @cache  # type: ignore[call-arg]
    def get_view_definition(
        self,
        connection: "Connection",
        view_name: str,
        schema: Optional[str] = None,
        **kw: Any,
    ) -> str:
        """Return the view's ``CREATE VIEW`` statement.

        ``schema`` may be ``<db name>.<schema name>``. Without it the name
        resolves like an unqualified name in a query: temp views first.
        """
        sql = """
            SELECT database_name, schema_name, view_name AS table_name, sql
            FROM duckdb_views()
            WHERE internal = false
            """
        where_sql, params = self._build_query_where(
            table_name=view_name, schema_name=schema
        )
        rows = self._execute_visible_duckdb_relation_rows(
            connection, text(sql + where_sql), params, schema
        )
        if not rows:
            raise NoSuchTableError(f"{schema}.{view_name}" if schema else view_name)
        return rows[0]["sql"]

    @cache  # type: ignore[call-arg]
    def has_type(
        self,
        connection: "Connection",
        type_name: str,
        schema: Optional[str] = None,
        **kw: Any,
    ) -> bool:
        """Whether a user-defined type exists, in ``schema`` or ``db.schema``."""
        sql = """
            SELECT 1
            FROM (
                SELECT database_name, schema_name, type_name AS table_name, internal
                FROM duckdb_types()
            )
            WHERE internal = false
            """
        where_sql, params = self._build_query_where(
            table_name=type_name, schema_name=schema, default_to_current_schema=True
        )
        return (
            connection.execute(text(sql + where_sql + "LIMIT 1"), params).first()
            is not None
        )

    @cache  # type: ignore[call-arg]
    def get_schema_names(self, connection: "Connection", **kw: "Any"):  # type: ignore[no-untyped-def]
        """
        Return unquoted database_name.schema_name unless either contains spaces or double quotes.
        In that case, escape double quotes and then wrap in double quotes.
        SQLAlchemy definition of a schema includes database name for databases like SQL Server (Ex: databasename.dbo)
        (see https://docs.sqlalchemy.org/en/20/dialects/mssql.html#multipart-schema-names)
        """

        if not supports_attach:
            return super().get_schema_names(connection, **kw)

        s = """
            SELECT database_name, schema_name AS nspname
            FROM duckdb_schemas()
            WHERE schema_name NOT LIKE 'pg\\_%' ESCAPE '\\'
            ORDER BY database_name, nspname
            """
        rs = connection.execute(text(s))

        quote = self.identifier_preparer.quote
        return [".".join(quote(identifier) for identifier in nspname) for nspname in rs]

    @cache  # type: ignore[call-arg]
    def has_sequence(
        self,
        connection: "Connection",
        sequence_name: str,
        schema: Optional[str] = None,
        **kw: Any,
    ) -> bool:
        where, params = self._build_query_where(
            schema_name=schema, default_to_current_schema=True
        )
        params["sequence_name"] = sequence_name
        return (
            connection.execute(
                text(
                    "SELECT 1 FROM duckdb_sequences() "
                    "WHERE lower(sequence_name) = lower(:sequence_name) "
                    + where
                    + " LIMIT 1"
                ),
                params,
            ).first()
            is not None
        )

    @cache  # type: ignore[call-arg]
    def get_sequence_names(
        self, connection: "Connection", schema: Optional[str] = None, **kw: Any
    ) -> List[str]:
        where, params = self._build_query_where(
            schema_name=schema, default_to_current_schema=True
        )
        return list(
            connection.execute(
                text(
                    "SELECT sequence_name FROM duckdb_sequences() WHERE 1 = 1 "
                    + where
                    + " ORDER BY sequence_name"
                ),
                params,
            ).scalars()
        )

    def _build_query_where(
        self,
        table_name: Optional[str] = None,
        schema_name: Optional[str] = None,
        database_name: Optional[str] = None,
        default_to_current_schema: bool = False,
        *,
        include_temporary: bool = False,
    ) -> Tuple[str, Dict[str, str]]:
        """Build the catalog filter for a reflection query.

        ``schema_name`` may be ``<db name>.<schema name>``. A bare schema name
        resolves in the current database, falling back to the first attached
        database that has it, because the same schema name (``main``) usually
        exists in several catalogs. Without a schema, ``default_to_current_schema``
        limits the query to the current database and schema; otherwise the
        caller ranks rows by DuckDB's name resolution order.
        Relation queries may include temporary objects alongside that catalog
        filter. An explicit database name still restricts the catalog.
        """
        sql = ""
        params = {}

        # If no database name is provided, try to get it from the schema name
        # specified as "<db name>.<schema name>"
        # If only a schema name is found, database_name will return None
        if database_name is None and schema_name is not None:
            database_name, schema_name = self.identifier_preparer._separate(schema_name)

        if table_name is not None:
            # DuckDB resolves names case-insensitively, quoted or not.
            sql += "AND lower(table_name) = lower(:table_name)\n"
            params.update({"table_name": table_name})

        if schema_name is not None:
            # Schema and database names resolve case-insensitively, as tables do.
            sql += "AND lower(schema_name) = lower(:schema_name)\n"
            params.update({"schema_name": schema_name})
            if database_name is None:
                database_filter = (
                    "database_name = (\n"
                    "    SELECT database_name FROM duckdb_schemas()\n"
                    "    WHERE lower(schema_name) = lower(:schema_name)\n"
                    "    ORDER BY database_name <> current_database(), database_name\n"
                    "    LIMIT 1\n"
                    ")"
                )
                if include_temporary:
                    database_filter = f"(temporary OR {database_filter})"
                sql += f"AND {database_filter}\n"
        elif default_to_current_schema:
            if include_temporary:
                sql += (
                    "AND (temporary OR (database_name = current_database() "
                    "AND schema_name = current_schema()))\n"
                )
            else:
                sql += (
                    "AND database_name = current_database()\n"
                    "AND schema_name = current_schema()\n"
                )

        if database_name is not None:
            sql += "AND lower(database_name) = lower(:database_name)\n"
            params.update({"database_name": database_name})

        return sql, params

    @cache  # type: ignore[call-arg]
    def get_table_names(self, connection: "Connection", schema=None, **kw: "Any"):  # type: ignore[no-untyped-def]
        """
        Return unquoted database_name.schema_name unless either contains spaces or double quotes.
        In that case, escape double quotes and then wrap in double quotes.
        SQLAlchemy definition of a schema includes database name for databases like SQL Server (Ex: databasename.dbo)
        (see https://docs.sqlalchemy.org/en/20/dialects/mssql.html#multipart-schema-names)
        """

        if not supports_attach:
            return super().get_table_names(connection, schema, **kw)

        s = """
            SELECT database_name, schema_name, table_name
            FROM duckdb_tables()
            WHERE internal = false
            AND schema_name NOT LIKE 'pg\\_%' ESCAPE '\\'
            """
        sql, params = self._build_query_where(
            schema_name=schema, default_to_current_schema=True
        )
        s += sql
        rs = connection.execute(text(s), params)

        return [
            table
            for (
                db,
                sc,
                table,
            ) in rs
        ]

    @cache  # type: ignore[call-arg]
    def get_table_oid(  # type: ignore[no-untyped-def]
        self,
        connection: "Connection",
        table_name: str,
        schema: "Optional[str]" = None,
        **kw: "Any",
    ):
        """Fetch the oid for (database.)schema.table_name.
        The schema name can be formatted either as database.schema or just the schema name.
        In the latter scenario the schema associated with the default database is used.
        """
        s = """
            SELECT oid, table_name, database_name, schema_name
            FROM (
                SELECT table_oid AS oid, table_name,              database_name, schema_name FROM duckdb_tables()
                UNION ALL BY NAME
                SELECT view_oid AS oid , view_name AS table_name, database_name, schema_name FROM duckdb_views()
            )
            WHERE schema_name NOT LIKE 'pg\\_%' ESCAPE '\\'
            """
        sql, params = self._build_query_where(table_name=table_name, schema_name=schema)
        s += sql

        visible_rows = self._execute_visible_duckdb_relation_rows(
            connection, text(s), params, schema
        )
        table_oid = visible_rows[0]["oid"] if visible_rows else None
        if table_oid is None:
            raise NoSuchTableError(table_name)
        return table_oid

    def _duckdb_relation_exists(
        self, connection: "Connection", table_name: str, schema: Optional[str]
    ) -> bool:
        sql = """
            SELECT database_name, schema_name, table_name
            FROM (
                SELECT database_name, schema_name, table_name, internal
                FROM duckdb_tables()
                UNION ALL BY NAME
                SELECT database_name, schema_name, view_name AS table_name, internal
                FROM duckdb_views()
            )
            WHERE internal = false
            """
        where_sql, params = self._build_query_where(
            table_name=table_name, schema_name=schema
        )
        rows = self._execute_visible_duckdb_relation_rows(
            connection, text(sql + where_sql), params, schema
        )
        return bool(rows)

    def _duckdb_reflection_stmt(
        self,
        relation: str,
        columns: str,
        schema: Optional[str] = None,
        filter_names: Optional[Collection[str]] = None,
        include_internal_filter: bool = False,
        suffix: str = "",
        *,
        include_temporary: bool = False,
    ) -> Tuple[Any, Dict[str, Any]]:
        params: Dict[str, Any] = {}
        names = None if filter_names is None else list(filter_names)
        if names:
            # DuckDB resolves names case-insensitively, quoted or not. Report
            # matches under the requested spelling, which SQLAlchemy uses as
            # the result key.
            relation = (
                "(SELECT reflected.* REPLACE (requested.name AS table_name) "
                f"FROM {relation} AS reflected "
                "JOIN (SELECT unnest(CAST(:filter_names AS VARCHAR[])) AS name) "
                "AS requested ON lower(reflected.table_name) = lower(requested.name))"
            )
            params["filter_names"] = names
        sql = f"""
            SELECT {columns}
            FROM {relation}
            WHERE schema_name NOT LIKE 'pg\\_%' ESCAPE '\\'
            """
        if include_internal_filter:
            sql += "AND internal = false\n"
        # Listing without a schema covers the current schema only; looking up
        # named relations without a schema follows DuckDB's name resolution,
        # which the caller applies with _visible_duckdb_relation_rows.
        where_sql, where_params = self._build_query_where(
            schema_name=schema,
            default_to_current_schema=filter_names is None,
            include_temporary=include_temporary,
        )
        sql += where_sql
        params.update(where_params)
        if names is not None and not names:
            sql += "AND 1 = 0\n"
        if suffix:
            sql += suffix
        return text(sql), params

    def _visible_duckdb_relation_rows(
        self,
        connection: "Connection",
        rows: Sequence[Dict[str, Any]],
        schema: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """Keep, per table name, the relation an unqualified name resolves to.

        With an explicit schema the query already targets a single catalog and
        schema. Without one, only temp objects, the current schema and the
        search path of the current database are visible, matching how DuckDB
        binds an unqualified name; relations in other attached databases are
        not, so SQLAlchemy does not mistake them for the default schema.
        """
        if not rows or schema is not None:
            return list(rows)

        relations_by_table: Dict[str, set[Tuple[str, str]]] = defaultdict(set)
        for row in rows:
            relations_by_table[row["table_name"]].add(
                (row["database_name"], row["schema_name"])
            )
        current_database, current_schema, search_path, search_path_setting = (
            connection.execute(
                text(
                    "SELECT current_database(), current_schema(), "
                    "current_schemas(false), current_setting('search_path')"
                )
            ).one()
        )
        # search_path entries may name another database ("db2.main");
        # unqualified entries refer to the current database.
        search_entries = [
            _search_path_relation(entry, current_database, self.identifier_preparer)
            for entry in self._split_duckdb_list(str(search_path_setting or ""))
            if entry.strip()
        ]
        search_entries.extend(
            (current_database, schema_name) for schema_name in search_path
        )
        search_order: Dict[Tuple[str, str], int] = {}
        for entry in search_entries:
            search_order.setdefault(entry, len(search_order) + 2)

        visible_relations: Dict[str, Tuple[str, str]] = {}
        for table_name, relations in relations_by_table.items():
            ranked: List[Tuple[int, Tuple[str, str]]] = []
            for relation in relations:
                database_name, schema_name = relation
                if database_name == "temp":
                    ranked.append((0, relation))
                elif (
                    database_name == current_database and schema_name == current_schema
                ):
                    ranked.append((1, relation))
                elif relation in search_order:
                    ranked.append((search_order[relation], relation))
            if ranked:
                visible_relations[table_name] = min(ranked)[1]

        return [
            row
            for row in rows
            if visible_relations.get(row["table_name"])
            == (row["database_name"], row["schema_name"])
        ]

    def _execute_visible_duckdb_relation_rows(
        self,
        connection: "Connection",
        statement: Any,
        params: Mapping[str, Any],
        schema: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        rows = [dict(row) for row in connection.execute(statement, params).mappings()]
        return self._visible_duckdb_relation_rows(connection, rows, schema)

    def _duckdb_column_rows(
        self,
        connection: "Connection",
        schema: Optional[str],
        filter_names: Collection[str],
        info_cache: Optional[Dict[Any, Any]],
        relations: Optional[Mapping[str, Tuple[str, str]]] = None,
    ) -> List[Dict[str, Any]]:
        # The filter join replaces table_name with the requested spelling.
        # Keep the original as well for foreign keys that refer to this table.
        stmt, params = self._duckdb_reflection_stmt(
            "(SELECT *, table_name AS catalog_table_name FROM duckdb_columns())",
            "database_name, schema_name, table_name, catalog_table_name, "
            "column_name, column_default, is_nullable, data_type, data_type_id, "
            "comment, column_index",
            schema=schema,
            filter_names=filter_names,
            include_internal_filter=True,
            suffix="ORDER BY table_name, column_index",
        )
        result = connection.execute(stmt, params).mappings()
        if relations is None:
            rows = self._visible_duckdb_relation_rows(
                connection, [dict(row) for row in result], schema
            )
        else:
            rows = [
                dict(row)
                for row in self._rows_for_reflected_relations(result, relations)
            ]
        if info_cache is not None:
            spellings = info_cache.setdefault("_duckdb_column_spellings", {})
            for row in rows:
                name = row["catalog_table_name"]
                key = (row["database_name"], row["schema_name"], name.lower())
                column = row["column_name"]
                spellings.setdefault(key, (name, {}))[1][column.lower()] = column
        return rows

    def _duckdb_relation_rows(
        self,
        connection: "Connection",
        schema: Optional[str] = None,
        filter_names: Optional[Collection[str]] = None,
        scope: Any = None,
        kind: Any = None,
        info_cache: Optional[Dict[Any, Any]] = None,
    ) -> List[Dict[str, Any]]:
        """Select kinds and scopes before resolving names that shadow each other.

        Every ``get_multi_*`` method resolves the same relations first, so the
        rows are kept in the Inspector's ``info_cache`` when one is passed and
        every requested name resolved. Callers must not modify them.
        """
        scope = ObjectScope.ANY if scope is None else scope
        kind = ObjectKind.ANY if kind is None else kind
        cache_key = (
            "_duckdb_relation_rows",
            schema,
            None if filter_names is None else tuple(filter_names),
            scope,
            kind,
        )
        if info_cache is not None and cache_key in info_cache:
            return info_cache[cache_key]
        stmt, params = self._duckdb_reflection_stmt(
            _DUCKDB_RELATION_COMMENTS,
            "database_name, schema_name, table_name, comment, temporary, relation_kind",
            schema=schema,
            # Temporary relations belong to the temp catalog. A listing must
            # include that catalog before applying the requested scope.
            filter_names=filter_names,
            include_internal_filter=True,
            include_temporary=(
                schema is None
                and filter_names is None
                and ObjectScope.TEMPORARY in scope
            )
            or (schema is not None and ObjectScope.DEFAULT not in scope),
        )
        sql = stmt.text
        if ObjectScope.DEFAULT not in scope:
            sql += "\nAND temporary"
        elif ObjectScope.TEMPORARY not in scope:
            sql += "\nAND NOT temporary"
        kinds = []
        if ObjectKind.TABLE in kind:
            kinds.append("'table'")
        if ObjectKind.VIEW in kind:
            kinds.append("'view'")
        sql += "\nAND relation_kind IN (" + ", ".join(kinds or ["NULL"]) + ")"
        stmt = text(sql)
        rows = self._execute_visible_duckdb_relation_rows(
            connection, stmt, params, schema
        )
        # A name that did not resolve is looked up again: the table may be
        # created while the Inspector is still in use, and a cached miss would
        # then report it as a table without constraints.
        if info_cache is not None and (
            filter_names is None
            or {row["table_name"] for row in rows} >= set(filter_names)
        ):
            info_cache[cache_key] = rows
        return rows

    def _duckdb_relations(
        self,
        connection: "Connection",
        schema: Optional[str] = None,
        filter_names: Optional[Collection[str]] = None,
        scope: Any = None,
        kind: Any = None,
        info_cache: Optional[Dict[Any, Any]] = None,
    ) -> Dict[str, Tuple[str, str]]:
        return {
            row["table_name"]: (row["database_name"], row["schema_name"])
            for row in self._duckdb_relation_rows(
                connection, schema, filter_names, scope, kind, info_cache
            )
        }

    def _rows_for_reflected_relations(
        self,
        rows: Iterable["RowMapping"],
        relations: Mapping[str, Tuple[str, str]],
    ) -> Iterable["RowMapping"]:
        """Keep metadata belonging to the already resolved catalog and schema."""
        for row in rows:
            if relations.get(row["table_name"]) == (
                row["database_name"],
                row["schema_name"],
            ):
                yield row

    def _duckdb_constraint_rows(
        self,
        connection: "Connection",
        constraint_type: str,
        tables: Mapping[str, Tuple[str, str]],
        info_cache: Optional[Dict[Any, Any]] = None,
    ) -> Dict[str, List[Dict[str, Any]]]:
        """duckdb_constraints() rows of ``tables``, grouped by table name.

        Rows are matched on the database and schema of each table, so a table
        that shadows another of the same name (a temp table, or a table in an
        attached database) does not pick up the other table's constraints.
        One query reads the rows of every reflected constraint type, and the
        Inspector's ``info_cache`` keeps them for the other types' calls.
        Callers must not modify the rows.
        """
        cache_key = ("_duckdb_constraint_rows", tuple(sorted(tables.items())))
        by_type: Optional[Dict[str, Dict[str, List[Dict[str, Any]]]]] = (
            None if info_cache is None else info_cache.get(cache_key)
        )
        if by_type is None:
            stmt, params = self._duckdb_reflection_stmt(
                "duckdb_constraints()",
                (
                    "database_name, schema_name, table_name, constraint_type, "
                    "constraint_name, constraint_column_names, expression, "
                    "referenced_table, referenced_column_names"
                ),
                schema=None,
                filter_names=list(tables),
                suffix=(
                    "AND constraint_type IN "
                    "('PRIMARY KEY', 'FOREIGN KEY', 'UNIQUE', 'CHECK')\n"
                    "ORDER BY table_name, constraint_index"
                ),
            )
            by_type = defaultdict(lambda: defaultdict(list))
            for row in self._rows_for_reflected_relations(
                connection.execute(stmt, params).mappings(), tables
            ):
                reflected = dict(row)
                kind = reflected.pop("constraint_type")
                by_type[kind][reflected["table_name"]].append(reflected)
            if info_cache is not None:
                info_cache[cache_key] = by_type
        return dict(by_type.get(constraint_type, {}))

    def _column_spellings(
        self,
        connection: "Connection",
        wanted: Set[Tuple[str, str, str]],
        info_cache: Optional[Dict[Any, Any]],
    ) -> Dict[Tuple[str, str, str], Tuple[str, Dict[str, str]]]:
        """Resolve index and FK identifiers to their catalog spelling.

        Column reflection usually populated this Inspector's lookup already.
        A standalone lookup or a reference outside the reflected set needs
        one query for the remaining tables. Never cache a miss.
        """
        spellings = (
            info_cache.setdefault("_duckdb_column_spellings", {})
            if info_cache is not None
            else {}
        )
        missing = wanted.difference(spellings)
        if not missing:
            return spellings
        result = connection.execute(
            text(
                "SELECT database_name, schema_name, table_name, column_name "
                "FROM duckdb_columns() "
                "WHERE lower(table_name) IN "
                "(SELECT unnest(CAST(:names AS VARCHAR[])))"
            ),
            {"names": sorted({key[2] for key in missing})},
        )
        for database, schema, table, column in result:
            key = (database, schema, table.lower())
            if key in missing:
                spellings.setdefault(key, (table, {}))[1][column.lower()] = column
        return spellings

    def _duckdb_enum_rows(
        self, connection: "Connection", type_ids: Collection[Any]
    ) -> Dict[Any, Dict[str, Any]]:
        ids = sorted({type_id for type_id in type_ids if type_id is not None})
        if not ids:
            return {}
        stmt = text(
            """
            SELECT type_oid, type_name, labels
            FROM duckdb_types()
            WHERE type_oid IN :type_ids
            """
        ).bindparams(bindparam("type_ids", expanding=True))
        return {
            row["type_oid"]: dict(row)
            for row in connection.execute(stmt, {"type_ids": ids}).mappings()
        }

    def _split_duckdb_list(self, value: str) -> List[str]:
        items: List[str] = []
        current: List[str] = []
        depth = 0
        quote: Optional[str] = None
        index = 0
        while index < len(value):
            char = value[index]
            if quote is not None:
                current.append(char)
                if (
                    char == quote
                    and index + 1 < len(value)
                    and value[index + 1] == quote
                ):
                    current.append(value[index + 1])
                    index += 1
                elif char == quote:
                    quote = None
            else:
                if char in {"'", '"'}:
                    quote = char
                    current.append(char)
                elif char in "([":
                    depth += 1
                    current.append(char)
                elif char in ")]":
                    depth = max(0, depth - 1)
                    current.append(char)
                elif char == "," and depth == 0:
                    item = "".join(current).strip()
                    if item:
                        items.append(item)
                    current = []
                else:
                    current.append(char)
            index += 1
        item = "".join(current).strip()
        if item:
            items.append(item)
        return items

    def _parse_duckdb_enum_labels(
        self, data_type: str, enum_row: Optional[Dict[str, Any]]
    ) -> Tuple[List[str], Optional[str]]:
        if enum_row is not None and enum_row.get("labels"):
            enum_name = enum_row.get("type_name")
            if isinstance(enum_name, str) and enum_name.lower() == "enum":
                enum_name = None
            return list(enum_row["labels"]), cast(Optional[str], enum_name)

        inner = data_type[len("ENUM(") : -1]
        labels = [
            self._unquote_duckdb_string(token)
            for token in self._split_duckdb_list(inner)
        ]
        return labels, None

    def _unquote_duckdb_string(self, value: str) -> str:
        value = value.strip()
        if value.startswith("'") and value.endswith("'"):
            return value[1:-1].replace("''", "'")
        return value

    def _split_duckdb_field(self, field: str) -> Tuple[str, str]:
        """Split a STRUCT/UNION member (``"my field" VARCHAR``) into name and type."""
        field = field.strip()
        if field.startswith('"'):
            index = 1
            while index < len(field):
                if field[index] == '"':
                    if field[index + 1 : index + 2] == '"':
                        index += 2
                        continue
                    break
                index += 1
            name = field[1:index].replace('""', '"')
            return name, field[index + 1 :].strip()
        name, _, field_type = field.partition(" ")
        return name, field_type.strip()

    def _reflect_duckdb_nested_type(
        self, data_type: str, *, type_description: str
    ) -> Any:
        """Reflect STRUCT(...), MAP(...) and UNION(...) into the dialect's types.

        Falls back to NullType when a member type is not recognized, so a
        reflected type always compiles back to valid DDL. DuckDB reports ENUM
        members by their labels, so they reflect as unnamed ENUMs that render
        inline, like top-level ENUM columns.
        """
        kind = data_type[: data_type.index("(")].strip().upper()
        members = self._split_duckdb_list(data_type[data_type.index("(") + 1 : -1])

        def reflect(member_type: str) -> Any:
            return self._reflect_duckdb_data_type(
                member_type, None, {}, type_description=type_description
            )

        if kind == "MAP":
            if len(members) != 2:
                return sqltypes.NULLTYPE
            key_type, value_type = (reflect(member) for member in members)
            if sqltypes.NULLTYPE in (key_type, value_type):
                return sqltypes.NULLTYPE
            return Map(key_type, value_type)

        fields: Dict[str, Any] = {}
        for member in members:
            name, member_type = self._split_duckdb_field(member)
            reflected = reflect(member_type) if name and member_type else None
            if reflected is None or reflected == sqltypes.NULLTYPE:
                return sqltypes.NULLTYPE
            fields[name] = reflected
        if not fields:
            return sqltypes.NULLTYPE
        return Struct(fields) if kind == "STRUCT" else UnionType(fields)

    def _unquote_duckdb_identifier(self, value: str) -> Optional[str]:
        if value.startswith('"') and value.endswith('"'):
            return value[1:-1].replace('""', '"')
        return None

    def _reflect_duckdb_index_expressions(
        self,
        raw_expressions: Any,
    ) -> Tuple[List[str], List[Optional[str]]]:
        if isinstance(raw_expressions, (list, tuple)):
            # CAST(expressions AS VARCHAR[]) decodes DuckDB's quoting.
            expressions = [str(expression) for expression in raw_expressions]
        else:
            raw = str(raw_expressions or "").strip()
            inner = raw[1:-1] if raw.startswith("[") and raw.endswith("]") else raw
            expressions = [
                self._unquote_duckdb_string(expression)
                for expression in self._split_duckdb_list(inner)
            ]
        column_names: List[Optional[str]] = []
        for candidate in expressions:
            identifier = self._unquote_duckdb_identifier(candidate)
            if identifier is not None:
                column_names.append(identifier)
            elif re.fullmatch(r"[A-Za-z_][A-Za-z0-9_$]*", candidate):
                column_names.append(candidate)
            else:
                column_names.append(None)
        return expressions, column_names

    def _reflect_pg_type_compat(
        self,
        format_type: Optional[str],
        *,
        type_description: str,
    ) -> Any:
        reflect_type = getattr(super(), "_reflect_type", None)
        if reflect_type is not None:
            if SQLALCHEMY_VERSION >= Version("2.1.0b1"):
                return reflect_type(
                    format_type,
                    _EMPTY_NAMED_TYPE_LOADER,
                    type_description=type_description,
                    collation=None,
                )
            return reflect_type(
                format_type,
                {},
                {},
                type_description=type_description,
                collation=None,
            )

        if format_type is None:
            util.warn(
                "PostgreSQL format_type() returned NULL for %s" % type_description
            )
            return sqltypes.NULLTYPE

        args_match = re.search(r"\((.*)\)$", format_type)
        type_args: List[str]
        if args_match and args_match.group(1):
            type_args = [part.strip() for part in args_match.group(1).split(",")]
        else:
            type_args = []

        type_name = re.sub(r"\(.*\)$", "", format_type).strip().lower()
        schema_type = self.ischema_names.get(type_name)
        args: Tuple[Any, ...] = ()
        kwargs: Dict[str, Any] = {}

        if type_name == "numeric" and len(type_args) == 2:
            args = (int(type_args[0]), int(type_args[1]))
        elif type_name == "double precision":
            args = (53,)
        elif type_name in (
            "timestamp with time zone",
            "time with time zone",
        ):
            kwargs["timezone"] = True
            if len(type_args) == 1:
                kwargs["precision"] = int(type_args[0])
        elif type_name in (
            "timestamp without time zone",
            "time without time zone",
            "time",
        ):
            kwargs["timezone"] = False
            if len(type_args) == 1:
                kwargs["precision"] = int(type_args[0])
        elif type_name == "bit varying":
            kwargs["varying"] = True
            if len(type_args) == 1:
                args = (int(type_args[0]),)
        else:
            try:
                charlen = int(type_args[0])
            except (IndexError, ValueError):
                args = tuple(type_args)
            else:
                args = (charlen, *type_args[1:])

        if schema_type is None:
            util.warn(
                "Did not recognize type '%s' of %s" % (type_name, type_description)
            )
            return sqltypes.NULLTYPE

        return schema_type(*args, **kwargs)

    def _reflect_duckdb_data_type(
        self,
        data_type: str,
        data_type_id: Optional[Any],
        enum_rows: Dict[Any, Dict[str, Any]],
        type_description: str,
    ) -> Any:
        normalized = data_type.strip()
        array_sizes: List[Optional[int]] = []
        while True:
            match = re.search(r"\[[0-9]*\]$", normalized)
            if match is None:
                break
            size = match.group()[1:-1]
            array_sizes.append(int(size) if size else None)
            normalized = normalized[: match.start()].strip()

        upper = normalized.upper()
        if upper == "JSON":
            reflected = sqltypes.JSON()
        elif upper == "BLOB":
            reflected = sqltypes.LargeBinary()
        elif upper == "TIMESTAMPTZ_NS":
            reflected = TimestampTzNs()
        elif upper in {"TIMESTAMPTZ", "TIMESTAMP WITH TIME ZONE"}:
            reflected = sqltypes.TIMESTAMP(timezone=True)
        elif upper in {"TIMETZ", "TIME WITH TIME ZONE"}:
            reflected = sqltypes.TIME(timezone=True)
        elif upper.startswith(("DECIMAL(", "NUMERIC(")) and normalized.endswith(")"):
            precision_scale = normalized[normalized.index("(") + 1 : -1]
            parts = [part.strip() for part in precision_scale.split(",", 1)]
            precision = int(parts[0]) if parts[0] else None
            scale = int(parts[1]) if len(parts) > 1 and parts[1] else None
            reflected = sqltypes.Numeric(precision=precision, scale=scale)
        elif upper in {"DECIMAL", "NUMERIC"}:
            reflected = sqltypes.Numeric()
        elif upper.startswith("ENUM(") and normalized.endswith(")"):
            labels, enum_name = self._parse_duckdb_enum_labels(
                normalized, enum_rows.get(data_type_id)
            )
            reflected = sqltypes.Enum(*labels, name=enum_name)
        elif upper.startswith(("STRUCT(", "MAP(", "UNION(")) and normalized.endswith(
            ")"
        ):
            reflected = self._reflect_duckdb_nested_type(
                normalized, type_description=type_description
            )
        elif upper == "STRUCT" or upper.startswith("TUPLE("):
            reflected = sqltypes.NULLTYPE
        else:
            reflected = self._reflect_pg_type_compat(
                normalized,
                type_description=type_description,
            )

        if array_sizes:
            if reflected == sqltypes.NULLTYPE:
                return sqltypes.NULLTYPE
            for size in reversed(array_sizes):
                if size is not None:
                    reflected = FixedArray(reflected, size)
                elif isinstance(reflected, sqltypes.ARRAY):
                    reflected = sqltypes.ARRAY(
                        reflected.item_type, dimensions=(reflected.dimensions or 1) + 1
                    )
                else:
                    reflected = sqltypes.ARRAY(reflected, dimensions=1)
        return reflected

    def _generated_column_expressions(
        self, connection: "Connection", rows: Sequence[Dict[str, Any]]
    ) -> Dict[Tuple[str, str, str, str], str]:
        """Expressions of generated columns, keyed by lower-cased table name.

        duckdb_columns() reports a generated column's expression as its
        default, so only the table's CREATE statement tells the two apart.
        """
        candidates = [
            row
            for row in rows
            if row["column_default"] is not None
            and not re.match(r"^nextval\s*\(", row["column_default"], re.IGNORECASE)
        ]
        if not candidates:
            return {}
        names = sorted({row["table_name"].lower() for row in candidates})
        result = connection.execute(
            text(
                "SELECT database_name, schema_name, table_name, sql "
                "FROM duckdb_tables() WHERE lower(table_name) IN "
                "(SELECT unnest(CAST(:names AS VARCHAR[])))"
            ),
            {"names": names},
        )
        table_sql = {
            (database_name, schema_name, table_name.lower()): sql
            for database_name, schema_name, table_name, sql in result
            if sql and "GENERATED ALWAYS AS(" in sql
        }
        expressions: Dict[Tuple[str, str, str, str], str] = {}
        for row in candidates:
            sql = table_sql.get(
                (row["database_name"], row["schema_name"], row["table_name"].lower())
            )
            if sql is None:
                continue
            expression = _generated_column_expression(
                sql, row["column_name"], row["data_type"]
            )
            if expression is not None:
                key = (
                    row["database_name"],
                    row["schema_name"],
                    row["table_name"].lower(),
                    row["column_name"],
                )
                expressions[key] = expression
        return expressions

    def _duckdb_columns_from_rows(
        self, connection: "Connection", rows: Sequence[Dict[str, Any]]
    ) -> Dict[str, List[Dict[str, Any]]]:
        enum_rows = self._duckdb_enum_rows(
            connection,
            [
                row["data_type_id"]
                for row in rows
                if row["data_type"].upper().startswith("ENUM")
            ],
        )
        generated = self._generated_column_expressions(connection, rows)
        columns: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        for row in rows:
            column: Dict[str, Any] = {
                "name": row["column_name"],
                "type": self._reflect_duckdb_data_type(
                    row["data_type"],
                    row.get("data_type_id"),
                    enum_rows,
                    type_description=f"column '{row['column_name']}'",
                ),
                "nullable": bool(row["is_nullable"]),
                "default": row["column_default"],
                "autoincrement": bool(
                    re.match(
                        r"^nextval\s*\(", row["column_default"] or "", re.IGNORECASE
                    )
                ),
                "comment": row["comment"],
            }
            expression = generated.get(
                (
                    row["database_name"],
                    row["schema_name"],
                    row["table_name"].lower(),
                    row["column_name"],
                )
            )
            if expression is not None:
                column["default"] = None
                column["computed"] = {"sqltext": expression, "persisted": False}
            columns[row["table_name"]].append(column)
        return dict(columns)

    def _reflection_schema_key(self, schema: Optional[str]) -> Optional[str]:
        return schema

    def _iter_reflection_results(
        self,
        schema: Optional[str],
        table_names: Iterable[str],
        reflected: Mapping[str, Any],
        default_factory: Callable[[], Any],
    ) -> Iterable[Tuple[Any, Any]]:
        schema_key = self._reflection_schema_key(schema)
        for table_name in table_names:
            value = reflected.get(table_name)
            if value is None:
                value = default_factory()
            yield (schema_key, table_name), value

    def _get_single_reflection_result(
        self,
        connection: "Connection",
        table_name: str,
        schema: Optional[str],
        get_multi: Any,
        default_factory: Any,
        **kw: Any,
    ) -> Any:
        scope = kw.pop("scope", ObjectScope.ANY)
        kind = kw.pop("kind", ObjectKind.ANY)
        reflected = dict(
            get_multi(
                connection,
                schema=schema,
                filter_names=[table_name],
                scope=scope,
                kind=kind,
                **kw,
            )
        )
        key = (self._reflection_schema_key(schema), table_name)
        if key in reflected:
            return reflected[key]
        if self._duckdb_relation_exists(connection, table_name, schema):
            return default_factory()
        raise NoSuchTableError(table_name)

    @cache  # type: ignore[call-arg]
    def has_table(
        self,
        connection: "Connection",
        table_name: str,
        schema: Optional[str] = None,
        **kw: Any,
    ) -> bool:
        try:
            return self.get_table_oid(connection, table_name, schema) is not None
        except NoSuchTableError:
            return False

    def has_multi_table(
        self,
        connection: "Connection",
        table_names: Sequence[str],
        schema: Optional[str] = None,
        **kw: Any,
    ) -> Iterable[Tuple[Tuple[Optional[str], str], bool]]:
        relations = (
            self._duckdb_relations(
                connection,
                schema,
                table_names,
                ObjectScope.ANY,
                ObjectKind.ANY,
                kw.get("info_cache"),
            )
            if table_names
            else {}
        )
        return [
            ((schema, table_name), table_name in relations)
            for table_name in table_names
        ]

    @cache  # type: ignore[call-arg]
    def get_triggers(
        self,
        connection: "Connection",
        table_name: str,
        schema: Optional[str] = None,
        **kw: Any,
    ) -> List[Dict[str, Any]]:
        if self.capabilities.version < Version("2.0.0.dev0"):
            raise NotImplementedError("Trigger reflection requires DuckDB 2.0 or newer")
        # Resolve the relation first. A temp table without triggers can hide
        # a persistent table with triggers, and vice versa.
        tables = self._duckdb_relations(
            connection, schema, [table_name], info_cache=kw.get("info_cache")
        )
        if table_name not in tables:
            raise NoSuchTableError(table_name)
        database, resolved_schema = tables[table_name]
        rows = connection.execute(
            text(
                "SELECT trigger_name AS name, action_timing AS timing, "
                "event_manipulation AS event, columns, for_each, comment, sql "
                "FROM duckdb_triggers() WHERE database_name = :database "
                "AND schema_name = :schema AND lower(table_name) = lower(:table) "
                "ORDER BY lower(trigger_name)"
            ),
            {"database": database, "schema": resolved_schema, "table": table_name},
        )
        return [dict(row) for row in rows.mappings()]

    @cache  # type: ignore[call-arg]
    def get_columns(  # type: ignore[no-untyped-def]
        self, connection: "Connection", table_name: str, schema=None, **kw: "Any"
    ):
        rows = self._duckdb_column_rows(
            connection, schema, [table_name], kw.get("info_cache")
        )
        if not rows:
            raise NoSuchTableError(table_name)
        return self._duckdb_columns_from_rows(connection, rows)[table_name]

    @cache  # type: ignore[call-arg]
    def get_pk_constraint(
        self,
        connection: "Connection",
        table_name: str,
        schema: Optional[str] = None,
        **kw: Any,
    ) -> "ReflectedPrimaryKeyConstraint":
        return self._get_single_reflection_result(
            connection,
            table_name,
            schema,
            self.get_multi_pk_constraint,
            ReflectionDefaults.pk_constraint,
            **kw,
        )

    def get_multi_pk_constraint(
        self,
        connection: "Connection",
        schema: Optional[str] = None,
        filter_names: Optional[Collection[str]] = None,
        scope: Any = None,
        kind: Any = None,
        **kw: Any,
    ) -> Iterable[Tuple[Any, Any]]:
        tables = self._duckdb_relations(
            connection, schema, filter_names, scope, kind, kw.get("info_cache")
        )
        rows = self._duckdb_constraint_rows(
            connection, "PRIMARY KEY", tables, kw.get("info_cache")
        )
        constraints = {
            table_name: {
                "name": row["constraint_name"],
                "constrained_columns": list(row["constraint_column_names"] or []),
            }
            for table_name, (row, *_) in rows.items()
        }
        return self._iter_reflection_results(
            schema, tables, constraints, ReflectionDefaults.pk_constraint
        )

    @cache  # type: ignore[call-arg]
    def get_foreign_keys(
        self,
        connection: "Connection",
        table_name: str,
        schema: Optional[str] = None,
        postgresql_ignore_search_path: bool = False,
        **kw: Any,
    ) -> List["ReflectedForeignKeyConstraint"]:
        return self._get_single_reflection_result(
            connection,
            table_name,
            schema,
            self.get_multi_foreign_keys,
            ReflectionDefaults.foreign_keys,
            **kw,
        )

    def get_multi_foreign_keys(
        self,
        connection: "Connection",
        schema: Optional[str] = None,
        filter_names: Optional[Collection[str]] = None,
        scope: Any = None,
        kind: Any = None,
        postgresql_ignore_search_path: bool = False,
        **kw: Any,
    ) -> Iterable[Tuple[Any, Any]]:
        tables = self._duckdb_relations(
            connection, schema, filter_names, scope, kind, kw.get("info_cache")
        )
        rows = self._duckdb_constraint_rows(
            connection, "FOREIGN KEY", tables, kw.get("info_cache")
        )
        referenced = self._column_spellings(
            connection,
            {
                (*tables[name], row["referenced_table"].lower())
                for name, constraints in rows.items()
                for row in constraints
            },
            kw.get("info_cache"),
        )
        # DuckDB foreign keys stay within the resolved child's schema.
        referred_schemas: Dict[str, Optional[str]] = {}
        if rows and schema is None:
            current_database, current_schema = connection.execute(
                text("SELECT current_database(), current_schema()")
            ).one()
            quote = self.identifier_preparer.quote
            for table_name, (database_name, schema_name) in tables.items():
                referred_schemas[table_name] = (
                    None
                    if (database_name, schema_name)
                    == (current_database, current_schema)
                    else schema_name
                    if database_name == current_database
                    else f"{quote(database_name)}.{quote(schema_name)}"
                )
        foreign_keys: Dict[str, List[Dict[str, Any]]] = {}
        for table_name, table_rows in rows.items():
            database_name, schema_name = tables[table_name]
            foreign_keys[table_name] = []
            for row in table_rows:
                # REFERENCES keeps the names as written. DuckDB resolves them
                # case-insensitively, so report the referenced table's own
                # spelling, as for any other reflected name.
                referred_table, referred_columns = referenced.get(
                    (database_name, schema_name, row["referenced_table"].lower()),
                    (row["referenced_table"], {}),
                )
                foreign_keys[table_name].append(
                    {
                        "name": row["constraint_name"],
                        "constrained_columns": list(row["constraint_column_names"]),
                        "referred_schema": schema
                        if schema is not None
                        else referred_schemas.get(table_name),
                        "referred_table": referred_table,
                        "referred_columns": [
                            referred_columns.get(column.lower(), column)
                            for column in row["referenced_column_names"]
                        ],
                        "options": {},
                        "comment": None,
                    }
                )
        return self._iter_reflection_results(
            schema, tables, foreign_keys, ReflectionDefaults.foreign_keys
        )

    @cache  # type: ignore[call-arg]
    def get_unique_constraints(
        self,
        connection: "Connection",
        table_name: str,
        schema: Optional[str] = None,
        **kw: Any,
    ) -> List["ReflectedUniqueConstraint"]:
        return self._get_single_reflection_result(
            connection,
            table_name,
            schema,
            self.get_multi_unique_constraints,
            ReflectionDefaults.unique_constraints,
            **kw,
        )

    def get_multi_unique_constraints(
        self,
        connection: "Connection",
        schema: Optional[str] = None,
        filter_names: Optional[Collection[str]] = None,
        scope: Any = None,
        kind: Any = None,
        **kw: Any,
    ) -> Iterable[Tuple[Any, Any]]:
        tables = self._duckdb_relations(
            connection, schema, filter_names, scope, kind, kw.get("info_cache")
        )
        rows = self._duckdb_constraint_rows(
            connection, "UNIQUE", tables, kw.get("info_cache")
        )
        unique_constraints = {
            table_name: [
                {
                    "name": row["constraint_name"],
                    "column_names": list(row["constraint_column_names"]),
                    "comment": None,
                }
                for row in table_rows
            ]
            for table_name, table_rows in rows.items()
        }
        return self._iter_reflection_results(
            schema, tables, unique_constraints, ReflectionDefaults.unique_constraints
        )

    @cache  # type: ignore[call-arg]
    def get_check_constraints(
        self,
        connection: "Connection",
        table_name: str,
        schema: Optional[str] = None,
        **kw: Any,
    ) -> List["ReflectedCheckConstraint"]:
        return self._get_single_reflection_result(
            connection,
            table_name,
            schema,
            self.get_multi_check_constraints,
            ReflectionDefaults.check_constraints,
            **kw,
        )

    def get_multi_check_constraints(
        self,
        connection: "Connection",
        schema: Optional[str] = None,
        filter_names: Optional[Collection[str]] = None,
        scope: Any = None,
        kind: Any = None,
        **kw: Any,
    ) -> Iterable[Tuple[Any, Any]]:
        tables = self._duckdb_relations(
            connection, schema, filter_names, scope, kind, kw.get("info_cache")
        )
        rows = self._duckdb_constraint_rows(
            connection, "CHECK", tables, kw.get("info_cache")
        )
        check_constraints = {
            table_name: [
                {
                    "name": row["constraint_name"],
                    "sqltext": _strip_enclosing_parentheses(row["expression"] or ""),
                    "comment": None,
                }
                for row in table_rows
            ]
            for table_name, table_rows in rows.items()
        }
        return self._iter_reflection_results(
            schema, tables, check_constraints, ReflectionDefaults.check_constraints
        )

    @cache  # type: ignore[call-arg]
    def get_indexes(
        self,
        connection: "Connection",
        table_name: str,
        schema: Optional[str] = None,
        **kw: Any,
    ) -> List["ReflectedIndex"]:  # type: ignore[override]
        return self._get_single_reflection_result(
            connection,
            table_name,
            schema,
            self.get_multi_indexes,
            ReflectionDefaults.indexes,
            **kw,
        )

    # the following methods are for SQLA2 compatibility
    def get_multi_indexes(
        self,
        connection: "Connection",
        schema: Optional[str] = None,
        filter_names: Optional[Collection[str]] = None,
        scope: Any = None,
        kind: Any = None,
        **kw: Any,
    ) -> Iterable[Tuple[Any, Any]]:
        tables = self._duckdb_relations(
            connection, schema, filter_names, scope, kind, kw.get("info_cache")
        )
        stmt, params = self._duckdb_reflection_stmt(
            "duckdb_indexes()",
            (
                "database_name, schema_name, table_name, index_name, "
                "CAST(expressions AS VARCHAR[]) AS expressions, is_unique"
            ),
            schema=None,
            filter_names=list(tables),
            suffix="ORDER BY table_name, index_name",
        )
        indexes: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        index_rows = list(
            self._rows_for_reflected_relations(
                connection.execute(stmt, params).mappings(), tables
            )
        )
        table_columns = self._column_spellings(
            connection,
            {
                (row["database_name"], row["schema_name"], row["table_name"].lower())
                for row in index_rows
            },
            kw.get("info_cache"),
        )
        for row in index_rows:
            expressions, column_names = self._reflect_duckdb_index_expressions(
                row["expressions"]
            )
            # Index DDL keeps the identifiers as written. DuckDB matches them
            # to columns case-insensitively, so report the column's own name.
            key = (row["database_name"], row["schema_name"], row["table_name"].lower())
            _, columns = table_columns.get(key, (None, {}))
            column_names = [
                None if name is None else columns.get(name.lower())
                for name in column_names
            ]
            reflected_index: Dict[str, Any] = {
                "name": row["index_name"],
                "column_names": column_names,
                "unique": bool(row["is_unique"]),
            }
            if any(column_name is None for column_name in column_names):
                reflected_index["expressions"] = expressions
            indexes[row["table_name"]].append(reflected_index)
        return self._iter_reflection_results(
            schema, tables, indexes, ReflectionDefaults.indexes
        )

    def get_multi_table_comment(
        self,
        connection: "Connection",
        schema: Optional[str] = None,
        filter_names: Optional[Collection[str]] = None,
        scope: Any = None,
        kind: Any = None,
        **kw: Any,
    ) -> Iterable[Tuple[Any, Any]]:
        rows = self._duckdb_relation_rows(
            connection, schema, filter_names, scope, kind, kw.get("info_cache")
        )
        return [
            (
                (self._reflection_schema_key(schema), row["table_name"]),
                {"text": row["comment"]},
            )
            for row in rows
        ]

    @cache  # type: ignore[call-arg]
    def get_temp_table_names(  # type: ignore[no-untyped-def]
        self, connection: "Connection", **kw: "Any"
    ):
        rows = connection.execute(
            text(
                "SELECT table_name FROM duckdb_tables() "
                "WHERE temporary AND NOT internal ORDER BY table_name"
            )
        )
        return [table_name for (table_name,) in rows]

    @cache  # type: ignore[call-arg]
    def get_temp_view_names(  # type: ignore[no-untyped-def]
        self, connection: "Connection", schema: "Optional[str]" = None, **kw: "Any"
    ):
        rows = connection.execute(
            text(
                "SELECT view_name FROM duckdb_views() "
                "WHERE temporary AND NOT internal ORDER BY view_name"
            )
        )
        return [view_name for (view_name,) in rows]

    @cache  # type: ignore[call-arg]
    def get_enums(  # type: ignore[no-untyped-def]
        self, connection: "Connection", schema: "Optional[str]" = None, **kw: "Any"
    ):
        """User-defined ENUM types; ``schema="*"`` lists every schema.

        PostgreSQL's pg_type query also returned DuckDB's built-in ``enum``
        type, without labels.
        """
        sql = (
            "SELECT database_name, schema_name, type_name, labels, "
            "database_name = current_database() AS in_current_database, "
            "database_name = current_database() "
            "AND schema_name = current_schema() AS visible "
            "FROM duckdb_types() WHERE logical_type = 'ENUM' AND NOT internal\n"
        )
        params: Dict[str, Any] = {}
        if schema != "*":
            where_sql, params = self._build_query_where(
                schema_name=schema, default_to_current_schema=True
            )
            sql += where_sql
        sql += "ORDER BY database_name, schema_name, type_name"
        quote = self.identifier_preparer.quote
        return [
            {
                "name": row["type_name"],
                "schema": row["schema_name"]
                if row["in_current_database"]
                else f"{quote(row['database_name'])}.{quote(row['schema_name'])}",
                "visible": bool(row["visible"]),
                "labels": list(row["labels"] or []),
            }
            for row in connection.execute(text(sql), params).mappings()
        ]

    @cache  # type: ignore[call-arg]
    def has_schema(self, connection: "Connection", schema: str, **kw: Any) -> bool:
        """Whether ``schema`` (``schema`` or ``database.schema``) exists."""
        database_name, schema_name = self.identifier_preparer._separate(schema)
        sql = (
            "SELECT 1 FROM duckdb_schemas() "
            "WHERE lower(schema_name) = lower(:schema_name)"
        )
        params = {"schema_name": schema_name}
        if database_name is not None:
            sql += " AND lower(database_name) = lower(:database_name)"
            params["database_name"] = database_name
        return connection.execute(text(sql + " LIMIT 1"), params).first() is not None

    @cache  # type: ignore[call-arg]
    def get_table_options(
        self,
        connection: "Connection",
        table_name: str,
        schema: Optional[str] = None,
        **kw: Any,
    ) -> Dict[str, Any]:
        return self._get_single_reflection_result(
            connection, table_name, schema, self.get_multi_table_options, dict, **kw
        )

    def get_multi_table_options(
        self,
        connection: "Connection",
        schema: Optional[str] = None,
        filter_names: Optional[Collection[str]] = None,
        scope: Any = None,
        kind: Any = None,
        **kw: Any,
    ) -> Iterable[Tuple[Any, Any]]:
        table_names = self._duckdb_relations(
            connection, schema, filter_names, scope, kind, kw.get("info_cache")
        )
        return self._iter_reflection_results(schema, table_names, {}, dict)

    def create_connect_args(self, url: SAURL) -> Tuple[tuple, dict]:
        unsupported = [
            name
            for name in ("username", "password", "host", "port")
            if getattr(url, name) is not None
        ]
        if unsupported:
            raise ArgumentError(
                f"DuckDB URLs do not take a {', '.join(unsupported)}. Use three "
                "slashes before the database, for example duckdb:///md:my_db or "
                "duckdb:///path/to/file.duckdb, and pass credentials such as "
                "motherduck_token in the query or connect_args."
            )
        opts = url.translate_connect_args(database="database")
        database = opts.get("database")
        if database in {None, ""}:
            database = ":memory:"
        opts["database"], opts["url_config"] = split_database_and_url_config(
            database, dict(url.query)
        )
        return (), opts

    @classmethod
    def import_dbapi(cls) -> Any:
        return cls.dbapi()

    def _get_execution_options(self, context: Optional[Any]) -> Dict[str, Any]:
        if context is None:
            return {}
        return getattr(context, "execution_options", {}) or {}

    def _bulk_insert_register_columns(
        self, context: Any, parameters: Sequence[Any]
    ) -> Optional[List[str]]:
        """Column names for the register fast path, or None when it can't apply."""
        if not parameters:
            return None
        compiled = getattr(context, "compiled", None)
        if compiled is None:
            return None
        if getattr(compiled, "effective_returning", None):
            return None
        stmt = getattr(compiled, "statement", None)
        table = getattr(stmt, "table", None)
        if table is None:
            return None
        # A SELECT bind can share a name with a target column without being
        # its value. The SELECT also controls how many rows each set inserts.
        if getattr(stmt, "select", None) is not None:
            return None
        if getattr(stmt, "_post_values_clause", None) is not None:
            return None
        # The register path replaces VALUES with a column projection. Explicit
        # expressions and SQL defaults must retain their original compiled SQL.
        if getattr(stmt, "_values", None) or getattr(stmt, "_ordered_values", None):
            return None
        # The rewritten INSERT ... SELECT would drop prefixes (OR REPLACE,
        # OR IGNORE), hints and CTEs.
        if (
            getattr(stmt, "_prefixes", None)
            or getattr(stmt, "_hints", None)
            or getattr(stmt, "_statement_hints", None)
            or getattr(stmt, "_independent_ctes", None)
        ):
            return None
        if any(
            column.default is not None
            and (column.default.is_clause_element or column.default.is_sequence)
            for column in table.columns
        ):
            return None

        column_keys = getattr(compiled, "positiontup", None)
        if not column_keys:
            column_keys = getattr(compiled, "column_keys", None)
        if not column_keys:
            column_keys = _infer_bulk_insert_column_keys(parameters)
        if not column_keys:
            return None

        column_names = [
            str(getattr(column_key, "key", column_key)) for column_key in column_keys
        ]
        # Bind keys need not be physical column names. Decline the optimization
        # unless the mapping is unambiguous; normal executemany handles these.
        if any(key not in table.c or table.c[key].name != key for key in column_names):
            return None
        for name in column_names:
            pending = [table.c[name].type.dialect_impl(self)]
            while pending:
                type_impl = pending.pop()
                if type_impl._has_bind_expression or isinstance(
                    type_impl, (Map, UnionType)
                ):
                    # Processed MAP key/value dictionaries infer as STRUCT,
                    # and a registered value cannot be cast to a UNION.
                    return None
                if isinstance(type_impl, sqltypes.TypeDecorator):
                    pending.append(type_impl.impl)
                elif isinstance(type_impl, (sqltypes.ARRAY, FixedArray)):
                    pending.append(type_impl.item_type.dialect_impl(self))
                elif isinstance(type_impl, Struct):
                    pending.extend(
                        member.dialect_impl(self)
                        for _, member in type_impl._fields or ()
                    )
        return column_names

    def _bulk_insert_type_impl(self, type_: Any) -> Any:
        type_impl = sqltypes.to_instance(type_).dialect_impl(self)
        while isinstance(type_impl, sqltypes.TypeDecorator):
            type_impl = type_impl.impl.dialect_impl(self)
        return type_impl

    def _bulk_insert_numeric_columns(
        self, context: Any, column_names: Sequence[str]
    ) -> Set[str]:
        table = context.compiled.statement.table
        return {
            name
            for name in column_names
            if isinstance(
                self._bulk_insert_type_impl(table.c[name].type),
                (sqltypes.Integer, sqltypes.Numeric, sqltypes.Float),
            )
        }

    def _has_only_numeric_members(self, type_: Any) -> bool:
        """Whether a LIST, ARRAY or STRUCT type holds only numeric members."""
        type_impl = self._bulk_insert_type_impl(type_)
        if isinstance(type_impl, (sqltypes.ARRAY, FixedArray)):
            members = [type_impl.item_type]
        elif isinstance(type_impl, Struct):
            members = [member for _, member in type_impl._fields or ()]
        else:
            return isinstance(
                type_impl, (sqltypes.Integer, sqltypes.Numeric, sqltypes.Float)
            )
        return bool(members) and all(map(self._has_only_numeric_members, members))

    def _build_bulk_insert_data(
        self, context: Any, parameters: Sequence[Any], column_names: List[str]
    ) -> Any:
        table = context.compiled.statement.table
        numeric = self._bulk_insert_numeric_columns(context, column_names)
        numeric_leaves = {
            name
            for name in column_names
            if name not in numeric
            and self._has_only_numeric_members(table.c[name].type)
        }
        return _build_bulk_insert_data(
            parameters, column_names, numeric, numeric_leaves
        )

    def _reaches_copy_threshold(self, context: Any, parameters: Sequence[Any]) -> bool:
        options = self._get_execution_options(context)
        copy_threshold = options.get(
            "duckdb_copy_threshold", self.duckdb_copy_threshold
        )
        return bool(copy_threshold) and len(parameters) >= copy_threshold

    def _routes_insertmanyvalues_to_register(self, context: Any) -> bool:
        """Whether a multi-row INSERT should use the register fast path.

        ``use_insertmanyvalues_wo_returning`` sends every multi-row INSERT
        through batched multi-VALUES statements, which bypass
        ``do_executemany``; large plain INSERTs are switched back so they load
        through a registered Arrow table or DataFrame instead.
        """
        parameters = context.parameters
        if not _has_bulk_insert_data_library() or not self._reaches_copy_threshold(
            context, parameters
        ):
            return False
        columns = self._bulk_insert_register_columns(context, parameters)
        if columns is None:
            return False
        data = self._build_bulk_insert_data(context, parameters, columns)
        if data is None:
            return False
        # Cursor and dialect listeners run after this decision. They can
        # replace values or mutate them in place, so identity alone can't
        # establish that this preflight conversion is still current.
        if not (
            context.root_connection.dispatch.before_cursor_execute
            or context.dialect.dispatch.do_executemany
        ):
            context._duckdb_bulk_data = data
        return True

    def _bulk_insert_via_register(
        self,
        cursor: Any,
        context: Any,
        parameters: Sequence[Any],
    ) -> bool:
        column_names = self._bulk_insert_register_columns(context, parameters)
        if column_names is None:
            return False
        table = context.compiled.statement.table
        data = getattr(context, "_duckdb_bulk_data", None)
        if data is None:
            data = self._build_bulk_insert_data(context, parameters, column_names)
        else:
            del context._duckdb_bulk_data
        if data is None:
            return False

        view_name = f"__duckdb_sa_bulk_{uuid.uuid4().hex}"
        dbapi_conn = cursor.connection
        preparer: Any = getattr(
            context, "identifier_preparer", self.identifier_preparer
        )
        target = preparer.format_table(table)
        schema_translate_map = self._get_execution_options(context).get(
            "schema_translate_map"
        )
        if schema_translate_map:
            render_schema_translates = getattr(
                preparer, "_render_schema_translates", None
            )
            if render_schema_translates is None:
                return False
            target = render_schema_translates(target, schema_translate_map)
        columns = ", ".join(preparer.quote(col) for col in column_names)
        insert_sql = (
            f"INSERT INTO {target} ({columns}) SELECT {columns} FROM {view_name}"
        )
        sample = self._widen_pandas_analyze_sample(dbapi_conn, data)
        try:
            dbapi_conn.register(view_name, data)
            cursor.execute(insert_sql)
        finally:
            try:
                dbapi_conn.unregister(view_name)
            except Exception:
                pass
            if sample is not None:
                # Through the connection, not the cursor, so the cursor keeps
                # the INSERT's row count. After a failed INSERT in an open
                # transaction DuckDB refuses the SET, and the wider sample
                # stays on this connection, which only slows later scans.
                try:
                    dbapi_conn.execute(f"SET pandas_analyze_sample = {sample}")
                except Exception:
                    pass
        return True

    @staticmethod
    def _widen_pandas_analyze_sample(dbapi_conn: Any, data: Any) -> Optional[int]:
        """Make DuckDB type a DataFrame from every row, not from a sample.

        Return the previous ``pandas_analyze_sample`` to restore, or None
        when nothing changed. The setting is per connection.
        """
        rows = _pandas_rows_to_analyze(data)
        if rows is None:
            return None
        # fetchall() finishes the result: DuckDB 2.0 refuses register() while
        # a result is unfinished.
        previous = dbapi_conn.execute(
            "SELECT current_setting('pandas_analyze_sample')"
        ).fetchall()[0][0]
        if rows <= previous:
            return None
        dbapi_conn.execute(f"SET pandas_analyze_sample = {int(rows)}")
        return int(previous)

    def do_executemany(
        self, cursor: Any, statement: Any, parameters: Any, context: Optional[Any] = ...
    ) -> None:
        # 1.4 sends Core RETURNING through executemany. DuckDB retains only
        # the last result, so drain each set before submitting the next one.
        if (
            not SQLALCHEMY_2
            and parameters
            and getattr(getattr(context, "compiled", None), "returning", None)
        ):
            rows = []
            for values in parameters:
                cursor.execute(statement, values)
                rows.extend(cursor.fetchall())
            cursor._store_buffered_result(rows, cursor.description, len(rows))
            return
        if (
            context is not None
            and getattr(context, "isinsert", False)
            # A cursor event can redirect or rewrite the statement. In that
            # case execute its SQL verbatim instead of rebuilding the INSERT.
            and statement == context.statement
            and parameters
            and isinstance(parameters, (list, tuple))
        ):
            if self._reaches_copy_threshold(context, parameters):
                if self._bulk_insert_via_register(cursor, context, parameters):
                    return None
        return DefaultDialect.do_executemany(
            self, cursor, statement, parameters, context
        )

    def is_disconnect(self, e: Exception, connection: Any, cursor: Any) -> bool:
        if isinstance(e, duckdb.Error):
            if isinstance(e, _DUCKDB_CONNECTION_EXCEPTIONS):
                return True
            # Every other OperationalError subclass (IOException, HTTPException,
            # TransactionException, ResourceInUseException on DuckDB 2.0, ...)
            # reports a failure on a connection that is still usable, in a
            # message that can quote paths or names such as "socket_events".
            # Invalidating it would discard the pooled connection and, for
            # :memory:, the whole database. Only a plain OperationalError is
            # matched by its message.
            if type(e) is not duckdb.OperationalError:
                return False
        message = str(e).lower()
        return any(pattern in message for pattern in DISCONNECT_ERROR_PATTERNS)

    def _prepare_retry(self, cursor: Any) -> bool:
        """Return whether the failed statement can run again on this connection.

        A failed statement aborts DuckDB's open transaction, so a retry inside
        it can only fail with "Current transaction is aborted". Retrying is safe
        outside an explicit transaction, or when the failed statement was the
        first one in its transaction: rolling back and beginning again then
        loses no earlier work.
        """
        connection = cast(Any, getattr(cursor, "connection", None))
        statements = getattr(connection, "_transaction_statements", None)
        if statements is None:
            return True
        if statements > 1:
            return False
        connection.rollback()
        connection.begin()
        return True

    def _execute_with_retry(
        self,
        statement: str,
        context: Optional[Any],
        executor: Callable[[], Any],
        cursor: Any = None,
    ) -> Any:
        options = self._get_execution_options(context)
        retry_count = int(options.get("duckdb_retry_count", 0) or 0)
        if options.get("duckdb_retry_on_transient") and retry_count == 0:
            retry_count = 1
        if retry_count <= 0 or not _is_idempotent_statement(statement):
            return executor()
        connection = getattr(cursor, "connection", None)
        if isinstance(connection, ConnectionWrapper):
            # Buffer another cursor's unread rows before the retry loop, so a
            # failure fetching them is reported, not retried as this
            # statement's failure (the retry's rollback would drop them).
            connection._buffer_pending_result(cursor)
        backoff = options.get("duckdb_retry_backoff")
        attempt = 0
        first_error: Optional[Exception] = None
        while True:
            try:
                return executor()
            except Exception as exc:
                if first_error is not None and _is_aborted_transaction_error(exc):
                    # a transaction the dialect does not track (a raw BEGIN)
                    # was aborted by the first failure; report that failure
                    raise first_error from None
                if attempt >= retry_count or not _is_transient_error(exc):
                    raise
                if not self._prepare_retry(cursor):
                    raise
                first_error = first_error or exc
                attempt += 1
                if backoff:
                    time.sleep(float(backoff))

    def do_execute(
        self,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Optional[Any] = None,
    ) -> None:
        def executor() -> Any:
            return DefaultDialect.do_execute(
                self, cursor, statement, parameters, context
            )

        self._execute_with_retry(statement, context, executor, cursor)

    def do_execute_no_params(
        self, cursor: Any, statement: str, context: Optional[Any] = None
    ) -> None:
        def executor() -> Any:
            return DefaultDialect.do_execute_no_params(self, cursor, statement, context)

        self._execute_with_retry(statement, context, executor, cursor)

    def _pg_class_filter_scope_schema(
        self,
        query: Select,
        schema: Optional[str],
        scope: Any,
        pg_class_table: Any = None,
    ) -> Any:
        # Scope by schema, but strip any database prefix (DuckDB uses db.schema).
        # This will not work if a schema or table name is not unique!
        schema_arg = schema
        if schema is not None:
            _, schema_name = self.identifier_preparer._separate(schema)
            schema_arg = schema_name
        return super()._pg_class_filter_scope_schema(
            query,
            schema=schema_arg,
            scope=scope,
            pg_class_table=pg_class_table,
        )

    # Reflect columns from duckdb_columns() rather than PostgreSQL's pg_catalog
    # queries, which do not map DuckDB types or attached databases.
    def get_multi_columns(
        self,
        connection: "Connection",
        schema: Optional[str] = None,
        filter_names: Optional[Collection[str]] = None,
        scope: Any = None,
        kind: Any = None,
        **kw: Any,
    ) -> Any:
        relations = self._duckdb_relations(
            connection, schema, filter_names, scope, kind, kw.get("info_cache")
        )
        if not relations:
            return iter(())
        rows = self._duckdb_column_rows(
            connection, None, list(relations), kw.get("info_cache"), relations
        )
        columns = self._duckdb_columns_from_rows(connection, rows)
        schema_key = self._reflection_schema_key(schema)
        return (
            ((schema_key, table_name), table_columns)
            for table_name, table_columns in columns.items()
        )


class QuackDialect(Dialect):
    """Proxied DuckDB sessions using duckdb+quack://:token@host:port[/catalog]."""

    driver = "quack"
    supports_statement_cache = True
    _hide_parameters = False

    def create_connect_args(self, url: SAURL) -> Tuple[tuple, dict]:
        return (), {"quack": quack_config(url)}

    def connect(self, *cargs: Any, **cparams: Any) -> Any:
        config = cparams.pop("quack")
        if cargs or cparams.get("database") not in (None, "", ":memory:"):
            raise ArgumentError("Quack requires an in-memory client database")
        connection = super().connect(**cparams)
        try:
            connection._quack = QuackSession(
                connection,
                config,
                self.identifier_preparer.quote_identifier,
                self._hide_parameters,
            )
        except BaseException:
            connection.close()
            raise
        return connection

    @classmethod
    def get_pool_class(cls, url: SAURL) -> type[pool.Pool]:
        return _pool_class_from_override(_pool_override_from_url(url)) or pool.NullPool

    @classmethod
    def engine_created(cls, engine: Any) -> None:
        super().engine_created(engine)
        engine.dialect._hide_parameters = engine.hide_parameters
        if not isinstance(engine.pool, pool.NullPool):
            event.listen(engine, "checkout", checkout_quack)

    def is_disconnect(self, e: Exception, connection: Any, cursor: Any) -> bool:
        return quack_disconnect(e) or super().is_disconnect(e, connection, cursor)

    def detect_autocommit_setting(self, dbapi_connection: Any) -> bool:
        # skip_autocommit_rollback must still clean up a manual BEGIN.
        return (
            dbapi_connection.autocommit
            and dbapi_connection._transaction_statements is None
        )

    def _reaches_copy_threshold(self, context: Any, parameters: Sequence[Any]) -> bool:
        # register() would create the data source on the client only.
        return False


def _register_alembic_support() -> None:
    """Register the Alembic implementation once Alembic has been imported.

    Alembic is optional and heavy to import, so it is only loaded when the
    application (for example the ``alembic`` command running ``env.py``) has
    imported it already.
    """
    if "alembic" not in sys.modules or "duckdb_sqlalchemy.alembic_impl" in sys.modules:
        return
    try:
        from . import alembic_impl  # noqa: F401
    except Exception as exc:  # pragma: no cover - depends on the Alembic version
        warnings.warn(
            f"duckdb_sqlalchemy could not register its Alembic support: {exc}",
            DuckDBEngineWarning,
            stacklevel=2,
        )


_register_alembic_support()


if SQLALCHEMY_VERSION >= Version("2.0.14"):
    from sqlalchemy import TryCast  # type: ignore[attr-defined]

    @compiles(TryCast, "duckdb")  # type: ignore[misc]
    def visit_try_cast(
        instance: TryCast,
        compiler: Any,
        **kw: Any,
    ) -> str:
        return "TRY_CAST({} AS {})".format(
            compiler.process(instance.clause, **kw),
            compiler.process(instance.typeclause, **kw),
        )
