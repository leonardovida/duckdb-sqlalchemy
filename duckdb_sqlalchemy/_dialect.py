"""The SQLAlchemy dialects for DuckDB and for proxied Quack sessions."""

import os
import sys
import time
import uuid
import warnings
import weakref
from functools import partial
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    List,
    Optional,
    Sequence,
    Set,
    Tuple,
    cast,
)

import duckdb
import sqlalchemy
from sqlalchemy import event, pool, util
from sqlalchemy import schema as sa_schema
from sqlalchemy import types as sqltypes
from sqlalchemy.dialects.postgresql import INTERVAL, UUID
from sqlalchemy.dialects.postgresql.base import PGDialect
from sqlalchemy.engine.default import DefaultDialect
from sqlalchemy.engine.url import URL as SAURL
from sqlalchemy.exc import ArgumentError, ProgrammingError

from ._bulk_insert import build_bulk_insert_data as _build_bulk_insert_data
from ._bulk_insert import has_bulk_insert_data_library as _has_bulk_insert_data_library
from ._bulk_insert import (
    infer_bulk_insert_column_keys as _infer_bulk_insert_column_keys,
)
from ._bulk_insert import pandas_rows_to_analyze as _pandas_rows_to_analyze
from ._compiler import (
    DuckDBCompiler,
    DuckDBDate,
    DuckDBDateTime,
    DuckDBFloat,
    DuckDBInterval,
    DuckDBJSONIndex,
    DuckDBJSONPath,
    DuckDBLargeBinary,
    DuckDBNullType,
    DuckDBNumeric,
    DuckDBTime,
)
from ._connect import _prepare_connection_params, _redacted_connect_error
from ._dbapi import DBAPI, ConnectionWrapper, _is_no_active_transaction_rollback
from ._ddl import (
    DuckDBDDLCompiler,
    DuckDBENUM,
    DuckDBTypeCompiler,
)
from ._execution import DuckDBExecutionContext
from ._hints import add_hint
from ._pool import (
    _default_pool_class_for_database,
    _pool_class_from_override,
    _pool_override_from_url,
)
from ._prepared import quack_disconnect
from ._quack import QuackSession, checkout_quack, quack_config
from ._reflection import ReflectionDialect
from ._statements import (
    DISCONNECT_ERROR_PATTERNS,
    _is_aborted_transaction_error,
    _is_idempotent_statement,
    _is_transient_error,
)
from ._supports import (
    SQLALCHEMY_2,
    DuckDBEngineWarning,
    has_comment_support,
    supports_user_agent,
)
from ._validation import validate_extension_name
from ._version import __version__
from .capabilities import get_capabilities
from .config import apply_config, set_only_config
from .datatypes import (
    DuckDBArray,
    DuckDBInteger,
    FixedArray,
    Map,
    Struct,
)
from .datatypes import Union as UnionType
from .motherduck import split_database_and_url_config

if TYPE_CHECKING or SQLALCHEMY_2:
    from ._compiler import DuckDBUuid

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection
    from sqlalchemy.engine.interfaces import IsolationLevel

    from .capabilities import DuckDBCapabilities

sqlalchemy_version = sqlalchemy.__version__


_DUCKDB_CONNECTION_EXCEPTIONS: Tuple[type, ...] = tuple(
    cls
    for cls in (getattr(duckdb, "ConnectionException", None),)
    if isinstance(cls, type)
)


# The filesystem each open database holds for a protocol.
_registered_filesystems: "weakref.WeakValueDictionary[Tuple[str, str], Any]" = (
    weakref.WeakValueDictionary()
)


def _register_filesystem(conn: Any, database: str, filesystem: Any) -> None:
    """Register an fsspec filesystem once per database.

    Every connection to a file or named ``:memory:`` database shares its
    filesystems, and DuckDB refuses to register a protocol again. A different
    filesystem for the same protocol still raises.
    """
    if not database.startswith(":memory:"):
        database = os.path.abspath(database)
    key = (database, str(getattr(filesystem, "protocol", None)))
    try:
        conn.register_filesystem(filesystem)
    except duckdb.Error as exc:
        if (
            "already been registered" not in str(exc)
            or _registered_filesystems.get(key) is not filesystem
        ):
            raise
    else:
        _registered_filesystems[key] = filesystem


class _LegacyUUID(UUID):
    """The PostgreSQL UUID type for SQLAlchemy 1.4, which parses results as text."""

    cache_ok = True

    def result_processor(self, dialect: Any, coltype: Any) -> None:
        # DuckDB returns uuid.UUID objects.
        return None


def _load_extension(conn: Any, name: str) -> None:
    """Load an extension, installing it first as DuckDB's autoloading does."""
    try:
        conn.execute(f"LOAD {name}")
    except duckdb.IOException as exc:
        if "INSTALL" not in str(exc):
            raise
        install = "SELECT current_setting('autoinstall_known_extensions')"
        if not conn.execute(install).fetchall()[0][0]:
            raise
        conn.execute(f"INSTALL {name}")
        conn.execute(f"LOAD {name}")


class _DialectName:
    """The name "duckdb". Reading it from a dialect registers Alembic support.

    Alembic finds its implementation by this name, so programs that import
    Alembic after they connect, as Optuna does, have it in time.
    """

    def __get__(self, instance: Any, owner: Any) -> str:
        if instance is not None:
            _register_alembic_support()
        return "duckdb"


class Dialect(ReflectionDialect):
    """SQLAlchemy dialect for DuckDB files, in-memory databases and MotherDuck."""

    name = _DialectName()
    driver = "duckdb_sqlalchemy"
    # Used without a DBAPI, as in offline migrations. psycopg2's style doubles
    # every % in the SQL.
    default_paramstyle = DBAPI.paramstyle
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
    insertmanyvalues_page_size = 1000
    use_insertmanyvalues = True
    use_insertmanyvalues_wo_returning = True
    # From one full insertmanyvalues page on, one registered Arrow table is
    # several times faster than VALUES. See docs/performance.md.
    duckdb_copy_threshold = 1000
    _capabilities: "DuckDBCapabilities"
    colspecs = util.update_copy(
        PGDialect.colspecs,
        {
            # the psycopg2 driver registers a _PGNumeric with custom logic for
            # postgres type_codes (such as 701 for float) that duckdb doesn't have
            sqltypes.Numeric: DuckDBNumeric,
            sqltypes.Float: DuckDBFloat,
            sqltypes.Integer: DuckDBInteger,
            sqltypes.Date: DuckDBDate,
            sqltypes.DateTime: DuckDBDateTime,
            sqltypes.Time: DuckDBTime,
            sqltypes.Interval: DuckDBInterval,
            INTERVAL: DuckDBInterval,
            sqltypes.LargeBinary: DuckDBLargeBinary,
            sqltypes.ARRAY: DuckDBArray,
            sqltypes.Enum: DuckDBENUM,
            sqltypes.JSON: sqltypes.JSON,
            sqltypes.JSON.JSONIndexType: DuckDBJSONIndex,
            sqltypes.JSON.JSONIntIndexType: DuckDBJSONIndex,
            sqltypes.JSON.JSONStrIndexType: DuckDBJSONIndex,
            sqltypes.JSON.JSONPathType: DuckDBJSONPath,
            UUID: UUID if SQLALCHEMY_2 else _LegacyUUID,
        },
    )
    if SQLALCHEMY_2:
        colspecs[sqltypes.Uuid] = DuckDBUuid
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
            try:
                conn = duckdb.connect(*cargs, **cparams)
            except duckdb.InvalidInputException as exc:
                late = set_only_config(exc, config)
                if not late:
                    raise
                late |= {k for k in config if k.lower() == "lock_configuration"}
                ext.update({key: config.pop(key) for key in late})
                conn = duckdb.connect(*cargs, **cparams)
        except TypeError as exc:
            raise _redacted_connect_error(exc, cparams) from None
        except duckdb.Error as exc:
            add_hint(exc)
            raise

        try:
            for extension in preload_extensions:
                _load_extension(conn, validate_extension_name(extension))

            for filesystem in filesystems:
                _register_filesystem(conn, cparams["database"], filesystem)

            if ext:
                apply_config(self, conn, ext)
        except BaseException:
            # Do not leak the connection (and its file lock) on setup failure.
            try:
                conn.close()
            except Exception:
                pass
            raise

        wrapper = ConnectionWrapper(conn)
        wrapper._private_memory = cparams.get("database") == ":memory:"
        return wrapper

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

    def do_commit(self, dbapi_connection: Any) -> None:
        try:
            super().do_commit(dbapi_connection)
        except duckdb.Error as exc:
            self._add_hint(exc, dbapi_connection)
            raise

    @staticmethod
    def _add_hint(exc: BaseException, connection: Any) -> None:
        private_memory = getattr(connection, "_private_memory", False)
        add_hint(exc, private_memory=private_memory)

    def do_begin(self, dbapi_connection: Any) -> None:
        try:
            dbapi_connection.begin()
        except duckdb.Error as exc:
            self._add_hint(exc, dbapi_connection)
            raise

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

    def _struct_paths(self, type_: Any, path: Tuple[Any, ...] = ()) -> Set[Any]:
        """Where a type declares STRUCT fields. See ``StructPaths``."""
        type_impl = self._bulk_insert_type_impl(type_)
        if isinstance(type_impl, sqltypes.ARRAY):
            nested = isinstance(
                self._bulk_insert_type_impl(type_impl.item_type), FixedArray
            )
            depths = [type_impl.dimensions or 1]
            if type_impl.dimensions is None and not nested:
                depths = [1, 2, 3]
            return {
                found
                for depth in depths
                for found in self._struct_paths(
                    type_impl.item_type, path + (None,) * depth
                )
            }
        if isinstance(type_impl, FixedArray):
            return self._struct_paths(type_impl.item_type, (*path, None))
        if not isinstance(type_impl, Struct) or not type_impl._fields:
            return set()
        paths = {path}
        for name, member in type_impl._fields:
            paths |= self._struct_paths(member, (*path, name.lower()))
        return paths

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
            parameters,
            column_names,
            numeric,
            numeric_leaves,
            {name: self._struct_paths(table.c[name].type) for name in column_names},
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
        try:
            DefaultDialect.do_executemany(self, cursor, statement, parameters, context)
        except duckdb.Error as exc:
            self._add_hint(exc, cursor.connection)
            raise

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

        try:
            self._execute_with_retry(statement, context, executor, cursor)
        except duckdb.Error as exc:
            self._add_hint(exc, cursor.connection)
            raise
        if isinstance(context, DuckDBExecutionContext):
            context._add_page_rowcount(cursor)

    def do_execute_no_params(
        self, cursor: Any, statement: str, context: Optional[Any] = None
    ) -> None:
        def executor() -> Any:
            return DefaultDialect.do_execute_no_params(self, cursor, statement, context)

        try:
            self._execute_with_retry(statement, context, executor, cursor)
        except duckdb.Error as exc:
            self._add_hint(exc, cursor.connection)
            raise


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


_tried_alembic_support = False


def _register_alembic_support() -> None:
    """Register the Alembic implementation once Alembic has been imported.

    Alembic is optional and heavy to import, so it is only loaded when the
    application (for example the ``alembic`` command running ``env.py``) has
    imported it already.
    """
    global _tried_alembic_support
    # Alembic sets __version__ at the end of its own import.
    if _tried_alembic_support or not hasattr(sys.modules.get("alembic"), "__version__"):
        return
    _tried_alembic_support = True
    try:
        from . import alembic_impl  # noqa: F401
    except Exception as exc:  # pragma: no cover - depends on the Alembic version
        warnings.warn(
            f"duckdb_sqlalchemy could not register its Alembic support: {exc}",
            DuckDBEngineWarning,
            stacklevel=2,
        )


_register_alembic_support()
