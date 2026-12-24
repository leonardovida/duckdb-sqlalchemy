"""DBAPI shim: the connection and cursor wrappers around DuckDBPyConnection.

Every cursor shares one DuckDB connection and its single open result, so the
wrappers buffer an unread result before another statement replaces it, report
DML row counts, and keep raw transaction statements in step with SQLAlchemy.
"""

import re
import weakref
from collections import deque
from functools import partial
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
)

import duckdb
from packaging.version import Version
from sqlalchemy.exc import InvalidRequestError

from ._parameters import convert_parameters
from ._statements import _dml_count_operation, _transaction_end
from ._supports import SQLALCHEMY_2

if TYPE_CHECKING:
    from ._quack import QuackSession


class InterfaceError(duckdb.Error):
    """The one PEP 249 exception that duckdb does not define. Never raised."""


class DBAPI:
    # SQLAlchemy 1.4 lacks the numeric_dollar parameter style.
    paramstyle = "numeric_dollar" if SQLALCHEMY_2 else "qmark"
    apilevel = duckdb.apilevel
    threadsafety = duckdb.threadsafety

    # The PEP 249 names, which tools read from ``engine.dialect.dbapi``.
    Warning = duckdb.Warning
    Error = duckdb.Error
    InterfaceError = InterfaceError
    # DuckDB 1.3 defines DatabaseError without exporting it.
    DatabaseError = duckdb.OperationalError.__mro__[1]
    DataError = duckdb.DataError
    OperationalError = duckdb.OperationalError
    IntegrityError = duckdb.IntegrityError
    InternalError = duckdb.InternalError
    ProgrammingError = duckdb.ProgrammingError
    NotSupportedError = duckdb.NotSupportedError
    TransactionException = duckdb.TransactionException
    ParserException = duckdb.ParserException

    @staticmethod
    def Binary(x: Any) -> Any:
        return x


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
# Unread rows kept in Python when a rollback or close releases the connection
# under a result that is still referenced. Every pool checkin rolls back, so the
# limit stops a partly read result from being downloaded in full.
RELEASED_RESULT_ROW_LIMIT = 10_000

# Relation methods that replace DB-API fetch names relations do not have.
_RELATION_FETCH_ALIASES = {"fetch_df": "df"}


class ConnectionWrapper:
    __c: duckdb.DuckDBPyConnection
    notices: List[str]
    # True (isolation_level="AUTOCOMMIT") makes begin() a no-op, so DuckDB
    # commits every statement on its own.
    autocommit = False
    closed = False
    # True for a plain :memory: database, which other threads cannot see.
    _private_memory = False

    def __init__(self, c: duckdb.DuckDBPyConnection) -> None:
        self.__c = c
        self._quack: Optional["QuackSession"] = None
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
        # checkin. Unlike commit(), it keeps only a bounded number of unread
        # rows, so it never downloads the rest of a large partly read result.
        pending = self._pending_cursor() if self._pending_cursor is not None else None
        try:
            if pending is not None:
                pending._release_result()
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
                pending._release_result()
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


def _relation_arrow_table(relation: Any) -> Any:
    """Read a relation as an Arrow table, under this DuckDB version's name."""
    for name in ("to_arrow_table", "fetch_arrow_table", "arrow"):
        fetch = getattr(relation, name, None)
        if fetch is not None:
            table = fetch()
            return table.read_all() if hasattr(table, "read_all") else table
    raise NotImplementedError("Arrow results are not available on this relation")


class _ResultReleased(InvalidRequestError):
    """A fetch from a result that was too large to keep after its release."""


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

    def _release_result(self) -> None:
        """Detach this cursor before a rollback or close discards its result.

        Applications may read a result after its connection went back to the
        pool, as drivers with client-side cursors allow. Up to
        ``RELEASED_RESULT_ROW_LIMIT`` unread rows stay readable. Past that,
        later fetches raise, because an empty or cut result would look complete.
        """
        if self._native_reader_active or self._raw_reader_handed_out:
            # The Arrow reader owns the rows, and raises once it is closed.
            self.close()
            return
        rows: List[Tuple[Any, ...]] = []
        error: Optional[BaseException] = None
        complete = False
        # Reading a relation can run its whole statement, so leave it unread.
        if self._relation is None:
            try:
                rows = self.__c.fetchmany(RELEASED_RESULT_ROW_LIMIT + 1)
                complete = len(rows) <= RELEASED_RESULT_ROW_LIMIT
            except BaseException as exc:
                error = exc
        if error is None and not complete:
            error = _ResultReleased(
                "The connection was rolled back, closed or returned to the pool "
                "before this result was read. Read the rows before leaving the "
                "connection block, for example with result.all() or "
                "result.freeze()"
            )
        self.close()
        if error is None:
            self._store_buffered_result(rows, self.description, self.rowcount)
            return
        # The transaction still has to end, so later fetches report the error.
        self._buffer_error = error
        if not isinstance(error, Exception):
            raise error

    def _raise_buffer_error(self) -> None:
        if isinstance(self._buffer_error, _ResultReleased):
            raise self._buffer_error
        if self._buffer_error is not None:
            raise InvalidRequestError(
                "This result could not be read to the end before another "
                "statement ran on the connection or the connection was released"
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
        params = convert_parameters(params, typed=quack is None)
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
            parameters = convert_parameters(parameters, typed=quack is None)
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
