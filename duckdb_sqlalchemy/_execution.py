"""Execution context: execution options, RETURNING rows and Arrow results."""

import warnings
from typing import TYPE_CHECKING, Any, Dict, Optional, Sequence, Tuple

from sqlalchemy.dialects.postgresql import base as _pg_base
from sqlalchemy.engine.default import DefaultExecutionContext
from sqlalchemy.exc import InvalidRequestError
from sqlalchemy.sql import sqltypes

from ._arrow import DuckDBArrowResult
from ._dbapi import _ARROW_NEEDS_RELATION, CursorWrapper
from ._ddl import _column_needs_implicit_sequence, _implicit_sequence_name
from ._supports import SQLALCHEMY_2

if TYPE_CHECKING or SQLALCHEMY_2:
    from sqlalchemy.engine.interfaces import ExecuteStyle

if TYPE_CHECKING:
    from ._dialect import Dialect

_PGExecutionContext = getattr(_pg_base, "PGExecutionContext", DefaultExecutionContext)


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
    # Rows written by the insertmanyvalues pages that ran so far.
    _pages_rowcount: Optional[int] = None

    def _add_page_rowcount(self, cursor: Any) -> None:
        """Add up the pages of an INSERT; the cursor only knows the last one."""
        if (
            SQLALCHEMY_2
            and self.execute_style is ExecuteStyle.INSERTMANYVALUES
            and getattr(cursor, "_is_dml_count", False)
        ):
            self._pages_rowcount = (self._pages_rowcount or 0) + cursor.rowcount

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
            if self._pages_rowcount is not None:
                cursor._dml_rowcount = self._pages_rowcount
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
