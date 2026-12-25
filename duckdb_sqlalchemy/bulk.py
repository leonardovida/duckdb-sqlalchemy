import csv
import datetime
import math
import sys
import tempfile
import uuid
from decimal import Decimal
from pathlib import Path
from typing import (
    Any,
    Callable,
    Dict,
    Iterable,
    Mapping,
    Optional,
    Sequence,
    Tuple,
    Union,
    cast,
)

from sqlalchemy import DateTime, String, inspect, literal_column, select, text, util
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.sql.elements import ClauseElement
from sqlalchemy.sql.expression import Executable
from sqlalchemy.sql.expression import table as table_clause
from sqlalchemy.sql.selectable import CompoundSelect, FromClause, Select
from sqlalchemy.sql.visitors import InternalTraversal

from ._row_shape import rows_as_sequences
from ._supports import duckdb_version
from ._validation import (
    validate_dotted_identifier,
    validate_identifier,
    validate_identifier_list,
)

TableLike = Union[str, Any]


def _quote_literal(value: Any) -> str:
    if isinstance(value, Path):
        value = str(value)
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError(f"COPY option values must be finite numbers, got {value!r}")
    if isinstance(value, (int, float)):
        return str(value)
    if value is None:
        return "NULL"
    return "'" + str(value).replace("'", "''") + "'"


def _render_option_value(value: Any) -> str:
    if isinstance(value, Mapping):
        items = ", ".join(
            f"{_quote_literal(str(key))}: {_render_option_value(item)}"
            for key, item in value.items()
        )
        return "{" + items + "}"
    return _quote_literal(value)


def _format_copy_options(options: Mapping[str, Any]) -> str:
    if not options:
        return ""
    parts = []
    for key, value in options.items():
        if value is None:
            continue
        opt_key = validate_identifier(str(key), kind="COPY option key").upper()
        if isinstance(value, (list, tuple)):
            inner = ", ".join(_quote_literal(v) for v in value)
            parts.append(f"{opt_key} ({inner})")
        else:
            parts.append(f"{opt_key} {_render_option_value(value)}")
    if not parts:
        return ""
    return " (" + ", ".join(parts) + ")"


def _get_identifier_preparer(connection: Any) -> Any:
    return getattr(getattr(connection, "dialect", None), "identifier_preparer", None)


def _effective_schema(connection: Any, table: Any) -> Optional[str]:
    # Apply the connection's schema_translate_map, as compiled statements do.
    schema_for_object = getattr(connection, "schema_for_object", None)
    if callable(schema_for_object):
        return schema_for_object(table)
    return getattr(table, "schema", None)


def _format_table(connection: Any, table: TableLike) -> str:
    if hasattr(table, "name"):
        schema = _effective_schema(connection, table)
        preparer = _get_identifier_preparer(connection)
        if preparer is not None:
            if schema != getattr(table, "schema", None):
                table = table_clause(cast(str, table.name), schema=schema)
            return preparer.format_table(table)
        name = getattr(table, "name", None)
        if schema:
            schema_name = validate_dotted_identifier(
                str(schema), kind="table schema identifier"
            )
            table_name = validate_identifier(str(name), kind="table identifier")
            return f"{schema_name}.{table_name}"
        return validate_identifier(str(name), kind="table identifier")
    table_name = str(table)
    validate_dotted_identifier(table_name, kind="table identifier")
    return table_name


def _format_columns(connection: Any, columns: Optional[Sequence[str]]) -> str:
    if not columns:
        return ""
    preparer = _get_identifier_preparer(connection)
    if preparer is None:
        cols = ", ".join(validate_identifier_list(columns, kind="column identifier"))
    else:
        # Quoted names are safe, so any non-empty name works here.
        for col in columns:
            if not isinstance(col, str) or not col:
                raise ValueError(f"invalid column identifier: {col!r}")
        cols = ", ".join(preparer.quote_identifier(col) for col in columns)
    return f" ({cols})"


def _execute_sql(connection: Any, statement: str) -> Any:
    if hasattr(connection, "exec_driver_sql"):
        return connection.exec_driver_sql(statement)
    return connection.execute(statement)


class _CopyToParquet(Executable, ClauseElement):
    inherit_cache = False
    _traverse_internals = [("selectable", InternalTraversal.dp_clauseelement)]

    def _generate_cache_key(self) -> None:
        # Keep bind traversal without caching literal destinations or COPY options.
        return None

    def __init__(
        self,
        selectable: Union[Select, CompoundSelect],
        path: Union[str, Path],
        copy_options: Mapping[str, Any],
    ) -> None:
        self.selectable = selectable
        self.path = path
        self._copy_options = copy_options


@compiles(_CopyToParquet, "duckdb")
def _compile_copy_to_parquet(
    statement: _CopyToParquet, compiler: Any, **kw: Any
) -> str:
    # COPY returns its own metadata, not the SELECT column types/processors.
    with compiler._nested_result():
        query = compiler.process(statement.selectable, **kw)
    options = _format_copy_options({"format": "parquet", **statement._copy_options})
    return f"COPY ({query}) TO {_quote_literal(statement.path)}{options}"


def copy_to_parquet(
    connection: Any,
    selectable: Union[Select, CompoundSelect, FromClause, str],
    path: Union[str, Path],
    *,
    parameters: Optional[Mapping[str, Any]] = None,
    **options: Any,
) -> Any:
    """Export a SELECT, a table or a table name to Parquet.

    Returns DuckDB's COPY result, which by default contains a single ``Count``
    column. COPY options may change the result schema.
    The output path is a literal for compatibility with older DuckDB releases.
    COPY overwrites an existing single-file destination, and its file write is
    not rolled back with the surrounding SQL transaction.
    """

    if isinstance(selectable, str):
        name = _format_table(connection, selectable)
        selectable = select(literal_column("*")).select_from(text(name))
    elif isinstance(selectable, FromClause):
        selectable = select(selectable)
    if not isinstance(selectable, (Select, CompoundSelect)):
        raise TypeError(
            "copy_to_parquet requires a Select, CompoundSelect, table or table name"
        )
    if any(str(key).lower() == "format" for key in options):
        raise ValueError("copy_to_parquet always uses FORMAT parquet")
    if parameters is not None and not isinstance(parameters, Mapping):
        raise TypeError("copy_to_parquet parameters must be a mapping")
    statement = _CopyToParquet(selectable, path, options)
    return connection.execute(statement, parameters or {})


def _close_and_unlink_tempfile(tmp: Any) -> None:
    path = tmp.name
    errors = []
    try:
        tmp.flush()
    except BaseException as error:
        errors.append(error)
    try:
        tmp.close()
    except BaseException as error:
        errors.append(error)
    try:
        Path(path).unlink(missing_ok=True)
    except BaseException as error:
        errors.append(error)
    _raise_cleanup_errors(errors)


def _raise_cleanup_errors(errors: Sequence[BaseException]) -> None:
    if not errors:
        return
    primary = errors[0]
    for secondary in errors[1:]:
        add_note = getattr(primary, "add_note", None)
        if callable(add_note):
            add_note(f"Additional temporary-file cleanup error: {secondary!r}")
    raise primary


def _report_unlink_error(
    path: Union[str, Path], primary: Optional[BaseException]
) -> None:
    try:
        Path(path).unlink(missing_ok=True)
    except BaseException as error:
        if primary is None:
            raise
        add_note = getattr(primary, "add_note", None)
        if callable(add_note):
            add_note(f"Temporary-file unlink failed: {error!r}")


_BINARY_TYPES = (bytes, bytearray, memoryview)
# CSV has no syntax for these: str() writes Python reprs ("None" inside a list)
# and DuckDB cannot parse an interval written as "1 day, 0:00:00".
_NON_CSV_TYPES = (list, tuple, set, frozenset, Mapping, datetime.timedelta)
_NULL_STRING_OPTIONS = ("nullstr", "null")


def _resolve_null_marker(options: Dict[str, Any], *, quote_all: bool) -> str:
    """Choose how to write None and set DuckDB's matching NULLSTR option."""
    supplied = None
    for key in [key for key in options if key in _NULL_STRING_OPTIONS]:
        value = options.pop(key)
        if value is not None:
            supplied = value
    if isinstance(supplied, str):
        markers = [supplied]
    elif supplied is None:
        markers = []
    elif (
        isinstance(supplied, (list, tuple))
        and supplied
        and all(isinstance(item, str) for item in supplied)
    ):
        markers = list(supplied)
    else:
        raise ValueError(
            "copy_from_rows nullstr must be a string or a non-empty list of strings"
        )

    if markers and util.asbool(options.get("allow_quoted_nulls", True)):
        options["nullstr"] = supplied
        return markers[0]

    # DuckDB rejects a NULLSTR containing the delimiter, quote or escape.
    # A private marker also keeps None distinct from a quoted literal that
    # matches a user marker when allow_quoted_nulls is false.
    marker = f"__duckdb_sqlalchemy_null_{uuid.uuid4().hex}__"
    for key in ("delim", "quote", "escape"):
        marker = marker.replace(options[key], "")
    if quote_all:
        # Every literal is quoted and must stay literal. Only the marker
        # generated for None should be recognized inside quotes.
        options["allow_quoted_nulls"] = True
        options["nullstr"] = marker
    else:
        options["nullstr"] = [marker, *markers] if markers else marker
    return marker


def _is_pandas_missing(value: Any) -> bool:
    # Rows built from a DataFrame carry pd.NA and pd.NaT. Only check them when
    # the application already imported pandas.
    pd = sys.modules.get("pandas")
    return pd is not None and (value is pd.NA or value is pd.NaT)


def _session_time_zone(connection: Any) -> datetime.tzinfo:
    """The zone DuckDB uses to bind aware datetimes into TIMESTAMP columns."""
    row = _execute_sql(
        connection,
        "SELECT value FROM duckdb_settings() WHERE name = 'TimeZone'",
    ).fetchone()
    if row is not None and row[0]:
        try:
            from zoneinfo import ZoneInfo

            return ZoneInfo(str(row[0]))
        except Exception:
            pass
    # Without ICU, DuckDB has no TimeZone setting and uses UTC.
    return datetime.timezone.utc


def _csv_value(
    value: Any,
    null_marker: str,
    aware_datetime: Optional[Callable[[datetime.datetime, int], str]] = None,
    index: int = 0,
) -> Any:
    if value is None:
        return null_marker
    # The common scalar types need no conversion. In particular, avoid
    # looking up pandas and testing Mapping membership for every cell.
    if type(value) in (str, int, float):
        return value
    if type(value) is bool:
        # DuckDB's own spelling, which a text column keeps.
        return "true" if value else "false"
    dtype_kind = getattr(getattr(value, "dtype", None), "kind", None)
    if dtype_kind == "b" and not getattr(value, "ndim", 0):
        return "true" if value else "false"
    if dtype_kind == "M" and not getattr(value, "ndim", 0):
        return _datetime64_text(value) or null_marker
    if _is_pandas_missing(value):
        return null_marker
    if (
        aware_datetime is not None
        and isinstance(value, datetime.datetime)
        and value.utcoffset() is not None
    ):
        return aware_datetime(value, index)
    if isinstance(value, _BINARY_TYPES):
        raise TypeError(
            "copy_from_rows cannot write binary values "
            f"({type(value).__name__}) to CSV; use copy_from_parquet or a "
            "regular INSERT for binary data"
        )
    if isinstance(value, _NON_CSV_TYPES) or getattr(value, "ndim", 0) > 0:
        raise TypeError(
            "copy_from_rows cannot write nested or interval values "
            f"({type(value).__name__}) to CSV; use insert_from_arrow, "
            "copy_from_parquet or a regular INSERT for LIST, STRUCT, MAP and "
            "INTERVAL columns"
        )
    # str() only differs from DuckDB in the offset and in trailing zeros.
    if isinstance(value, (datetime.datetime, datetime.time)) and (
        value.tzinfo is not None or (value.microsecond and value.microsecond % 10 == 0)
    ):
        return _temporal_text(value)
    if isinstance(value, Decimal) and value.is_finite():
        return format(value, "f")
    return value


def _csv_writer_options(options: Mapping[str, Any]) -> Dict[str, Any]:
    aliases = {
        "delimiter": ("delim", "delimiter", "sep"),
        "quotechar": ("quote",),
        "escapechar": ("escape",),
    }
    writer_options: Dict[str, Any] = {}
    for target, names in aliases.items():
        supplied = [options[name] for name in names if name in options]
        if len(supplied) > 1:
            raise ValueError(f"Conflicting CSV options for {target}")
        if supplied:
            value = supplied[0]
            if not isinstance(value, str) or len(value) != 1:
                raise ValueError(f"copy_from_rows {names[0]} must be one character")
            writer_options[target] = value
    quote = writer_options.get("quotechar", '"')
    escape = writer_options.pop("escapechar", quote)
    writer_options["doublequote"] = escape == quote
    if escape != quote:
        writer_options["escapechar"] = escape
        # The csv module escapes characters in unquoted fields too, but DuckDB
        # only reads escapes inside quotes. Quote every field so they round
        # trip. Quoted null markers still load as NULL (allow_quoted_nulls).
        writer_options["quoting"] = csv.QUOTE_ALL
    return writer_options


def _temporal_text(value: Union[datetime.datetime, datetime.time]) -> str:
    """``value`` as DuckDB casts it to VARCHAR."""
    text = str(value.replace(tzinfo=None))
    if value.microsecond:
        text = text.rstrip("0")
    offset = value.utcoffset()
    if offset is None:
        return text
    minutes, seconds = divmod(abs(offset) // datetime.timedelta(seconds=1), 60)
    text += f"{'-' if offset < datetime.timedelta(0) else '+'}{minutes // 60:02}"
    if minutes % 60 or seconds:
        text += f":{minutes % 60:02}"
    return f"{text}:{seconds:02}" if seconds else text


def _datetime64_text(value: Any) -> Optional[str]:
    if value != value:  # NaT
        return None
    text = str(value)
    if text.count(":") < 2:
        # Units above seconds leave out the rest, as in 2024-07-01T12.
        text = str(value.astype("datetime64[s]" if "T" in text else "datetime64[D]"))
    date, _, time = text.partition("T")
    if "." in time:
        time = time.rstrip("0").rstrip(".")
    return f"{date} {time}" if time else date


def _aware_datetime_columns(
    connection: Any, table: TableLike, columns: Optional[Sequence[str]]
) -> Sequence[Optional[str]]:
    """ "timestamptz" or "text" for such CSV columns of ``table``, else None."""
    if not columns and hasattr(connection, "dialect"):
        # COPY omits generated columns, whereas DESCRIBE SELECT * includes
        # them. Reflect the physical target, including schema translation.
        if hasattr(table, "name"):
            schema, name = _effective_schema(connection, table), table.name
        else:
            schema, _, name = _format_table(connection, table).rpartition(".")
        return [
            "timestamptz"
            if isinstance(column["type"], DateTime) and column["type"].timezone
            else "text"
            if isinstance(column["type"], String)
            else None
            for column in inspect(connection).get_columns(name, schema=schema or None)
            if not column.get("computed")
        ]
    selected = _format_columns(connection, columns).strip()[1:-1] or "*"
    # DESCRIBE reports declared types. A result description does not tell
    # TIMESTAMP from TIMESTAMPTZ on DuckDB before 1.4.
    sql = f"DESCRIBE SELECT {selected} FROM {_format_table(connection, table)}"
    # An engine-wide Arrow option makes fetchall() return an Arrow table,
    # whose iteration yields columns instead of DESCRIBE rows.
    if hasattr(connection, "exec_driver_sql"):
        result = connection.exec_driver_sql(
            sql, execution_options={"duckdb_arrow": False}
        )
    else:
        result = connection.execute(sql)
    kinds = {
        "TIMESTAMP WITH TIME ZONE": "timestamptz",
        "TIMESTAMPTZ_NS": "timestamptz",
        "VARCHAR": "text",
    }
    return [kinds.get(str(row[1]).upper()) for row in result.fetchall()]


def _check_implicit_width(
    connection: Any, table: TableLike, fields: Sequence[Any]
) -> None:
    # DuckDB 1.x silently accepts an extra empty last field. Check the
    # implicit writable column count once in this ambiguous case. SELECT *
    # includes generated columns, while INSERT and COPY both omit them.
    if (
        duckdb_version.major == 1
        and len(fields) > 1
        and isinstance(fields[-1], str)
        and fields[-1] == ""
    ):
        target = _format_table(connection, table)
        values = ", ".join(["NULL"] * len(fields))
        _execute_sql(
            connection, f"EXPLAIN INSERT INTO {target} VALUES ({values})"
        ).fetchall()


def _copy_rows_as_csv_chunks(
    connection: Any,
    table: TableLike,
    rows: Iterable[Sequence[Any]],
    *,
    columns: Optional[Sequence[str]],
    chunk_size: int,
    include_header: bool,
    writer_options: Mapping[str, Any],
    copy_options: Mapping[str, Any],
    null_marker: str,
) -> None:
    def open_writer() -> Tuple[Any, Any, int]:
        # DuckDB consumes a leading UTF-8 signature on each file. Give it
        # one of its own so a U+FEFF in the first field survives every chunk.
        tmp = tempfile.NamedTemporaryFile(
            "w", newline="", suffix=".csv", delete=False, encoding="utf-8-sig"
        )
        try:
            writer = csv.writer(tmp, **writer_options)
            if include_header and columns:
                writer.writerow(columns)
        except BaseException as error:
            try:
                _close_and_unlink_tempfile(tmp)
            except BaseException as cleanup_error:
                add_note = getattr(error, "add_note", None)
                if callable(add_note):
                    add_note(f"Temporary-file cleanup failed: {cleanup_error!r}")
            raise
        return tmp, writer, 0

    def flush_chunk(tmp: Any) -> None:
        path = tmp.name
        primary = None
        try:
            errors = []
            try:
                tmp.flush()
            except BaseException as error:
                errors.append(error)
            try:
                tmp.close()
            except BaseException as error:
                errors.append(error)
            _raise_cleanup_errors(errors)
            copy_from_csv(
                connection,
                table,
                path,
                columns=columns if columns else None,
                **copy_options,
            )
        except BaseException as error:
            primary = error
            raise
        finally:
            _report_unlink_error(path, primary)

    tmp = None
    writer = None
    count = 0
    primary = None
    zone: Optional[datetime.tzinfo] = None
    aware_columns: Optional[Sequence[Optional[str]]] = None
    ambiguous = False

    def aware_datetime(value: datetime.datetime, index: int) -> str:
        # A regular INSERT converts an aware datetime to the session zone for
        # TIMESTAMP columns. Write that wall time without an offset: DuckDB
        # reads it into TIMESTAMP as is and into TIMESTAMPTZ in the session
        # zone. (DuckDB before 1.4 applies an offset when reading TIMESTAMP,
        # later versions drop it.) A wall time the session zone repeats is
        # ambiguous for TIMESTAMPTZ, so keep its offset for those columns only.
        # A text column stores the wall time with its offset.
        nonlocal zone, aware_columns, ambiguous
        if zone is None or aware_columns is None:
            zone = _session_time_zone(connection)
            aware_columns = _aware_datetime_columns(connection, table, columns)
        local = value.astimezone(zone)
        kind = aware_columns[index] if index < len(aware_columns) else None
        if kind == "text":
            return _temporal_text(local)
        if local.replace(fold=1 - local.fold).utcoffset() != local.utcoffset():
            ambiguous = True
            if kind == "timestamptz":
                return local.isoformat(" ")
        return local.replace(tzinfo=None).isoformat(" ")

    # Keep DuckDB's explicit ragged-row and error-handling modes in charge.
    strict_mode = copy_options.get("strict_mode")
    check_width = (strict_mode is None or util.asbool(strict_mode)) and not any(
        util.asbool(copy_options.get(key, False))
        for key in ("null_padding", "ignore_errors", "store_rejects")
    )
    width = len(columns) if columns else None
    try:
        for row_index, row in enumerate(rows):
            fields = [
                _csv_value(value, null_marker, aware_datetime, index)
                for index, value in enumerate(row)
            ]
            if not fields:
                raise ValueError(f"copy_from_rows row {row_index} has no values")
            if check_width:
                if width is None:
                    width = len(fields)
                    _check_implicit_width(connection, table, fields)
                elif len(fields) != width:
                    raise ValueError(
                        f"copy_from_rows row {row_index} has {len(fields)} values, "
                        f"expected {width}"
                    )
                if (
                    ambiguous
                    and aware_columns is not None
                    and len(aware_columns) != width
                ):
                    raise ValueError(
                        "copy_from_rows cannot match ambiguous timestamps to writable "
                        "columns. Pass columns explicitly."
                    )

            if tmp is None or writer is None:
                tmp, writer, count = open_writer()
            elif chunk_size and count >= chunk_size:
                current_tmp = tmp
                tmp = None
                writer = None
                flush_chunk(current_tmp)
                tmp, writer, count = open_writer()

            writer.writerow(fields)
            count += 1

        if tmp is not None and count:
            current_tmp = tmp
            tmp = None
            writer = None
            flush_chunk(current_tmp)
    except BaseException as error:
        primary = error
        raise
    finally:
        if tmp is not None:
            try:
                _close_and_unlink_tempfile(tmp)
            except BaseException as cleanup_error:
                if primary is None:
                    raise
                add_note = getattr(primary, "add_note", None)
                if callable(add_note):
                    add_note(f"Temporary-file cleanup failed: {cleanup_error!r}")


def copy_from_parquet(
    connection: Any,
    table: TableLike,
    path: Union[str, Path],
    *,
    columns: Optional[Sequence[str]] = None,
    **options: Any,
) -> Any:
    """Load a Parquet file, glob or URL into an existing table with COPY.

    ``columns`` lists the target columns when the file does not fill all of
    them in table order. ``options`` are DuckDB COPY options. The connection
    owns the transaction, so commit it or use ``engine.begin()``::

        with engine.begin() as conn:
            copy_from_parquet(conn, orders, "orders.parquet")
    """
    return _copy_from_file(
        connection,
        table,
        path,
        format_name="parquet",
        columns=columns,
        **options,
    )


def copy_from_csv(
    connection: Any,
    table: TableLike,
    path: Union[str, Path],
    *,
    columns: Optional[Sequence[str]] = None,
    **options: Any,
) -> Any:
    """Load a CSV file, glob or URL into an existing table with COPY.

    ``columns`` lists the target columns in file order. ``options`` are DuckDB
    CSV options such as ``header=True`` or ``delim="|"``. The connection owns
    the transaction, so commit it or use ``engine.begin()``.
    """
    return _copy_from_file(
        connection,
        table,
        path,
        format_name="csv",
        columns=columns,
        **options,
    )


def _copy_from_file(
    connection: Any,
    table: TableLike,
    path: Union[str, Path],
    *,
    format_name: str,
    columns: Optional[Sequence[str]] = None,
    **options: Any,
) -> Any:
    validate_identifier(format_name, kind="COPY format")
    table_name = _format_table(connection, table)
    column_clause = _format_columns(connection, columns)
    path_literal = _quote_literal(path)
    copy_options = {"format": format_name, **options}
    options_clause = _format_copy_options(copy_options)
    statement = f"COPY {table_name}{column_clause} FROM {path_literal}{options_clause}"
    return _execute_sql(connection, statement)


def copy_from_rows(
    connection: Any,
    table: TableLike,
    rows: Iterable[Union[Mapping[str, Any], Sequence[Any]]],
    *,
    columns: Optional[Sequence[str]] = None,
    chunk_size: int = 100000,
    include_header: bool = False,
    strict: bool = False,
    **copy_options: Any,
) -> Any:
    """Stream Python rows into an existing table through temporary CSV files.

    Use it for an iterable too large to hold in memory. For a list of rows,
    ``conn.execute(table.insert(), rows)`` is simpler and keeps every type, and
    :func:`insert_from_arrow` is faster for typed data.

    ``rows`` yields mappings or sequences. ``columns`` names the target columns
    and is required for sparse mappings. Each ``chunk_size`` rows become one
    COPY. ``copy_options`` are DuckDB CSV options. Binary, nested and interval values
    raise ``TypeError``.
    """
    if not isinstance(strict, bool):
        raise TypeError("strict must be a boolean")
    normalized_options: Dict[str, Any] = {}
    for key, value in copy_options.items():
        normalized = str(key).lower()
        if normalized in normalized_options:
            raise ValueError(f"Duplicate COPY option: {normalized}")
        normalized_options[normalized] = value
    copy_options = normalized_options
    writer_options = _csv_writer_options(copy_options)
    for alias in ("delim", "delimiter", "sep"):
        copy_options.pop(alias, None)
    copy_options["delim"] = writer_options.get("delimiter", ",")
    copy_options.setdefault("quote", writer_options.get("quotechar", '"'))
    copy_options.setdefault(
        "escape", writer_options.get("escapechar", copy_options["quote"])
    )
    # The serializer knows the dialect; sniffing a tiny chunk can choose
    # incompatible quotes, newlines or a column count.
    copy_options.setdefault("auto_detect", False)
    newline = copy_options.setdefault(
        "new_line", "\\r\\n" if sys.version_info < (3, 11) else "\\n"
    )
    if newline in ("\n", "\r\n", "\r"):
        copy_options["new_line"] = newline.encode("unicode_escape").decode("ascii")
    elif newline not in ("\\n", "\\r\\n", "\\r"):
        raise ValueError("copy_from_rows new_line must be LF, CRLF or CR")
    if str(copy_options.get("encoding", "utf-8")).lower().replace("-", "") != "utf8":
        raise ValueError("copy_from_rows writes UTF-8; encoding must be UTF-8")
    if (
        isinstance(chunk_size, bool)
        or not isinstance(chunk_size, int)
        or chunk_size < 0
    ):
        raise ValueError("chunk_size must be a non-negative integer")
    iterator = iter(rows)
    try:
        first = next(iterator)
    except StopIteration:
        return None

    header = util.asbool(copy_options.pop("header", include_header))
    writer_options["lineterminator"] = {"\\n": "\n", "\\r\\n": "\r\n", "\\r": "\r"}[
        copy_options["new_line"]
    ]
    # Python 3.10's csv.writer only quotes the characters present in
    # lineterminator. DuckDB also treats the other newline as a row break.
    if sys.version_info < (3, 11) and copy_options["new_line"] != "\\r\\n":
        writer_options["quoting"] = csv.QUOTE_ALL

    if copy_options.get("comment"):
        # DuckDB drops text after an unquoted comment character.
        writer_options["quoting"] = csv.QUOTE_ALL

    null_marker = _resolve_null_marker(
        copy_options, quote_all=writer_options.get("quoting") == csv.QUOTE_ALL
    )
    copy_options = {"header": header, **copy_options}

    chunked_rows, columns = rows_as_sequences(first, iterator, columns, strict=strict)
    if header and not columns:
        raise ValueError(
            "copy_from_rows header mode requires columns for sequence rows"
        )
    _copy_rows_as_csv_chunks(
        connection,
        table,
        chunked_rows,
        columns=columns,
        chunk_size=chunk_size,
        include_header=header,
        writer_options=writer_options,
        copy_options=copy_options,
        null_marker=null_marker,
    )
    return None


def insert_from_arrow(
    connection: Any,
    table: TableLike,
    data: Any,
    *,
    columns: Optional[Sequence[str]] = None,
    on_conflict: Optional[str] = None,
) -> Any:
    """Insert an Arrow Table, RecordBatch or RecordBatchReader without row conversion.

    Target columns correspond positionally to the Arrow schema. The connection
    owns the transaction; Arrow input must already represent the intended SQL
    values because SQLAlchemy bind processors are not applied.
    """
    import pyarrow as pa

    if on_conflict not in (None, "ignore", "replace"):
        raise ValueError("on_conflict must be None, 'ignore' or 'replace'")

    if getattr(getattr(connection, "dialect", None), "name", None) != "duckdb":
        raise ValueError("insert_from_arrow requires a DuckDB SQLAlchemy connection")
    if not isinstance(data, (pa.Table, pa.RecordBatch, pa.RecordBatchReader)):
        raise TypeError("data must be an Arrow Table, RecordBatch or RecordBatchReader")
    source_columns = data.schema.names
    target_columns = list(source_columns if columns is None else columns)
    if not source_columns or len(target_columns) != len(source_columns):
        raise ValueError("Target columns must match the non-empty Arrow schema")
    for names in (source_columns, target_columns):
        if any(not isinstance(name, str) or not name for name in names):
            raise ValueError("Arrow and target column names must be non-empty strings")
        if len(names) != len(set(names)):
            raise ValueError("Arrow and target column names must be unique")
    if isinstance(data, pa.RecordBatch):
        data = pa.Table.from_batches([data])
    preparer = connection.dialect.identifier_preparer
    target = _format_table(connection, table)
    targets = ", ".join(preparer.quote_identifier(name) for name in target_columns)
    view_name = f"__duckdb_sa_arrow_{uuid.uuid4().hex}"
    if getattr(connection, "_is_future", True) and not connection.in_transaction():
        # Register inside the transaction. A rollback would otherwise undo only
        # the unregister below and keep the view and its Arrow data.
        connection.begin()
    dbapi_connection = connection.connection.dbapi_connection
    dbapi_connection.register(view_name, data)
    try:
        insert = "INSERT" if on_conflict is None else f"INSERT OR {on_conflict.upper()}"
        result = connection.exec_driver_sql(
            # Select by position: DuckDB renames Arrow columns whose names
            # differ only in case, so selecting them by name can repeat one.
            f"{insert} INTO {target} ({targets}) SELECT * FROM {view_name}"
        )
    except BaseException:
        try:
            dbapi_connection.unregister(view_name)
        except Exception:
            pass
        raise
    dbapi_connection.unregister(view_name)
    return result
