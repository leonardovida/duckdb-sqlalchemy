"""DDL: identifier quoting, implicit sequences and the DDL and type compilers.

DuckDB has no SERIAL type, so an autoincrement integer primary key is backed by
a sequence created before its table and dropped after it.
"""

import re
from functools import lru_cache
from threading import Lock
from typing import TYPE_CHECKING, Any, Mapping, Optional, Tuple

import duckdb
from sqlalchemy import event
from sqlalchemy import schema as sa_schema
from sqlalchemy import types as sqltypes
from sqlalchemy.dialects.postgresql import ENUM
from sqlalchemy.dialects.postgresql.base import (
    PGDDLCompiler,
    PGIdentifierPreparer,
    PGTypeCompiler,
)
from sqlalchemy.exc import CompileError
from sqlalchemy.sql.compiler import IdentifierPreparer

if TYPE_CHECKING:
    from ._dialect import Dialect


# What text() reads as a bound parameter (:name), and the backslashes it removes.
_TEXT_BIND_RE = re.compile(
    r"(?<![:\w$\\]):(?=[\w$]+(?![:\w$]))|\\(?=:[\w$]*(?![:\w$]))"
)
_TEXT_ESCAPE_RE = re.compile(r"\\(:[\w$]*)(?![:\w$])")


def _escape_text_binds(sql: str) -> str:
    """Escape SQL from the catalog for ``text()``.

    ``text()`` takes ``:a`` in ``'{"k":a}'`` or ``'^(?:a)$'`` for a parameter and
    renders NULL in its place when the statement is DDL.
    """
    return _TEXT_BIND_RE.sub(lambda match: "\\" + match.group(), sql)


def _unescape_text_binds(sql: str) -> str:
    return _TEXT_ESCAPE_RE.sub(lambda match: match.group(1), sql)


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


def _check_identity_options(identity: Any) -> None:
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


def _column_needs_implicit_sequence(column: Any) -> bool:
    """Columns that PostgreSQL would render as SERIAL/BIGSERIAL or IDENTITY.

    DuckDB has neither, so these columns are backed by an explicitly created
    sequence instead (see :class:`DuckDBDDLCompiler` and the
    ``before_create``/``after_drop`` hooks below).
    """
    table = getattr(column, "table", None)
    if table is None:
        return False
    if getattr(column, "identity", None) is None and (
        not column.primary_key or column is not table._autoincrement_column
    ):
        return False
    if column.default is not None and not (
        isinstance(column.default, sa_schema.Sequence) and column.default.optional
    ):
        return False
    if column.server_default is not None and not isinstance(
        column.server_default, sa_schema.Identity
    ):
        return False
    _check_identity_options(getattr(column, "identity", None))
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
    return _unescape_text_binds(default.strip()) == f"nextval('{name}')"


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
            f"duckdb_sequence_name is set on column {column}, but the dialect "
            "creates a sequence only for an autoincrement integer primary key "
            "or an Identity() column. Remove duckdb_sequence_name, or declare "
            "an explicit Sequence."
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

    def visit_BIT(self, type_: Any, **kw: Any) -> str:
        # DuckDB has one BIT type, of any length. A length is ignored since 1.5
        # and an error before.
        return "BIT"

    # DuckDB rejects a length on BLOB and has no CLOB.

    def visit_BINARY(self, type_: Any, **kw: Any) -> str:
        return "BLOB"

    def visit_VARBINARY(self, type_: Any, **kw: Any) -> str:
        return "BLOB"

    def visit_CLOB(self, type_: Any, **kw: Any) -> str:
        return "TEXT"

    # DuckDB keeps microseconds in these types and rejects a precision.
    # TIMESTAMP(p) without a time zone picks TIMESTAMP_S, _MS or _NS.

    def visit_INTERVAL(self, type_: Any, **kw: Any) -> str:
        fields = getattr(type_, "fields", None)
        return "INTERVAL" if fields is None else f"INTERVAL {fields}"

    def visit_TIME(self, type_: Any, **kw: Any) -> str:
        return f"TIME {'WITH' if type_.timezone else 'WITHOUT'} TIME ZONE"

    def visit_TIMESTAMP(self, type_: Any, **kw: Any) -> str:
        if type_.timezone:
            return "TIMESTAMP WITH TIME ZONE"
        return super().visit_TIMESTAMP(type_, **kw)

    def visit_FLOAT(self, type_: Any, **kw: Any) -> str:
        # Generic Float(None) must preserve Python's 64-bit float precision.
        return (
            "FLOAT"
            if type_.precision is not None and type_.precision <= 24
            else "DOUBLE"
        )

    def visit_JSONB(self, type_: Any, **kw: Any) -> str:
        # DuckDB has one JSON type.
        return self.visit_JSON(type_, **kw)
