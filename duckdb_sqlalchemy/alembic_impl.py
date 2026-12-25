"""Alembic support for DuckDB.

Importing this module registers :class:`DuckDBImpl` as Alembic's implementation
for the ``duckdb`` dialect, unless another implementation is registered
already (for example an ``AlembicDuckDBImpl`` class defined in ``env.py``).
The dialect imports it on its own once Alembic is loaded, so ``env.py`` needs
no implementation class.
"""

import re
from contextlib import contextmanager
from typing import Any, Collection, Dict, Iterator, List, Optional, Set, Tuple

import alembic.util
from alembic.autogenerate.compare import comparators as _comparators
from alembic.autogenerate.render import _repr_type
from alembic.ddl import impl as _alembic_impl
from alembic.ddl.base import (
    AlterTable,
    ColumnComment,
    RenameTable,
    format_column_name,
    format_table_name,
)
from alembic.ddl.impl import ComparisonResult, DefaultImpl
from alembic.util.sqla_compat import is_expression_index
from packaging.version import Version
from sqlalchemy import column as sql_column
from sqlalchemy import event, inspect, schema, select, text
from sqlalchemy import table as sql_table
from sqlalchemy import types as sqltypes
from sqlalchemy.exc import CompileError, DBAPIError, InvalidRequestError
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.schema import (
    CheckConstraint,
    DropTable,
    ForeignKeyConstraint,
    Identity,
    UniqueConstraint,
)
from sqlalchemy.sql.elements import ColumnClause, TextClause, quoted_name

from ._ddl import (
    _check_identity_options,
    _column_needs_implicit_sequence,
    _escape_text_binds,
    _get_reserved_words,
    _implicit_sequence_ddl_name,
    _unescape_text_binds,
)
from ._reflection import DuckDBInspector, _fold, _strip_enclosing_parentheses
from ._supports import SQLALCHEMY_2, duckdb_version
from .datatypes import (
    DuckDBInteger,
    FixedArray,
    Geography,
    Geometry,
    Map,
    Struct,
    TimeNs,
    TimestampMs,
    TimestampNs,
    TimestampS,
    TimestampTzNs,
    Union,
    Variant,
)

__all__ = ["DuckDBImpl"]

_previous_impl = _alembic_impl._impls.get("duckdb")

# DuckDB 1.x rejects ALTER TABLE ... ADD COLUMN with NOT NULL.
_ADDS_NOT_NULL_COLUMNS = duckdb_version >= Version("2.0.0.dev0")

# DuckDB 1.x has no ALTER TABLE ... ADD UNIQUE.
_ADDS_UNIQUE_CONSTRAINTS = duckdb_version >= Version("2.0.0.dev0")

# DuckDB 1.x cannot commit most ALTER TABLE statements on a table whose rows
# the same transaction updated or deleted.
_ALTERS_CHANGED_TABLES = duckdb_version >= Version("2.0.0.dev0")

# DuckDB 1.3 cannot commit after replacing such a table either.
_REPLACES_CHANGED_TABLES = duckdb_version >= Version("1.4.0.dev0")

# Defaults that ADD COLUMN fills in without updating each row.
_CONSTANT_DEFAULT_RE = re.compile(
    r"'(?:[^']|'')*'|-?\d+(?:\.\d*)?(?:e[+-]?\d+)?|null"
    + ("|true|false" if _ADDS_NOT_NULL_COLUMNS else ""),
    re.IGNORECASE,
)


def _is_sequence_default(server_default: Any) -> bool:
    return str(getattr(server_default, "arg", "")).lower().startswith("nextval(")


def _use_sequence_default(column: Any, default: str) -> None:
    """Give a column a ``nextval`` default instead of an implicit sequence."""
    column.server_default = schema.DefaultClause(text(_escape_text_binds(default)))
    column.identity = None
    # duckdb_sequence_name is only for columns with an implicit sequence.
    column.dialect_options["duckdb"]["sequence_name"] = None


def _float_width(ddl: str) -> int:
    return 4 if ddl.strip().upper() in ("REAL", "FLOAT", "FLOAT4") else 8


# DuckDB stores these spellings of its integer types under the canonical name.
_INTEGER_ALIASES = {
    "uint8": "utinyint",
    "uint16": "usmallint",
    "uint32": "uinteger",
    "uint64": "ubigint",
    "varint": "bignum",
}


def _integer_name(ddl: str) -> str:
    name = ddl.strip().lower()
    return _INTEGER_ALIASES.get(name, name)


# Type names that create the same DuckDB column.
_TYPE_ALIASES = {
    **_INTEGER_ALIASES,
    "bytea": "blob",
    "binary": "blob",
    "varbinary": "blob",
    "datetime": "timestamp",
    "timestamp without time zone": "timestamp",
    "timestamptz": "timestamp with time zone",
    "time without time zone": "time",
    "timetz": "time with time zone",
    "char": "varchar",
    "bpchar": "varchar",
    "nchar": "varchar",
    "nvarchar": "varchar",
    "text": "varchar",
    "string": "varchar",
    "bool": "boolean",
    "int": "integer",
    "float4": "real",
    "float": "real",
    "float8": "double",
    "double precision": "double",
    "bitstring": "bit",
}
_TYPE_NAME_RE = re.compile(r"([^()]+?)\s*(?:\(([\d\s,]*)\)(.*))?", re.DOTALL)


def _duckdb_type_name(ddl: str) -> str:
    """One spelling for every name of the same scalar DuckDB type."""
    name = re.sub(r"\s+", " ", ddl.strip().lower().replace('"', ""))
    match = _TYPE_NAME_RE.fullmatch(name)
    if match is None:
        return name
    base, arguments, rest = match.groups()
    if base in ("numeric", "decimal", "dec"):
        # DuckDB's DECIMAL is DECIMAL(18, 3), and DECIMAL(4) is DECIMAL(4, 0).
        precision, _, scale = (arguments or "18,3").replace(" ", "").partition(",")
        return f"decimal({precision},{scale or 0})"
    if (
        base == "timestamp"
        and arguments
        and (rest or "").strip() in ("", "without time zone")
    ):
        # DuckDB picks TIMESTAMP_S, _MS or _NS from the precision.
        precision = int(arguments)
        if precision == 0:
            return "timestamp_s"
        if precision <= 3:
            return "timestamp_ms"
        return "timestamp" if precision <= 6 else "timestamp_ns"
    base = re.sub(r" collate .*", "", base + (rest or ""))
    return _TYPE_ALIASES.get(base, base)


class DuckDBImpl(DefaultImpl):
    """Alembic implementation for DuckDB."""

    __dialect__ = "duckdb"
    transactional_ddl = True

    def __init__(self, *args: Any, **kw: Any) -> None:
        super().__init__(*args, **kw)
        # Tables whose rows this transaction changed, and every name in the
        # statements that did. Those include the changed columns.
        self._changed_tables: Dict[str, Set[str]] = {}
        if (
            self.connection is not None
            and not self.as_sql
            and _REPLACES_CHANGED_TABLES
            and not self.context_opts.get("duckdb_recreating")
        ):
            try:
                event.listen(
                    self.connection, "before_cursor_execute", self._track_changes
                )
                event.listen(self.connection, "commit", self._forget_changes)
                event.listen(self.connection, "rollback", self._forget_changes)
            except InvalidRequestError:
                # Early SQLAlchemy 2.0 releases and 1.4 reject listeners on the
                # connections of an engine copied by execution_options().
                pass

    def _physical_schema(self, table: Any) -> Optional[str]:
        """The table's schema after ``schema_translate_map``, for reflection."""
        if self.connection is None:
            return table.schema
        return self.connection.schema_for_object(table)

    def _track_changes(self, connection: Any, _cursor: Any, sql: str, *_: Any) -> None:
        if _CHANGES_ROWS_RE.search(sql):
            sql = _SQL_COMMENT_OR_STRING_RE.sub(lambda m: m.group(1) or " ", sql)
            names = _names_in_sql(sql)
            if _CHANGES_ALL_COLUMNS_RE.search(sql):
                names.add("*")
            for quoted, bare in _CHANGED_TABLE_RE.findall(sql):
                self._mark_changed(connection, _unquote(quoted, bare), names)

    def _mark_changed(
        self, connection: Any, table_name: str, columns: Collection[str]
    ) -> None:
        if connection.get_isolation_level() != "AUTOCOMMIT":
            self._changed_tables.setdefault(_fold(table_name), set()).update(columns)

    def _forget_changes(self, _connection: Any) -> None:
        self._changed_tables.clear()

    def _rows_changed(self, table_name: str, columns: Collection[str] = ()) -> bool:
        """Whether this transaction changed the table, or one of ``columns``."""
        names = self._changed_tables.get(_fold(str(table_name)))
        return names is not None and (
            not columns
            or "*" in names
            or any(_fold(str(name)) in names for name in columns)
        )

    def _must_copy_changed(
        self, table_name: str, schema: Optional[str], columns: Collection[str] = ()
    ) -> bool:
        """Whether to replace a table because this transaction changed its rows.

        DuckDB cannot drop a table that a foreign key references, and dropping a
        table also drops its triggers. ALTER TABLE may still work on those.
        """
        if not self._rows_changed(table_name, columns):
            return False
        dialect: Any = self.dialect
        foreign_keys = dialect.get_multi_foreign_keys(self.connection, schema=schema)
        if any(
            _fold(key["referred_table"]) == _fold(str(table_name))
            for _, keys in foreign_keys
            for key in keys
        ):
            return False
        return not _ALTERS_CHANGED_TABLES or not dialect.get_triggers(
            self.connection, table_name, schema=schema
        )

    def render_ddl_sql_expr(
        self, expr: Any, is_server_default: bool = False, **kw: Any
    ) -> str:
        sql = super().render_ddl_sql_expr(
            expr, is_server_default=is_server_default, **kw
        )
        # Migrations wrap this SQL in text(), except for index expressions.
        return sql if kw.get("is_index") else _escape_text_binds(sql)

    def _exec(self, construct: Any, *args: Any, **kw: Any) -> Any:
        # Alembic splits a schema at every dot and quotes each part, which breaks
        # names that are quoted already, or quotes db.schema as one name.
        if isinstance(construct, AlterTable) and construct.schema is not None:
            preparer: Any = self.dialect.identifier_preparer
            construct.schema = quoted_name(
                preparer.format_schema(construct.schema), quote=False
            )
        return super()._exec(construct, *args, **kw)

    def rename_table(
        self, old_table_name: str, new_table_name: str, schema: Optional[str] = None
    ) -> None:
        # A changed table stays changed, and a batch replaces it with a copy.
        changed = self._changed_tables.pop(_fold(str(old_table_name)), None)
        self._changed_tables.pop(_fold(str(new_table_name)), None)
        if changed is not None:
            self._changed_tables[_fold(str(new_table_name))] = changed
        # DuckDB leaves the old name behind in the tables that a renamed table
        # references. Every later DELETE or DROP on them then fails with
        # "Table with name ... does not exist", also after reopening the file.
        batch_tables = getattr(self, "_batch_tables", {})
        table = batch_tables.pop((schema, str(old_table_name)), None)
        if table is not None and table.foreign_key_constraints:
            self._copy_to_new_name(table, new_table_name)
            return
        if table is None and not self.as_sql:
            inspector = inspect(self.connection)
            assert inspector is not None
            if inspector.has_table(
                old_table_name, schema=schema
            ) and inspector.get_foreign_keys(old_table_name, schema=schema):
                raise alembic.util.CommandError(
                    f"Renaming {old_table_name!r} would break the tables its foreign "
                    "keys reference, because DuckDB keeps the old name there. "
                    f"Create {new_table_name!r}, copy the rows and drop "
                    f"{old_table_name!r} instead."
                )
        super().rename_table(old_table_name, new_table_name, schema=schema)

    def _copy_to_new_name(self, table: Any, new_table_name: str) -> None:
        """Create ``table`` again as ``new_table_name`` and drop the old copy."""
        old_table_name = table.name
        # Alembic keeps a renamed column under its old key, so pass the columns.
        columns = [column for column in table.columns if column.computed is None]
        # SQLAlchemy does not apply schema_translate_map to a table() construct.
        source = sql_table(
            old_table_name,
            *(sql_column(column.name) for column in columns),
            schema=self._physical_schema(table),
        )
        try:
            table.name = new_table_name
            self.create_table(table)
            self._exec(
                table.insert().inline().from_select(columns, select(*source.columns))
            )
        finally:
            table.name = old_table_name
        # Without the table's events, which would drop its sequences.
        self._exec(DropTable(table))

    def prep_table_for_batch(self, batch_impl: Any, table: Any) -> None:
        # Inspector methods take physical names, even on a connection with
        # schema_translate_map. Inspect the same table the batch will drop.
        inspector = None
        source_schema = self._physical_schema(table)
        if not self.as_sql:
            assert self.connection is not None
            inspector = inspect(self.connection)
            assert isinstance(inspector, DuckDBInspector)
        # Replacing a table implicitly drops its triggers. Replaying the
        # catalog SQL cannot safely account for renamed or removed columns.
        if inspector is not None and duckdb_version >= Version("2.0.0.dev0"):
            triggers = inspector.get_triggers(table.name, schema=source_schema)
            if triggers:
                names = ", ".join(trigger["name"] for trigger in triggers)
                raise alembic.util.CommandError(
                    f"Recreating {table.fullname!r} would drop triggers: {names}. "
                    "Drop them explicitly before the batch and recreate them afterwards."
                )
        new_table = batch_impl.new_table
        batch_tables = getattr(self, "_batch_tables", {})
        batch_tables[(new_table.schema, str(new_table.name))] = new_table
        self._batch_tables = batch_tables
        _add_referenced_tables(new_table)
        for constraint in new_table.foreign_key_constraints:
            if constraint.referred_table.name in (table.name, new_table.name) and (
                constraint.referred_table.schema == table.schema
            ):
                raise alembic.util.CommandError(
                    f"{table.fullname!r} cannot be recreated because it references "
                    "itself, and DuckDB cannot copy such rows in one statement."
                )
        _unqualify_checks(batch_impl, table)
        _discard_checks_on_dropped_columns(batch_impl, table)
        _rename_columns_in_expressions(batch_impl)
        # DuckDB computes generated columns and rejects values for them, so
        # the copy into the new table leaves them out.
        for name, column in batch_impl.columns.items():
            if column.computed is not None and name in batch_impl.column_transfers:
                batch_impl.column_transfers[name].pop("expr", None)
        # Alembic builds the new table without the table comment.
        if new_table.comment is None:
            comment = table.comment
            if comment is None and inspector is not None:
                comment = inspector.get_table_comment(
                    table.name, schema=source_schema
                ).get("text")
            new_table.comment = comment
        implicit = [
            column
            for column in new_table.columns
            if _column_needs_implicit_sequence(column)
        ]
        if not implicit:
            return
        # copy_from models do not carry reflected defaults. Reuse the actual
        # sequence so copying explicit ids cannot reset its position.
        if self.as_sql:
            preparer = self.dialect.identifier_preparer
            defaults = {
                column.name: "nextval("
                + self.dialect.statement_compiler(
                    self.dialect, None
                ).render_literal_value(
                    _implicit_sequence_ddl_name(preparer, column), sqltypes.String()
                )
                + ")"
                for column in table.columns
                if _column_needs_implicit_sequence(column)
            }
        else:
            assert inspector is not None
            defaults = {
                column["name"]: column["default"]
                for column in inspector.get_columns(table.name, schema=source_schema)
            }
        source_names = {
            column.name: name for name, column in batch_impl.columns.items()
        }
        for column in implicit:
            default = defaults.get(source_names.get(column.name, column.name))
            if not default or not default.lower().startswith("nextval("):
                # Name the sequence after this table, not the temporary one.
                default = self._create_sequence(
                    table.name,
                    column.name,
                    source_schema,
                    column.dialect_options["duckdb"]["sequence_name"],
                )
            _use_sequence_default(column, default)
        preserved = getattr(self, "_preserved_batch_sequences", set())
        preserved.add(table)
        self._preserved_batch_sequences = preserved

    def _create_sequence(
        self,
        table_name: str,
        column_name: str,
        schema_name: Optional[str],
        sequence_name: Optional[str] = None,
    ) -> str:
        """Create the sequence behind a column and return its ``nextval`` default."""
        column: Any = schema.Column(
            column_name,
            sqltypes.Integer,
            Identity(),
            duckdb_sequence_name=sequence_name,
        )
        schema.Table(table_name, schema.MetaData(), column, schema=schema_name)
        name = _implicit_sequence_ddl_name(self.dialect.identifier_preparer, column)
        prefix = "CREATE SEQUENCE" + (" IF NOT EXISTS" if sequence_name is None else "")
        self._exec(schema.DDL(f"{prefix} {name}".replace("%", "%%")))
        compiler = self.dialect.statement_compiler(self.dialect, None)
        return f"nextval({compiler.render_literal_value(name, sqltypes.String())})"

    # DuckDB rejects DROP COLUMN, RENAME COLUMN, type and nullability changes
    # on a table that has an index, even after DROP INDEX in the same
    # transaction, and some of them on a column that has a constraint. It also
    # rejects an index or NOT NULL on a column after updating it in the same
    # transaction. Those operations recreate the table in batch mode instead,
    # which rebuilds the remaining indexes afterwards.

    def create_index(self, index: Any, **kw: Any) -> None:
        table_name = index.table.name
        names: Set[str] = set()
        for expression in index.expressions:
            if isinstance(expression, ColumnClause):
                names.add(_fold(expression.name))
            else:
                names |= _names_in_sql(str(expression)) - {_fold(table_name)}
        schema = self._physical_schema(index.table)
        if names and self._must_copy_changed(table_name, schema, names):
            with self._recreate(table_name, schema):
                pass
        super().create_index(index, **kw)

    def drop_index(self, index: Any, **kw: Any) -> None:
        super().drop_index(index, **kw)
        dropped = getattr(self, "_tables_with_dropped_index", set())
        dropped.add((index.table.schema, index.table.name))
        self._tables_with_dropped_index = dropped

    def drop_column(
        self, table_name: str, column: Any, schema: Optional[str] = None, **kw: Any
    ) -> None:
        indexes = self._indexes_blocking_alter(table_name, schema)
        if (
            indexes is None
            and (
                _ALTERS_CHANGED_TABLES
                or not self._must_copy_changed(table_name, schema)
            )
            and not self._constraints_use_column(
                table_name, column.name, schema, dropping=True
            )
        ):
            return super().drop_column(table_name, column, schema=schema, **kw)
        name = self._existing_column(table_name, column.name, schema)
        if name is None:
            if kw.get("if_exists"):
                return None
            return super().drop_column(table_name, column, schema=schema, **kw)
        with self._recreate(table_name, schema) as batch:
            # Like PostgreSQL's DROP COLUMN, drop the column's own indexes,
            # including expression indexes that use it.
            for index in indexes or ():
                if _index_uses_column(index, name):
                    batch.drop_index(index["name"])
            batch.drop_column(name)

    def add_column(
        self, table_name: str, column: Any, schema: Optional[str] = None, **kw: Any
    ) -> None:
        if getattr(column, "identity", None) is not None:
            _check_identity_options(column.identity)
            default = self._create_sequence(
                table_name,
                column.name,
                schema,
                column.dialect_options["duckdb"]["sequence_name"],
            )
            column = column._copy()
            _use_sequence_default(column, default)
        if self.as_sql:
            return super().add_column(table_name, column, schema=schema, **kw)
        # ADD COLUMN stores any other default with an update of the new column.
        updates_rows = (
            _REPLACES_CHANGED_TABLES
            and not self._has_constant_default(column)
            and self._has_rows(table_name, schema)
        )
        # DuckDB rejects ADD COLUMN with CHECK or a generated column. DuckDB 1.x
        # also rejects NOT NULL, and DuckDB 2.x rejects it on a table that has an
        # index or when it updates rows. Recreate the table there instead.
        if (
            column.computed is not None
            or any(isinstance(item, CheckConstraint) for item in column.constraints)
            or (
                not _ALTERS_CHANGED_TABLES
                and self._must_copy_changed(table_name, schema)
            )
        ) or (
            column.nullable is False
            and (
                not _ADDS_NOT_NULL_COLUMNS
                or updates_rows
                or _is_sequence_default(column.server_default)
                or self._indexes_blocking_alter(table_name, schema) is not None
            )
        ):
            if self._existing_column(table_name, column.name, schema) is not None:
                if kw.get("if_not_exists"):
                    return
                # Let DuckDB report the duplicate.
                return super().add_column(table_name, column, schema=schema, **kw)
            added = column._copy()
            # Alembic creates the column's indexes and constraints afterwards.
            added.index = None
            added.unique = None
            with self._recreate(table_name, schema) as batch:
                batch.add_column(added)
            return
        super().add_column(table_name, column, schema=schema, **kw)
        if updates_rows:
            self._mark_changed(
                self.connection, str(table_name), {_fold(str(column.name))}
            )

    def _has_constant_default(self, column: Any) -> bool:
        if column.server_default is None:
            return True
        make_compiler: Any = self.dialect.ddl_compiler
        default = make_compiler(self.dialect, None).get_column_default_string(column)
        return _CONSTANT_DEFAULT_RE.fullmatch(str(default).strip()) is not None

    def _has_rows(self, table_name: str, schema: Optional[str]) -> bool:
        assert self.connection is not None
        preparer: Any = self.dialect.identifier_preparer
        name = preparer.quote(table_name)
        if schema is not None:
            name = f"{preparer.format_schema(schema)}.{name}"
        result = self.connection.exec_driver_sql(f"SELECT 1 FROM {name} LIMIT 1")
        return result.first() is not None

    def alter_column(self, table_name: str, column_name: str, **kw: Any) -> None:
        schema = kw.get("schema")
        if isinstance(kw.get("server_default"), Identity):
            _check_identity_options(kw["server_default"])
            default = self._create_sequence(table_name, column_name, schema)
            kw["server_default"] = text(_escape_text_binds(default))
        if isinstance(kw.get("existing_server_default"), Identity):
            # DuckDB has a plain default there. Alembic has no DDL for Identity.
            kw["existing_server_default"] = None
        changes = {
            key for key in ("nullable", "type_", "name") if kw.get(key) is not None
        }
        if "name" in changes and self._rows_changed(table_name, (column_name,)):
            self._changed_tables[_fold(str(table_name))].add(_fold(str(kw["name"])))
        # SET NOT NULL checks the column, so DuckDB 2.x rejects it after updates.
        changed = changes & {"nullable", "type_"} and self._must_copy_changed(
            table_name, schema, () if not _ALTERS_CHANGED_TABLES else (column_name,)
        )
        if not changes or (
            not changed
            and self._indexes_blocking_alter(table_name, schema) is None
            and not (
                changes & {"type_", "name"}
                and self._constraints_use_column(
                    table_name,
                    column_name,
                    schema,
                    foreign_keys_only="type_" not in changes,
                )
            )
        ):
            return super().alter_column(table_name, column_name, **kw)
        existing = self._existing_column(table_name, column_name, schema)
        if existing is None:
            return super().alter_column(table_name, column_name, **kw)
        column_name = existing
        options = {
            key: value
            for key, value in kw.items()
            if key not in ("schema", "name", "autoincrement", "existing_autoincrement")
        }
        if kw.get("name") is not None:
            options["new_column_name"] = kw["name"]
        with self._recreate(table_name, schema) as batch:
            batch.alter_column(column_name, **options)

    # ALTER TABLE cannot add or drop most constraints, so these recreate the
    # table as well.

    def add_constraint(self, const: Any, **kw: Any) -> None:
        table = const.table
        schema = self._physical_schema(table)
        if self.as_sql or not (
            isinstance(const, (CheckConstraint, ForeignKeyConstraint))
            or (isinstance(const, UniqueConstraint) and not _ADDS_UNIQUE_CONSTRAINTS)
            or self._indexes_blocking_alter(table.name, schema) is not None
            or self._must_copy_changed(table.name, schema)
        ):
            return super().add_constraint(const, **kw)
        create_rule = getattr(const, "_create_rule", None)
        if create_rule is not None and not create_rule(self):
            return None
        name = const.name
        try:
            with self._recreate(table.name, schema) as batch:
                # Batch mode needs a name, and replaces a constraint that has the
                # same one. DuckDB ignores it.
                const.name = "_alembic_tmp_constraint"
                batch.impl.add_constraint(const)
        finally:
            const.name = name

    def drop_constraint(self, const: Any, **kw: Any) -> None:
        if self.as_sql:
            return super().drop_constraint(const, **kw)
        table = const.table
        schema = self._physical_schema(table)
        names = self._constraint_names(table.name, schema)
        if const.name not in names:
            if kw.get("if_exists"):
                return None
            raise alembic.util.CommandError(
                f"Table {table.fullname!r} has no constraint {const.name!r}. DuckDB "
                "ignores the names in your DDL and calls its constraints: "
                f"{', '.join(names) or 'none'}."
            )
        with self._recreate(table.name, schema) as batch:
            batch.impl.drop_constraint(const)

    def _constraint_names(self, table_name: str, schema: Optional[str]) -> List[str]:
        inspector = inspect(self.connection)
        assert inspector is not None
        constraints: List[Any] = [
            inspector.get_pk_constraint(table_name, schema=schema),
            *inspector.get_unique_constraints(table_name, schema=schema),
            *inspector.get_foreign_keys(table_name, schema=schema),
            *inspector.get_check_constraints(table_name, schema=schema),
        ]
        return [item["name"] for item in constraints if item["name"]]

    def _existing_column(
        self, table_name: str, column_name: str, schema: Optional[str]
    ) -> Optional[str]:
        """The catalog's spelling of a column, which DuckDB matches in any case."""
        inspector = inspect(self.connection)
        assert inspector is not None
        for column in inspector.get_columns(table_name, schema=schema):
            if _fold(column["name"]) == _fold(str(column_name)):
                return column["name"]
        return None

    def _indexes_blocking_alter(
        self, table_name: str, schema: Optional[str]
    ) -> Optional[List[Dict[str, Any]]]:
        """Return the table's indexes when they block ALTER, else None."""
        if self.as_sql:
            return None  # offline scripts cannot reflect the table
        inspector = inspect(self.connection)
        assert inspector is not None
        indexes = list(inspector.get_indexes(table_name, schema=schema))
        dropped = getattr(self, "_tables_with_dropped_index", ())
        if indexes or (schema, table_name) in dropped:
            return indexes
        return None

    def _constraints_use_column(
        self,
        table_name: str,
        column_name: str,
        schema: Optional[str],
        foreign_keys_only: bool = False,
        dropping: bool = False,
    ) -> bool:
        """Whether a constraint makes DuckDB reject a change of the column.

        DuckDB does not drop or retype a column with any constraint, and does
        not rename one with a foreign key. It also does not drop a column that
        comes before a column with a key.
        """
        if self.as_sql:
            return False  # offline scripts cannot reflect the table
        inspector = inspect(self.connection)
        assert inspector is not None
        keys = [
            key["constrained_columns"]
            for key in inspector.get_foreign_keys(table_name, schema=schema)
        ]
        checks = []
        if not foreign_keys_only:
            primary_key = inspector.get_pk_constraint(table_name, schema=schema)
            keys.append(primary_key["constrained_columns"])
            keys += [
                key["column_names"]
                for key in inspector.get_unique_constraints(table_name, schema=schema)
            ]
            checks = inspector.get_check_constraints(table_name, schema=schema)
        blocking = {_fold(str(column_name))}
        if dropping:
            names = [
                _fold(column["name"])
                for column in inspector.get_columns(table_name, schema=schema)
            ]
            for name in blocking.intersection(names):
                blocking = set(names[names.index(name) :])
        return any(_fold(name) in blocking for key in keys for name in key) or any(
            _sql_uses_column(
                _unqualify_columns(check["sqltext"], table_name), column_name
            )
            for check in checks
        )

    @contextmanager
    def _recreate(self, table_name: str, schema: Optional[str]) -> Iterator[Any]:
        """A batch that replaces the table, in the schema with this real name."""
        from alembic.migration import MigrationContext
        from alembic.operations import Operations

        assert self.connection is not None
        # The batch takes its names from the catalog, so it must not translate
        # them. Alembic does not translate the names in ALTER TABLE either.
        connection = self.connection
        translate_map = connection.get_execution_options().get("schema_translate_map")
        if translate_map:
            # SQLAlchemy 1.4 returns a copy of the connection.
            connection = connection.execution_options(schema_translate_map={})
        context = MigrationContext.configure(
            connection, opts={"duckdb_recreating": True}
        )
        try:
            with Operations(context).batch_alter_table(
                table_name, schema=schema, recreate="always"
            ) as batch:
                yield batch
        finally:
            if translate_map:
                self.connection.execution_options(schema_translate_map=translate_map)
        # The new table holds a copy without changed rows.
        self._changed_tables.pop(_fold(str(table_name)), None)

    def drop_table(self, table: Any, **kw: Any) -> None:
        batch_tables = getattr(self, "_batch_tables", {})
        key = (table.schema, str(table.name))
        if batch_tables.get(key) is table:
            # Alembic drops the new table when it cannot fill it or replace the
            # old one, then raises the reason again. That error has usually
            # aborted the transaction, and a failed DROP would hide it.
            del batch_tables[key]
            try:
                super().drop_table(table, **kw)
            except DBAPIError:
                pass
            return
        preserved = getattr(self, "_preserved_batch_sequences", set())
        if table not in preserved:
            return super().drop_table(table, **kw)
        preserved.discard(table)
        marker = "_duckdb_preserve_implicit_sequence"
        previous = table.info.get(marker)
        table.info[marker] = True
        try:
            super().drop_table(table, **kw)
        finally:
            if previous is None:
                table.info.pop(marker, None)
            else:
                table.info[marker] = previous

    def compare_server_default(
        self,
        inspector_column: Any,
        metadata_column: Any,
        rendered_metadata_default: Any,
        rendered_inspector_default: Any,
    ) -> bool:
        # The dialect backs autoincrement primary keys with an implicit
        # sequence, which reflects as a nextval(...) default.
        if (
            metadata_column.primary_key
            and metadata_column is metadata_column.table._autoincrement_column
            and metadata_column.server_default is None
        ):
            return False
        metadata_arg = getattr(metadata_column.server_default, "arg", None)
        if isinstance(metadata_arg, str):
            # SQLAlchemy emits a plain string default as a quoted literal, and
            # DuckDB reflects it that way. Alembic passes the bare string.
            rendered_metadata_default = "'" + metadata_arg.replace("'", "''") + "'"
        if rendered_inspector_default is not None:
            rendered_inspector_default = _unescape_text_binds(
                str(rendered_inspector_default)
            )
        if rendered_inspector_default == rendered_metadata_default:
            return False
        if None in (rendered_inspector_default, rendered_metadata_default):
            return True
        # DuckDB stores defaults in its own spelling: '1' for 1, (1 + 1) for
        # 1 + 1, CAST('t' AS BOOLEAN) for true. Compare the normalized text
        # instead of querying, which would abort the migration transaction
        # on an error.
        boolean = isinstance(inspector_column.type, sqltypes.Boolean)
        column_type = self.dialect.type_compiler_instance.process(inspector_column.type)

        def differs(*defaults: str) -> bool:
            first, second = (
                _normalize_default(default, boolean, column_type)
                for default in defaults
            )
            return first != second

        if not differs(rendered_inspector_default, rendered_metadata_default):
            return False
        # Let DuckDB spell both, for example list_value(1, 2) for [1, 2].
        return differs(
            self._duckdb_spelling(rendered_inspector_default),
            self._duckdb_spelling(rendered_metadata_default),
        )

    def _compare_identity_default(
        self, metadata_identity: Any, inspector_identity: Any
    ) -> Any:
        # Used before Alembic 1.18. See _compare_identity below.
        if not isinstance(inspector_identity, schema.DefaultClause):
            return super()._compare_identity_default(
                metadata_identity, inspector_identity
            )
        return set(), set(), not _is_sequence_default(inspector_identity)

    def _duckdb_spelling(self, expression: str) -> str:
        """``expression`` as DuckDB writes it in the catalog, without running it.

        Text that DuckDB cannot parse is returned unchanged. The JSON functions
        report such text in their result, so the transaction stays usable.
        """
        connection = self.connection
        if connection is None:
            return expression
        tree = "json_serialize_sql(CAST($1 AS VARCHAR))"
        parameters = (f"SELECT {expression}",)
        failed = connection.exec_driver_sql(
            f"SELECT json_extract_string({tree}, '$.error')", parameters
        ).scalar()
        if failed != "false":
            return expression
        sql = connection.exec_driver_sql(
            f"SELECT json_deserialize_sql({tree})", parameters
        ).scalar()
        return _MAIN_FUNCTION_RE.sub(
            lambda match: match.group(1) or "", str(sql)[len("SELECT ") :]
        )

    def compare_type(self, inspector_column: Any, metadata_column: Any) -> bool:
        # Alembic compares type classes, so a STRUCT that gained a field
        # looks unchanged. Compare nested types member by member instead.
        inspector_type = inspector_column.type
        metadata_type = metadata_column.type
        if (
            isinstance(_unwrap_type(inspector_type), (FixedArray, sqltypes.ARRAY))
            or isinstance(_unwrap_type(metadata_type), (FixedArray, sqltypes.ARRAY))
            or (_is_nested(inspector_type) and _is_nested(metadata_type))
        ):
            return self._nested_type_differs(inspector_type, metadata_type)
        if isinstance(inspector_type, sqltypes.Enum) and isinstance(
            metadata_type, sqltypes.Enum
        ):
            if not inspector_type.name:
                # DuckDB does not report which named type a column uses.
                return list(inspector_type.enums) != list(metadata_type.enums)
        elif _is_varchar(inspector_type) and _is_varchar(metadata_type):
            # TEXT, CHAR(n), NCHAR, VARCHAR(n) and STRING are all VARCHAR in
            # DuckDB, which keeps no length, so they reflect as String().
            return False
        same = self._same_scalar_type(inspector_type, metadata_type)
        if same is not None:
            return not same
        if isinstance(inspector_type, DuckDBInteger) or isinstance(
            metadata_type, DuckDBInteger
        ):
            # UInt32 creates a UINTEGER column, which reflects as UInteger.
            compiler = self.dialect.type_compiler_instance
            return _integer_name(compiler.process(inspector_type)) != _integer_name(
                compiler.process(metadata_type)
            )
        elif isinstance(inspector_type, sqltypes.Float) and isinstance(
            metadata_type, sqltypes.Float
        ):
            # FLOAT, FLOAT4 and REAL are one 4-byte type in DuckDB.
            compiler = self.dialect.type_compiler_instance
            return _float_width(compiler.process(inspector_type)) != _float_width(
                compiler.process(metadata_type)
            )
        return super().compare_type(inspector_column, metadata_column)

    def _same_scalar_type(
        self, inspector_type: Any, metadata_type: Any
    ) -> Optional[bool]:
        """Compare the DuckDB names of two types, or None when unsure."""
        compiler = self.dialect.type_compiler_instance
        try:
            names = [
                _duckdb_type_name(compiler.process(type_))
                for type_ in (inspector_type, metadata_type)
            ]
        except CompileError:
            return None
        if names[0] == names[1]:
            return True
        # Alembic ignores a scale that only one side declares.
        if all(name.startswith("decimal(") for name in names):
            return False
        return None

    def _nested_type_differs(self, inspector_type: Any, metadata_type: Any) -> bool:
        """Compare STRUCT, UNION, MAP and array members with compare_type.

        Members then follow the rules for top-level columns: VARCHAR lengths,
        integer aliases, float widths and ENUM labels.
        """
        inspector_type = _unwrap_type(inspector_type)
        metadata_type = _unwrap_type(metadata_type)
        for kind in (Struct, Union, Map, FixedArray, sqltypes.ARRAY):
            if isinstance(inspector_type, kind) != isinstance(metadata_type, kind):
                return True
        if isinstance(inspector_type, (Struct, Union)):
            inspector_fields = list(inspector_type._fields or ())
            metadata_fields = list(metadata_type._fields or ())
            return [name for name, _ in inspector_fields] != [
                name for name, _ in metadata_fields
            ] or any(
                self._nested_type_differs(inspector_member, metadata_member)
                for (_, inspector_member), (_, metadata_member) in zip(
                    inspector_fields, metadata_fields
                )
            )
        if isinstance(inspector_type, Map):
            return self._nested_type_differs(
                inspector_type.key_type, metadata_type.key_type
            ) or self._nested_type_differs(
                inspector_type.value_type, metadata_type.value_type
            )
        if isinstance(inspector_type, FixedArray):
            return inspector_type.size != metadata_type.size or (
                self._nested_type_differs(
                    inspector_type.item_type, metadata_type.item_type
                )
            )
        if isinstance(inspector_type, sqltypes.ARRAY):
            return (inspector_type.dimensions or 1) != (
                metadata_type.dimensions or 1
            ) or self._nested_type_differs(
                inspector_type.item_type, metadata_type.item_type
            )
        return self.compare_type(
            schema.Column("member", inspector_type),
            schema.Column("member", metadata_type),
        )

    def compare_indexes(self, metadata_index: Any, reflected_index: Any) -> Any:
        # The generic comparison only compares column names, so every
        # expression index looked changed. Compare the expressions' SQL.
        if not (
            is_expression_index(metadata_index) or is_expression_index(reflected_index)
        ):
            return super().compare_indexes(metadata_index, reflected_index)
        changes = []
        unique = self._compare_index_unique(metadata_index, reflected_index)
        if unique:
            changes.append(unique)
        metadata_sql = [self._index_element_sql(e) for e in metadata_index.expressions]
        reflected_sql = [
            self._index_element_sql(e) for e in reflected_index.expressions
        ]
        if metadata_sql != reflected_sql:
            changes.append(f"expressions {reflected_sql} to {metadata_sql}")
        if changes:
            return ComparisonResult.Different(changes)
        return ComparisonResult.Equal()

    def _index_element_sql(self, element: Any) -> str:
        if isinstance(element, str):
            sql = element
        else:
            sql = str(
                element.compile(
                    dialect=self.dialect,
                    compile_kwargs={"literal_binds": True, "include_table": False},
                )
            )
        return _normalize_index_sql(sql)

    def correct_for_autogen_foreignkeys(
        self, conn_fks: Set[Any], metadata_fks: Set[Any]
    ) -> None:
        # DuckDB accepts RESTRICT and, before 2.0, DEFERRABLE but stores neither,
        # so the same key was dropped and added again on every run. Actions that
        # DuckDB rejects, such as CASCADE, stay visible as a change.
        def columns(key: Any) -> Tuple[Any, ...]:
            return tuple(
                (
                    element.parent.name,
                    element.column.table.schema,
                    element.column.table.name,
                    element.column.name,
                )
                for element in key.elements
            )

        declared = {columns(key): key for key in metadata_fks}
        for key in conn_fks:
            model_key = declared.get(columns(key))
            if model_key is None:
                continue
            for option in ("onupdate", "ondelete"):
                if str(getattr(model_key, option)).upper() == "RESTRICT":
                    setattr(key, option, getattr(model_key, option))
            key.deferrable = model_key.deferrable
            key.initially = model_key.initially

    def correct_for_autogen_constraints(
        self,
        conn_uniques: Any,
        conn_indexes: Any,
        metadata_unique_constraints: Any,
        metadata_indexes: Any,
    ) -> None:
        # DuckDB replaces constraint names with its own (``items_sku_key``), so
        # a named unique constraint in the model is matched by its columns.
        if not isinstance(conn_uniques, set) or not isinstance(
            metadata_unique_constraints, set
        ):
            return
        conn_names = {uc.name for uc in conn_uniques}
        conn_by_columns: Dict[Tuple[str, ...], List[Any]] = {}
        for uc in conn_uniques:
            conn_by_columns.setdefault(_column_names(uc.columns), []).append(uc)
        for uc in list(metadata_unique_constraints):
            if not isinstance(uc.name, str) or uc.name in conn_names:
                continue
            matches = conn_by_columns.get(_column_names(uc.columns))
            if matches:
                conn_uniques.discard(matches.pop())
                metadata_unique_constraints.discard(uc)

    def render_type(self, type_obj: Any, autogen_context: Any) -> Any:
        # Alembic's default rendering uses repr(), which prints member types
        # as classes (<class 'sqlalchemy...Integer'>) inside these types.
        if isinstance(type_obj, FixedArray):
            autogen_context.imports.add("import duckdb_sqlalchemy.datatypes")
            item = _repr_type(type_obj.item_type, autogen_context)
            return f"duckdb_sqlalchemy.datatypes.FixedArray({item}, {type_obj.size})"
        if isinstance(type_obj, (Struct, Union, Map)):
            autogen_context.imports.add("import duckdb_sqlalchemy.datatypes")
            name = f"duckdb_sqlalchemy.datatypes.{type(type_obj).__name__}"
            if isinstance(type_obj, Map):
                key = _repr_type(type_obj.key_type, autogen_context)
                value = _repr_type(type_obj.value_type, autogen_context)
                return f"{name}({key}, {value})"
            fields = ", ".join(
                f"{field!r}: {_repr_type(member, autogen_context)}"
                for field, member in type_obj._fields or ()
            )
            return f"{name}({{{fields}}})"
        if isinstance(type_obj, _SCALAR_DUCKDB_TYPES):
            autogen_context.imports.add("import duckdb_sqlalchemy.datatypes")
            crs = getattr(type_obj, "crs", None)
            argument = "" if crs is None else repr(crs)
            return f"duckdb_sqlalchemy.datatypes.{type(type_obj).__name__}({argument})"
        if isinstance(type_obj, sqltypes.ARRAY):
            # Alembic finds the item type with an unescaped regular expression,
            # which fails for ENUM labels such as "a+b" or "a[]", and prints
            # the items of postgresql.ARRAY without a module.
            module = type(type_obj).__module__
            if module.startswith("sqlalchemy.dialects.postgresql"):
                name = "postgresql.ARRAY"
            elif module.startswith(("sqlalchemy.", "duckdb_sqlalchemy.")) or (
                _contains_duckdb_type(type_obj.item_type)
            ):
                name = f"{autogen_context.opts['sqlalchemy_module_prefix'] or ''}ARRAY"
            else:
                return False
            item = _repr_type(type_obj.item_type, autogen_context)
            options = "".join(
                f", {option}={getattr(type_obj, option)!r}"
                for option in ("as_tuple", "dimensions", "zero_indexes")
                if getattr(type_obj, option)
            )
            return f"{name}({item}{options})"
        return False


_CAST_RE = re.compile(r"CAST\((.*) AS ([\w\s(),\"]+)\)", re.IGNORECASE | re.DOTALL)
# DuckDB stores x::VARCHAR as CAST(x AS VARCHAR)
_SHORT_CAST_RE = re.compile(r"(.*?)\s*::\s*([\w\s(),\"]+)", re.DOTALL)
_STRING_RE = re.compile(r"('(?:[^']|'')*')")
# DuckDB 1.x qualifies some functions, as in main.list_value(1, 2). Strings and
# quoted names match first, so their text stays.
_MAIN_FUNCTION_RE = re.compile(r"""('(?:[^']|'')*'|"(?:[^"]|"")*")|\bmain\.(?=[\w"])""")
_BOOLEAN_DEFAULTS = {"t": "true", "true": "true", "f": "false", "false": "false"}


def _normalize_sql_expression(value: str) -> str:
    """Normalize SQL tokens while retaining quoted identifier/literal contents."""
    parts = re.split(r"""('(?:[^']|'')*'|"(?:[^"]|"")*")""", value)
    return "".join(
        part if part.startswith(("'", '"')) else re.sub(r"\s+", "", part.lower())
        for part in parts
    )


def _normalize_default(
    value: str, boolean: bool, column_type: Optional[str] = None
) -> str:
    value = _strip_enclosing_parentheses(str(value))
    match = _CAST_RE.fullmatch(value) or _SHORT_CAST_RE.fullmatch(value)
    if match and (
        column_type is None
        or _duckdb_type_name(match.group(2)) == _duckdb_type_name(column_type)
    ):
        # Casting to the column type is redundant at insertion. A cast to a
        # different type can round or truncate first and must remain visible.
        value = _strip_enclosing_parentheses(match.group(1))
    if boolean:
        if _STRING_RE.fullmatch(value):
            value = value[1:-1].replace("''", "'")
        return _BOOLEAN_DEFAULTS.get(value.lower(), value)
    # Numeric quoted literals are DuckDB's canonical spelling of numeric
    # defaults. Other strings must stay quoted: '1+1' is not the expression 1+1.
    if _STRING_RE.fullmatch(value) and re.fullmatch(
        r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?", value[1:-1]
    ):
        return value[1:-1]
    return _normalize_sql_expression(value)


def _is_varchar(type_obj: Any) -> bool:
    return isinstance(type_obj, sqltypes.String) and not isinstance(
        type_obj, sqltypes.Enum
    )


def _unwrap_type(type_obj: Any) -> Any:
    """The nested type a TypeDecorator wraps. Scalar decorators such as
    ``Interval`` stay, as they compile to their own DDL."""
    type_obj = sqltypes.to_instance(type_obj)
    while isinstance(type_obj, sqltypes.TypeDecorator):
        impl = sqltypes.to_instance(
            type_obj.impl_instance if SQLALCHEMY_2 else type_obj.impl
        )
        if not isinstance(impl, (Struct, Union, Map, FixedArray, sqltypes.ARRAY)):
            break
        type_obj = impl
    return type_obj


def _is_nested(type_obj: Any) -> bool:
    if isinstance(type_obj, sqltypes.ARRAY):
        # A LIST of a named ENUM reflects with an unnamed ENUM item.
        return isinstance(
            type_obj.item_type, (Struct, Union, Map, FixedArray, sqltypes.Enum)
        )
    return isinstance(type_obj, (Struct, Union, Map, FixedArray))


_SCALAR_DUCKDB_TYPES = (
    DuckDBInteger,
    TimestampS,
    TimestampMs,
    TimestampNs,
    TimestampTzNs,
    TimeNs,
    Variant,
    Geography,
    Geometry,
)


def _contains_duckdb_type(type_obj: Any) -> bool:
    if isinstance(type_obj, (FixedArray, Struct, Union, Map, *_SCALAR_DUCKDB_TYPES)):
        return True
    return isinstance(type_obj, sqltypes.ARRAY) and _contains_duckdb_type(
        type_obj.item_type
    )


def _column_names(columns: Collection[Any]) -> Tuple[str, ...]:
    return tuple(column.name for column in columns)


# A string literal, a quoted identifier, or a bare word.
_SQL_TOKEN_RE = re.compile(r"""'(?:[^']|'')*'|"((?:[^"]|"")*)"|([A-Za-z_][\w$]*)""")

_SQL_TOKEN_OR_PARENTHESIS_RE = re.compile(_SQL_TOKEN_RE.pattern + "|[()]")


def _normalize_index_sql(value: str) -> str:
    """Index expression SQL without case, spacing, identifier quotes or outer
    parentheses, keeping string literals. DuckDB reports ``lower(email)`` as
    ``(lower(email))``.
    """
    value = _strip_enclosing_parentheses(value)
    parts = re.split(r"""('(?:[^']|'')*'|"(?:[^"]|"")*")""", value)
    return "".join(
        part
        if part.startswith("'")
        else part[1:-1].replace('""', '"').lower()
        if part.startswith('"')
        else re.sub(r"\s+", "", part.lower())
        for part in parts
    )


# Statements that change existing rows, including INSERT ... ON CONFLICT DO UPDATE.
_CHANGES_ROWS_RE = re.compile(
    r"\b(?:update|delete|truncate|merge|insert\s+or\s+replace)\b", re.IGNORECASE
)
# The ones that can change columns without naming them.
_CHANGES_ALL_COLUMNS_RE = re.compile(
    r"\b(?:merge|insert\s+or\s+replace)\b", re.IGNORECASE
)
# The table in UPDATE t, DELETE FROM t, TRUNCATE t, MERGE INTO t or INSERT INTO t.
_CHANGED_TABLE_RE = re.compile(
    r"""\b(?:update(?!\s+set\b)|delete\s+from|truncate(?:\s+table)?|into)\s+"""
    r"""(?:(?:"(?:[^"]|"")*"|\w+)\s*\.\s*)*(?:"((?:[^"]|"")*)"|(\w+))""",
    re.IGNORECASE,
)
# The group keeps quoted identifiers, which can hold the start of a comment.
_SQL_COMMENT_OR_STRING_RE = re.compile(
    r"""("(?:[^"]|"")*")|'(?:[^']|'')*'|--[^\n]*|/\*.*?\*/""", re.DOTALL
)


def _unquote(quoted: str, bare: str) -> str:
    return quoted.replace('""', '"') if quoted else bare


def _names_in_sql(sql: str) -> Set[str]:
    """Every quoted or bare word outside string literals."""
    return {
        _fold(_unquote(quoted, bare))
        for quoted, bare in _SQL_TOKEN_RE.findall(sql)
        if quoted or bare
    }


def _cast_type_spans(sql: str) -> List[Tuple[int, int]]:
    """Where the types of ``CAST(value AS type)`` are in an expression."""
    spans = []
    # The start of the type in each open parenthesis, once its AS was read.
    starts: List[Optional[int]] = [None]
    for match in _SQL_TOKEN_OR_PARENTHESIS_RE.finditer(sql):
        token = match.group()
        if token == "(":
            starts.append(None)
        elif token == ")" and len(starts) > 1:
            start = starts.pop()
            if start is not None:
                spans.append((start, match.start()))
        elif token.upper() == "AS" and starts[-1] is None:
            starts[-1] = match.end()
    return spans


def _rename_columns_in_sql(sql: str, renames: Dict[str, str]) -> str:
    """Replace column names in an expression, as DuckDB's RENAME COLUMN does."""
    keywords = _get_reserved_words() | {"between"}
    types = _cast_type_spans(sql)

    def is_syntax(word: str, start: int, end: int) -> bool:
        """Whether an unquoted word is a keyword, function or type here."""
        before, after = sql[:start].rstrip(), sql[end:].lstrip()
        return (
            word.lower() in keywords
            or after.startswith(("(", "'"))  # lower(x), DATE '2024-01-01'
            or before.endswith("::")
            # A unit, as in INTERVAL 3 day
            or re.search(r"(?:'|(?<![\w$])[\d.]+)$", before) is not None
        )

    def replace(match: Any) -> str:
        quoted, bare = match.groups()
        name = quoted.replace('""', '"') if quoted is not None else bare
        start, end = match.span()
        if (
            name is None
            or _fold(name) not in renames
            or sql[:start].rstrip().endswith(".")  # a STRUCT field
            or sql[end:].lstrip().startswith(":=")  # struct_pack(field := value)
            or re.search(r"\bcollate\s*$", sql[:start], re.IGNORECASE)
            or any(first <= start < last for first, last in types)
            or (bare is not None and is_syntax(bare, start, end))
        ):
            return match.group()
        return '"' + renames[_fold(name)].replace('"', '""') + '"'

    return _SQL_TOKEN_RE.sub(replace, sql)


def _unqualify_columns(sql: str, table_name: str) -> str:
    """Turn ``table.column`` into ``column``, but not ``schema.function(...)``."""
    types = _cast_type_spans(sql)
    parts = []
    kept = 0
    for match in _SQL_TOKEN_RE.finditer(sql):
        quoted, bare = match.groups()
        name = quoted.replace('""', '"') if quoted is not None else bare
        if name is None or _fold(name) != _fold(str(table_name)):
            continue
        start, end = match.span()
        before = sql[:start].rstrip()
        dot = re.match(r"\s*\.\s*", sql[end:])
        column = _SQL_TOKEN_RE.match(sql, end + dot.end()) if dot else None
        if (
            dot is None
            or column is None
            or before.endswith((".", "::"))
            or any(first <= start < last for first, last in types)
        ):
            continue
        after = sql[column.end() :].lstrip()
        column_name = (column.group(1) or "").replace('""', '"') or column.group(2)
        if after.startswith("(") or (
            # DuckDB reads the rest of table.struct.field as table.column when
            # the column has the table's name.
            after.startswith(".") and _fold(str(column_name)) == _fold(name)
        ):
            continue
        parts.append(sql[kept:start])
        kept = end + dot.end()
    return "".join(parts) + sql[kept:]


def _unqualify_checks(batch_impl: Any, table: Any) -> None:
    """Drop the table's name from its CHECKs, as the new table has another one."""
    for constraint in batch_impl.new_table.constraints:
        clause = getattr(constraint, "sqltext", None)
        if isinstance(clause, TextClause):
            sql = _unqualify_columns(_unescape_text_binds(clause.text), table.name)
            clause.text = _escape_text_binds(sql)


def _rename_columns_in_expressions(batch_impl: Any) -> None:
    """Follow column renames in CHECKs, generated columns and expression indexes."""
    renames = {
        _fold(name): column.name
        for name, column in batch_impl.columns.items()
        if column.name != name
    }
    if not renames:
        return
    table = batch_impl.new_table
    clauses = [getattr(item, "sqltext", None) for item in table.constraints]
    clauses += [getattr(column.computed, "sqltext", None) for column in table.columns]
    for index in batch_impl.indexes.values():
        clauses.extend(index.expressions)
    for clause in clauses:
        if isinstance(clause, TextClause):
            sql = _rename_columns_in_sql(_unescape_text_binds(clause.text), renames)
            clause.text = _escape_text_binds(sql)


def _index_uses_column(index: Dict[str, Any], column_name: str) -> bool:
    """Whether a reflected index covers ``column_name`` or uses it in an expression."""
    if column_name in (index.get("column_names") or ()):
        return True
    return any(
        _sql_uses_column(expression, column_name)
        for expression in index.get("expressions") or ()
    )


def _sql_uses_column(sql: str, column_name: str) -> bool:
    return _rename_columns_in_sql(sql, {_fold(column_name): ""}) != sql


def _add_referenced_tables(new_table: Any) -> None:
    """Add the tables that the foreign keys of a batch reference to its metadata.

    Alembic puts copied foreign keys in the schema of the new table, but the
    tables they reference in the schema that the original keys name. The two
    differ with a ``schema_translate_map``.
    """
    tables = new_table.metadata.tables
    for key in new_table.foreign_keys:
        referenced, _, column_name = key.target_fullname.rpartition(".")
        if referenced not in tables:
            name = referenced
            if new_table.schema:
                name = referenced[len(new_table.schema) + 1 :]
            schema.Table(name, new_table.metadata, schema=new_table.schema)
        if column_name not in tables[referenced].columns:
            tables[referenced].append_column(
                schema.Column(column_name, sqltypes.NullType())
            )


def _discard_checks_on_dropped_columns(batch_impl: Any, table: Any) -> None:
    """Drop a column's CHECKs with it, as PostgreSQL's DROP COLUMN does."""
    dropped = [name for name in table.columns.keys() if name not in batch_impl.columns]
    # Checks that the batch adds stay, so DuckDB reports a missing column.
    checks = {
        item.name for item in table.constraints if isinstance(item, CheckConstraint)
    }
    constraints = batch_impl.new_table.constraints
    for constraint in list(constraints):
        clause = getattr(constraint, "sqltext", None)
        if (
            isinstance(clause, TextClause)
            and constraint.name in checks
            and any(
                _sql_uses_column(_unescape_text_binds(clause.text), name)
                for name in dropped
            )
        ):
            constraints.discard(constraint)


def _prepare_compared_schemas(autogen_context: Any, schemas: Set[Any]) -> None:
    """Adapt the schemas of ``include_schemas=True`` to DuckDB's names.

    ``get_schema_names()`` names schemas ``database.schema``. Alembic replaces
    only the bare default schema name with ``None``, so it compared the current
    schema both as ``None`` and as ``db.main`` and proposed dropping every
    table in it. The ``system`` and ``temp`` catalogs hold no user tables.
    """
    connection = autogen_context.connection
    if connection is None:
        return
    preparer = connection.dialect.identifier_preparer
    database, current_schema = connection.execute(
        text("SELECT current_database(), current_schema()")
    ).one()
    current = (database.lower(), current_schema.lower())
    for name in [name for name in schemas if name is not None]:
        try:
            database_name, schema_name = preparer._separate(name)
        except ValueError:
            continue
        if database_name is None or schema_name is None:
            continue
        if database_name.lower() in ("system", "temp") or (
            (database_name.lower(), schema_name.lower()) == current
        ):
            schemas.discard(name)
    if autogen_context.opts.get("include_schemas"):
        _use_model_schema_names(autogen_context, schemas, current)


def _use_model_schema_names(
    autogen_context: Any, schemas: Set[Any], current: Tuple[str, str]
) -> None:
    """Compare ``app.analytics`` as ``analytics`` if the models call it that.

    Alembic matches tables by schema name. Under different names it proposed
    creating every table of the schema again and dropping the existing ones.
    """
    connection = autogen_context.connection
    dialect = connection.dialect
    model_names = {table.schema for table in autogen_context.sorted_tables}
    model_names.add(autogen_context.migration_context.version_table_schema)
    names: Dict[Tuple[str, str], List[str]] = {}
    for name in model_names - {None}:
        try:
            where, params = dialect._build_query_where(schema_name=name)
        except ValueError:
            continue
        found = connection.execute(
            text(
                "SELECT database_name, schema_name FROM duckdb_schemas() "
                f"WHERE true {where}"
            ),
            params,
        ).first()
        if found is not None:
            names.setdefault(tuple(found), []).append(name)
    for (database_name, schema_name), spellings in names.items():
        # Models that mix names for one schema keep the qualified one.
        if (
            len(spellings) > 1
            or (database_name.lower(), schema_name.lower()) == current
        ):
            continue
        quote = dialect.identifier_preparer.quote
        qualified = f"{quote(database_name)}.{quote(schema_name)}"
        # include_name filters have seen only the qualified name so far.
        if qualified in schemas or autogen_context.run_name_filters(
            spellings[0], "schema", {}
        ):
            schemas.discard(qualified)
            schemas.add(spellings[0])


if hasattr(alembic.util, "DispatchPriority"):
    # Alembic 1.18+ runs a dialect's comparators before the default ones.
    @_comparators.dispatch_for(
        "column",
        qualifier="duckdb",
        priority=alembic.util.DispatchPriority.FIRST,
        subgroup="server_default",
    )
    def _compare_identity(
        autogen_context: Any,
        alter_column_op: Any,
        schema: Any,
        tname: Any,
        cname: Any,
        conn_col: Any,
        metadata_col: Any,
    ) -> Any:
        # Alembic accepts only a reflected Identity here. DuckDB reflects the
        # default of the column's sequence instead.
        default = conn_col.server_default
        if metadata_col.identity is None or default is None:
            return alembic.util.PriorityDispatchResult.CONTINUE
        alter_column_op.existing_server_default = default
        compares = autogen_context.migration_context._user_compare_server_default
        if compares is not False and not _is_sequence_default(default):
            alter_column_op.modify_server_default = metadata_col.server_default
        return alembic.util.PriorityDispatchResult.STOP

    @_comparators.dispatch_for(
        "schema", qualifier="duckdb", priority=alembic.util.DispatchPriority.FIRST
    )
    def _compare_duckdb_schemas(
        autogen_context: Any, upgrade_ops: Any, schemas: Set[Any]
    ) -> Any:
        _prepare_compared_schemas(autogen_context, schemas)
        return alembic.util.PriorityDispatchResult.CONTINUE

else:  # pragma: no cover - depends on the Alembic version
    # Earlier versions run a dialect's comparators instead of the default ones.
    @_comparators.dispatch_for("schema", qualifier="duckdb")
    def _compare_duckdb_schemas(
        autogen_context: Any, upgrade_ops: Any, schemas: Set[Any]
    ) -> Any:
        _prepare_compared_schemas(autogen_context, schemas)
        _comparators.dispatch("schema")(autogen_context, upgrade_ops, schemas)


if _previous_impl is not None:
    # keep an implementation that env.py registered before this module loaded
    _alembic_impl._impls["duckdb"] = _previous_impl


@compiles(RenameTable, "duckdb")
def _visit_rename_table(element: RenameTable, compiler: Any, **kw: Any) -> str:
    # DuckDB keeps the table in its current schema. RENAME TO accepts only
    # the new identifier, unlike Alembic's generic schema-qualified target.
    preparer = compiler.preparer
    source = schema.Table(element.table_name, schema.MetaData(), schema=element.schema)
    table = preparer.format_table(source)
    return f"ALTER TABLE {table} RENAME TO {preparer.quote(element.new_table_name)}"


@compiles(ColumnComment, "duckdb")
def _visit_column_comment(element: ColumnComment, compiler: Any, **kw: Any) -> str:
    comment = (
        compiler.sql_compiler.render_literal_value(element.comment, sqltypes.String())
        if element.comment is not None
        else "NULL"
    )
    return "COMMENT ON COLUMN {table}.{column} IS {comment}".format(
        table=format_table_name(compiler, element.table_name, element.schema),
        column=format_column_name(compiler, element.column_name),
        comment=comment,
    )
