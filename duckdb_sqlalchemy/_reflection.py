"""Reflection from DuckDB's catalog functions, not the pg_catalog emulation."""

import re
import string
from collections import defaultdict
from inspect import signature
from itertools import count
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

from packaging.version import Version
from sqlalchemy import text, util
from sqlalchemy import types as sqltypes
from sqlalchemy.dialects.postgresql.base import PGDialect, PGInspector
from sqlalchemy.dialects.postgresql.psycopg2 import PGDialect_psycopg2
from sqlalchemy.exc import NoSuchTableError
from sqlalchemy.sql import bindparam
from sqlalchemy.sql.compiler import IdentifierPreparer
from sqlalchemy.sql.elements import TextClause
from sqlalchemy.sql.selectable import Select

from ._ddl import DuckDBIdentifierPreparer, _escape_text_binds
from ._supports import SQLALCHEMY_2, SQLALCHEMY_VERSION, supports_attach
from .datatypes import ISCHEMA_NAMES, FixedArray, Geometry, Map, Struct, TimestampTzNs
from .datatypes import Union as UnionType

if TYPE_CHECKING or SQLALCHEMY_2:
    from sqlalchemy.engine.reflection import (
        ObjectKind,
        ObjectScope,
        ReflectionDefaults,
        cache,
    )
else:
    from ._sqlalchemy14 import ObjectKind, ObjectScope, ReflectionDefaults, cache

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection, RowMapping
    from sqlalchemy.engine.interfaces import (
        ReflectedCheckConstraint,
        ReflectedForeignKeyConstraint,
        ReflectedIndex,
        ReflectedPrimaryKeyConstraint,
        ReflectedUniqueConstraint,
    )

    from .capabilities import DuckDBCapabilities

_NAMED_TYPE_LOADER_ARGUMENT = SQLALCHEMY_VERSION >= Version("2.1.0b1")
_EMPTY_NAMED_TYPE_LOADER = SimpleNamespace(enums={}, domains={})
_REFLECT_TYPE_TAKES_COLLATION = (
    hasattr(PGDialect, "_reflect_type")
    and "collation" in signature(PGDialect._reflect_type).parameters
)


# DuckDB ignores the case of ASCII letters only when it compares names: the
# tables "Ä" and "ä" can both exist. str.lower() and lower() also change
# other letters, and not always to the same result.
_UPPER, _LOWER = string.ascii_uppercase, string.ascii_lowercase
_FOLD_TABLE = str.maketrans(_UPPER, _LOWER)
_FOLDED = f"translate({{}}, '{_UPPER}', '{_LOWER}')"


def _fold(name: str) -> str:
    """Return the form of ``name`` that DuckDB compares."""
    return name.translate(_FOLD_TABLE)


def _same_name(left: str, right: str) -> str:
    """Return SQL that compares two names as DuckDB does."""
    return f"{_FOLDED.format(left)} = {_FOLDED.format(right)}"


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
            dialect = cast("ReflectionDialect", self.dialect)
            return dialect.get_enums(conn, schema, info_cache=self.info_cache)

    def get_domains(self, schema: Optional[str] = None) -> Any:
        """DuckDB has no domain types."""
        return []

    def reflect_table(self, table: Any, *args: Any, **kwargs: Any) -> None:
        # SQL that the caller wrote in the Table stays as it is.
        written = {id(element) for element in _table_sql_elements(table)}
        super().reflect_table(table, *args, **kwargs)
        for element in _table_sql_elements(table):
            if id(element) not in written:
                element.text = _escape_text_binds(element.text)
                element._bindparams = {}
        if not SQLALCHEMY_2:
            # 1.4 reflects expression indexes without their expressions.
            for index in [i for i in table.indexes if not i.expressions]:
                util.warn(
                    f"Skipped reflection of expression-based index {index.name}, "
                    "which SQLAlchemy 1.4 does not support"
                )
                table.indexes.discard(index)

    def get_triggers(
        self, table_name: str, schema: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        """List the triggers on a table, including DuckDB's SQL for each one."""
        with self._operation_context() as conn:
            dialect = cast("ReflectionDialect", self.dialect)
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


def _table_sql_elements(table: Any) -> List[Any]:
    """The text() elements in a table's defaults, constraints and indexes."""
    elements: List[Any] = []
    for column in table.columns:
        elements.append(getattr(column.server_default, "arg", None))
        elements.append(getattr(column.computed, "sqltext", None))
    elements.extend(getattr(item, "sqltext", None) for item in table.constraints)
    for index in table.indexes:
        elements.extend(index.expressions)
    return [element for element in elements if isinstance(element, TextClause)]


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


def _number_repeated_names(constraints: List[Dict[str, Any]]) -> None:
    """Tell a table's constraints with the same name apart, as PostgreSQL does.

    DuckDB names every CHECK on column ``n`` of table ``t`` ``t_n_check``.
    Alembic keeps constraints by name when it recreates a table, so all but one
    of them would be lost.
    """
    names = {row["constraint_name"] for row in constraints}
    seen = set()
    for row in constraints:
        name = row["constraint_name"]
        if name in seen:
            number = next(n for n in count(1) if f"{name}{n}" not in names)
            name = row["constraint_name"] = f"{name}{number}"
            names.add(name)
        seen.add(name)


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


# DuckDB 2.1 makes the collation part of the type.
_COLLATED_VARCHAR_RE = re.compile(r"VARCHAR\('((?:[^']|'')*)'\)")


def _column_collation(table_sql: str, column_name: str) -> Optional[str]:
    """The collation of a VARCHAR column in a CREATE TABLE statement, if any."""
    quoted = '"' + column_name.replace('"', '""') + '"'
    # Match string literals first, so a default cannot look like a column.
    pattern = re.compile(
        r"'(?:[^']|'')*'|(?:\(|, )(?:%s|%s) VARCHAR COLLATE (\w+(?:\.\w+)*)"
        % (re.escape(quoted), re.escape(column_name))
    )
    for match in pattern.finditer(table_sql):
        if match.group(1):
            return match.group(1)
    return None


def _is_system_schema(schema: Optional[str]) -> bool:
    name = (schema or "").rpartition(".")[2].strip('"').lower()
    return name in ("information_schema", "pg_catalog")


class ReflectionDialect(PGDialect_psycopg2):
    """The reflection half of the dialect. ``Dialect`` adds everything else."""

    inspector = DuckDBInspector
    ischema_names = util.update_copy(PGDialect.ischema_names, ISCHEMA_NAMES)
    preparer = DuckDBIdentifierPreparer
    identifier_preparer: DuckDBIdentifierPreparer

    if TYPE_CHECKING:

        @property
        def capabilities(self) -> "DuckDBCapabilities": ...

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
            WHERE schema_name <> 'pg_catalog'
            AND (database_name <> 'system'
                 OR schema_name IN ('main', 'information_schema'))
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
                    f"WHERE {_same_name('sequence_name', ':sequence_name')} "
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

        ``schema_name`` may be ``<db name>.<schema name>``. A bare name is a
        schema in the current database, else an attached database, whose
        default schema DuckDB then uses, else a schema in the first attached
        database that has it. Without a schema, ``default_to_current_schema``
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
            sql += f"AND {_same_name('table_name', ':table_name')}\n"
            params.update({"table_name": table_name})

        if schema_name is not None:
            # Schema and database names resolve case-insensitively, as tables do.
            schema_filter = _same_name("schema_name", ":schema_name")
            params.update({"schema_name": schema_name})
            if database_name is None:
                # An attached PostgreSQL database has "public" instead of "main".
                database_filter = (
                    f"({_same_name('database_name', ':schema_name')} "
                    "AND schema_name IN ('main', 'public'))"
                )
                relation_filter = (
                    "(database_name, schema_name) IN (\n"
                    "    SELECT (database_name, schema_name) FROM duckdb_schemas()\n"
                    f"    WHERE {schema_filter} OR {database_filter}\n"
                    "    ORDER BY CASE\n"
                    f"        WHEN database_name = current_database() AND {schema_filter}"
                    " THEN 0\n"
                    f"        WHEN {database_filter} THEN 1\n"
                    "        ELSE 2\n"
                    "    END, database_name, schema_name\n"
                    "    LIMIT 1\n"
                    ")"
                )
                if include_temporary:
                    relation_filter = (
                        f"((temporary AND {schema_filter}) OR {relation_filter})"
                    )
                sql += f"AND {relation_filter}\n"
            else:
                sql += f"AND {schema_filter}\n"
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
            sql += f"AND {_same_name('database_name', ':database_name')}\n"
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
            AND schema_name <> 'pg_catalog'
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
            WHERE schema_name <> 'pg_catalog'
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
        include_system: bool = False,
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
                f"AS requested ON {_same_name('reflected.table_name', 'requested.name')})"
            )
            params["filter_names"] = names
        sql = f"""
            SELECT {columns}
            FROM {relation}
            WHERE TRUE
            """
        if not include_system:
            sql += "AND schema_name <> 'pg_catalog'\n"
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
            include_system=_is_system_schema(schema)
            or any(_is_system_schema(name) for _, name in (relations or {}).values()),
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
                key = (row["database_name"], row["schema_name"], _fold(name))
                column = row["column_name"]
                spellings.setdefault(key, (name, {}))[1][_fold(column)] = column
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
            # Listings hide system views, but a named one can be reflected.
            include_system=bool(filter_names) and _is_system_schema(schema),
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
            by_table: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
            for row in self._rows_for_reflected_relations(
                connection.execute(stmt, params).mappings(), tables
            ):
                reflected = dict(row)
                kind = reflected.pop("constraint_type")
                by_type[kind][reflected["table_name"]].append(reflected)
                by_table[reflected["table_name"]].append(reflected)
            for constraints in by_table.values():
                _number_repeated_names(constraints)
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
                f"WHERE {_FOLDED.format('table_name')} IN "
                "(SELECT unnest(CAST(:names AS VARCHAR[])))"
            ),
            {"names": sorted({key[2] for key in missing})},
        )
        for database, schema, table, column in result:
            key = (database, schema, _fold(table))
            if key in missing:
                spellings.setdefault(key, (table, {}))[1][_fold(column)] = column
        return spellings

    def _constrained_columns(
        self,
        connection: "Connection",
        tables: Dict[str, Tuple[str, str]],
        rows: Dict[str, List[Dict[str, Any]]],
        info_cache: Optional[Dict[Any, Any]],
    ) -> Dict[str, List[List[str]]]:
        """Return the columns of each constraint in their catalog spelling.

        A constraint keeps the names as written in it, and DuckDB resolves
        them case-insensitively. SQLAlchemy matches them exactly.
        """
        spellings = self._column_spellings(
            connection, {(*tables[name], _fold(name)) for name in rows}, info_cache
        )
        result = {}
        for name, constraints in rows.items():
            _, columns = spellings.get((*tables[name], _fold(name)), (name, {}))
            result[name] = [
                [
                    columns.get(_fold(column), column)
                    for column in row["constraint_column_names"] or []
                ]
                for row in constraints
            ]
        return result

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
            # SQLAlchemy added the required collation argument during 2.0.
            options = {"collation": None} if _REFLECT_TYPE_TAKES_COLLATION else {}
            if _NAMED_TYPE_LOADER_ARGUMENT:
                return reflect_type(
                    format_type,
                    _EMPTY_NAMED_TYPE_LOADER,
                    type_description=type_description,
                    **options,
                )
            return reflect_type(
                format_type, {}, {}, type_description=type_description, **options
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
        elif upper.startswith("GEOMETRY(") and normalized.endswith("')"):
            crs = normalized[normalized.index("'") + 1 : -2].replace("''", "'")
            reflected = Geometry(crs)
        elif _COLLATED_VARCHAR_RE.fullmatch(normalized):
            # COLLATE is only valid on a column, so an element or a field of a
            # nested type cannot keep it.
            reflected = sqltypes.String()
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

    def _columns_from_table_sql(
        self, connection: "Connection", rows: Sequence[Dict[str, Any]]
    ) -> Tuple[
        Dict[Tuple[str, str, str, str], str], Dict[Tuple[str, str, str, str], str]
    ]:
        """Generated expressions and collations, keyed by lower-cased table name.

        duckdb_columns() reports a generated column's expression as its
        default and omits collations, so only the table's CREATE statement
        has either.
        """
        candidates = [
            row
            for row in rows
            if row["data_type"] == "VARCHAR"
            or row["column_default"] is not None
            and not re.match(r"^nextval\s*\(", row["column_default"], re.IGNORECASE)
        ]
        if not candidates:
            return {}, {}
        names = sorted({_fold(row["table_name"]) for row in candidates})
        result = connection.execute(
            text(
                "SELECT database_name, schema_name, table_name, sql "
                f"FROM duckdb_tables() WHERE {_FOLDED.format('table_name')} IN "
                "(SELECT unnest(CAST(:names AS VARCHAR[]))) "
                "AND (contains(sql, 'GENERATED ALWAYS AS(') "
                "OR contains(sql, ' COLLATE '))"
            ),
            {"names": names},
        )
        table_sql = {
            (database_name, schema_name, _fold(table_name)): sql
            for database_name, schema_name, table_name, sql in result
        }
        collations: Dict[Tuple[str, str, str, str], str] = {}
        expressions: Dict[Tuple[str, str, str, str], str] = {}
        for row in candidates:
            sql = table_sql.get(
                (row["database_name"], row["schema_name"], _fold(row["table_name"]))
            )
            if sql is None:
                continue
            key = (
                row["database_name"],
                row["schema_name"],
                _fold(row["table_name"]),
                row["column_name"],
            )
            expression = _generated_column_expression(
                sql, row["column_name"], row["data_type"]
            )
            if expression is not None:
                expressions[key] = expression
            elif row["data_type"] == "VARCHAR":
                collation = _column_collation(sql, row["column_name"])
                if collation is not None:
                    collations[key] = collation
        return expressions, collations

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
        generated, collations = self._columns_from_table_sql(connection, rows)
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
            key = (
                row["database_name"],
                row["schema_name"],
                _fold(row["table_name"]),
                row["column_name"],
            )
            collated = _COLLATED_VARCHAR_RE.fullmatch(row["data_type"])
            if collated is not None:
                collations[key] = collated.group(1).replace("''", "'")
            if key in collations:
                column["type"] = sqltypes.String(collation=collations[key])
            expression = generated.get(key)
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
                f"AND schema_name = :schema AND {_same_name('table_name', ':table')} "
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
        columns = self._constrained_columns(
            connection, tables, rows, kw.get("info_cache")
        )
        constraints = {
            table_name: {
                "name": row["constraint_name"],
                "constrained_columns": columns[table_name][0],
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
                (*tables[name], _fold(row["referenced_table"]))
                for name, constraints in rows.items()
                for row in constraints
            },
            kw.get("info_cache"),
        )
        columns = self._constrained_columns(
            connection, tables, rows, kw.get("info_cache")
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
            for row, constrained_columns in zip(table_rows, columns[table_name]):
                # REFERENCES keeps the names as written. DuckDB resolves them
                # case-insensitively, so report the referenced table's own
                # spelling, as for any other reflected name.
                referred_table, referred_columns = referenced.get(
                    (database_name, schema_name, _fold(row["referenced_table"])),
                    (row["referenced_table"], {}),
                )
                foreign_keys[table_name].append(
                    {
                        "name": row["constraint_name"],
                        "constrained_columns": constrained_columns,
                        "referred_schema": schema
                        if schema is not None
                        else referred_schemas.get(table_name),
                        "referred_table": referred_table,
                        "referred_columns": [
                            referred_columns.get(_fold(column), column)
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
        columns = self._constrained_columns(
            connection, tables, rows, kw.get("info_cache")
        )
        unique_constraints = {
            table_name: [
                {
                    "name": row["constraint_name"],
                    "column_names": column_names,
                    "comment": None,
                }
                for row, column_names in zip(table_rows, columns[table_name])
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
                    # 1.4 passes unknown keys on to CheckConstraint, which rejects them.
                    **({"comment": None} if SQLALCHEMY_2 else {}),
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
                (row["database_name"], row["schema_name"], _fold(row["table_name"]))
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
            key = (row["database_name"], row["schema_name"], _fold(row["table_name"]))
            _, columns = table_columns.get(key, (None, {}))
            column_names = [
                None if name is None else columns.get(_fold(name))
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
            f"WHERE {_same_name('schema_name', ':schema_name')}"
        )
        params = {"schema_name": schema_name}
        if database_name is not None:
            sql += f" AND {_same_name('database_name', ':database_name')}"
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
