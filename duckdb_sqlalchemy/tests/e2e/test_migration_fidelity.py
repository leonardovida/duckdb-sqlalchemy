"""Migrations and reflection keep what a table had, checked in the stored schema."""

from pathlib import Path
from typing import Any, List

import duckdb
import pytest
import sqlalchemy as sa
from packaging.version import Version
from sqlalchemy import (
    ARRAY,
    BLOB,
    Column,
    DateTime,
    Integer,
    MetaData,
    Numeric,
    String,
    Table,
    Text,
    text,
)

from duckdb_sqlalchemy.datatypes import Geometry, Struct, TimestampMs, TimestampS

from .conftest import EngineFactory

pytest.importorskip("alembic")

from alembic.autogenerate import compare_metadata  # noqa: E402
from alembic.migration import MigrationContext  # noqa: E402
from alembic.operations import Operations  # noqa: E402
from alembic.util import CommandError  # noqa: E402

DUCKDB_2 = Version(duckdb.__version__) >= Version("2.0.0")


def _run(connection: Any, *statements: str) -> None:
    for statement in statements:
        connection.exec_driver_sql(statement)
    connection.commit()


def _operations(connection: Any) -> Operations:
    return Operations(MigrationContext.configure(connection))


def _table_sql(connection: Any, name: str) -> str:
    return connection.exec_driver_sql(
        f"SELECT sql FROM duckdb_tables() WHERE table_name = '{name}'"
    ).scalar()


def _changes(connection: Any, *columns: Any, **options: Any) -> List[Any]:
    metadata = MetaData()
    Table("t", metadata, *columns)
    context = MigrationContext.configure(connection, opts=options)
    return compare_metadata(context, metadata)


@pytest.mark.parametrize("operation", ["alter", "add", "batch"])
def test_rebuilding_a_child_table_keeps_its_parent_usable(
    make_engine: EngineFactory, db_path: Path, operation: str
) -> None:
    engine = make_engine(db_path)
    with engine.connect() as connection:
        _run(
            connection,
            "CREATE TABLE parent (id INTEGER PRIMARY KEY)",
            "CREATE TABLE child (id INTEGER PRIMARY KEY, name VARCHAR, "
            "pid INTEGER REFERENCES parent (id))",
            "CREATE INDEX ix_child ON child (name)",
            "INSERT INTO parent VALUES (1), (2), (3)",
            "INSERT INTO child VALUES (1, 'a', 1)",
        )
        operations = _operations(connection)
        if operation == "alter":
            operations.alter_column("child", "name", nullable=False)
        elif operation == "add":
            operations.add_column(
                "child", Column("n", Integer, nullable=False, server_default="0")
            )
        else:
            with operations.batch_alter_table("child", recreate="always") as batch:
                batch.alter_column("name", new_column_name="label")
        connection.commit()
    engine.dispose()

    # A new connection to the file, without the dialect.
    with duckdb.connect(str(db_path)) as raw:
        raw.execute("DELETE FROM parent WHERE id = 2")
        with pytest.raises(duckdb.ConstraintException):
            raw.execute("DELETE FROM parent WHERE id = 1")
        with pytest.raises(duckdb.ConstraintException):
            raw.execute("UPDATE child SET pid = 9")
        assert raw.execute("SELECT id, pid FROM child").fetchall() == [(1, 1)]
        indexes = raw.execute("SELECT index_name FROM duckdb_indexes()").fetchall()
        assert indexes == [("ix_child",)]
        raw.execute("DROP TABLE child")
        raw.execute("DROP TABLE parent")


def test_renames_that_would_break_a_parent_are_refused(
    make_engine: EngineFactory,
) -> None:
    engine = make_engine("duckdb://")
    with engine.connect() as connection:
        _run(
            connection,
            "CREATE TABLE p (id INTEGER PRIMARY KEY)",
            "CREATE TABLE c (pid INTEGER REFERENCES p (id))",
            "CREATE TABLE plain (id INTEGER)",
            "CREATE TABLE node (id INTEGER PRIMARY KEY, up INTEGER REFERENCES node (id))",
        )
        operations = _operations(connection)
        with pytest.raises(CommandError, match="would break the tables"):
            operations.rename_table("c", "c2")
        with pytest.raises(CommandError, match="references itself"):
            with operations.batch_alter_table("node", recreate="always") as batch:
                batch.add_column(Column("n", Integer))
        operations.rename_table("plain", "plain2")
        assert sa.inspect(connection).has_table("plain2")
        assert sa.inspect(connection).has_table("node")


def test_rebuild_keeps_untouched_columns(make_engine: EngineFactory) -> None:
    engine = make_engine("duckdb://")
    with engine.connect() as connection:
        _run(
            connection,
            "CREATE TABLE t (id INTEGER PRIMARY KEY, s VARCHAR, "
            "email VARCHAR COLLATE nocase UNIQUE, "
            "j JSON DEFAULT '{\"a\":1}', sec TIMESTAMP_S, ms TIMESTAMP_MS, "
            "u VARCHAR CHECK (regexp_matches(u, '^(?:a|b)$')))",
            "CREATE INDEX i ON t (s)",
            "INSERT INTO t (id, s, email, u) VALUES (1, 'x', 'Leo', 'a')",
        )
        _operations(connection).alter_column("t", "s", nullable=False)
        sql = _table_sql(connection, "t")
        # DuckDB 2.1 writes VARCHAR('nocase'), earlier versions COLLATE nocase.
        email = sa.inspect(connection).get_columns("t")[2]
        assert (email["name"], email["type"].collation) == ("email", "nocase")
        assert "sec TIMESTAMP_S" in sql and "ms TIMESTAMP_MS" in sql
        assert '{"a":1}' in sql and "^(?:a|b)$" in sql
        query = text("SELECT count(*) FROM t WHERE email = 'leo'")
        assert connection.scalar(query) == 1


def test_rename_on_an_indexed_table_updates_expressions(
    make_engine: EngineFactory,
) -> None:
    engine = make_engine("duckdb://")
    # Earlier versions cannot use a STRUCT field in a CHECK.
    field = "s.a" if DUCKDB_2 else "1"
    with engine.connect() as connection:
        _run(
            connection,
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, s STRUCT(a INTEGER), "
            "g INTEGER GENERATED ALWAYS AS (a + 1), "
            f"CHECK (a > 0 AND {field} > 0 AND length('a') > 0))",
            "CREATE INDEX i ON t ((a * 2))",
            "INSERT INTO t VALUES (1, 5, {'a': 1})",
        )
        _operations(connection).alter_column("t", "A", new_column_name="b c")
        connection.commit()
        row = connection.exec_driver_sql('SELECT "b c", s.a, g FROM t').one()
        assert tuple(row) == (5, 1, 6)
        with pytest.raises(sa.exc.IntegrityError):
            connection.exec_driver_sql("INSERT INTO t VALUES (2, -5, {'a': 1})")
        connection.rollback()
        if DUCKDB_2:
            with pytest.raises(sa.exc.IntegrityError):
                connection.exec_driver_sql("INSERT INTO t VALUES (2, 5, {'a': -1})")


@pytest.mark.parametrize(
    "name", ["is", "and", "integer", "date", "zone", "between", "year", "value", "abs"]
)
def test_rename_of_a_column_named_like_a_keyword(
    make_engine: EngineFactory, name: str
) -> None:
    engine = make_engine("duckdb://")
    with engine.connect() as connection:
        _run(
            connection,
            f'CREATE TABLE t (x VARCHAR, "{name}" INTEGER, '
            f'g INTEGER GENERATED ALWAYS AS ("{name}" + CAST(x AS INTEGER)), '
            f'CHECK ("{name}" > 0 AND x IS NOT NULL AND CAST(x AS INTEGER) < 9 '
            "AND CAST(x AS DATE) IS DISTINCT FROM DATE '2024-01-01' "
            "AND CAST(x AS TIMESTAMP WITH TIME ZONE) IS NULL "
            f"AND (x > '0' AND abs(\"{name}\") BETWEEN 1 AND 99)))".replace(
                "CAST(x AS DATE)", "TRY_CAST(x AS DATE)"
            ).replace("CAST(x AS TIMESTAMP", "TRY_CAST(x AS TIMESTAMP"),
            "CREATE INDEX i ON t (x)",
            "INSERT INTO t VALUES ('5', 2)",
        )
        _operations(connection).alter_column("t", name, new_column_name="flag")
        connection.commit()
        assert tuple(connection.exec_driver_sql("SELECT * FROM t").one()) == ("5", 2, 7)
        with pytest.raises(sa.exc.IntegrityError):
            connection.exec_driver_sql("INSERT INTO t VALUES ('5', -2)")


def test_rename_in_hand_written_expressions() -> None:
    from duckdb_sqlalchemy.alembic_impl import _rename_columns_in_sql

    renames = {"day": "d", "value": "v w", "date": "x"}
    for before, after in {
        "value > 0 AND s.value = 1": '"v w" > 0 AND s.value = 1',
        "now() - INTERVAL 3 day < date": 'now() - INTERVAL 3 day < "x"',
        "date > date '2024-01-01'": "\"x\" > date '2024-01-01'",
        "a1 = value::date": 'a1 = "v w"::date',
        "struct_pack(value := day)": 'struct_pack(value := "d")',
        "value COLLATE day <> 'a'": "\"v w\" COLLATE day <> 'a'",
        "cast(date AS date) = lower('date')": "cast(\"x\" AS date) = lower('date')",
        "(cast(day as decimal(3, 1)) + day)": '(cast("d" as decimal(3, 1)) + "d")',
    }.items():
        assert _rename_columns_in_sql(before, renames) == after


def test_exists_flags_on_an_indexed_table(make_engine: EngineFactory) -> None:
    engine = make_engine("duckdb://")
    with engine.connect() as connection:
        _run(
            connection,
            "CREATE TABLE t (id INTEGER, b VARCHAR)",
            "CREATE INDEX i ON t (b)",
        )
        operations = _operations(connection)
        impl = operations.impl
        impl.drop_column("t", Column("zz", Integer), if_exists=True)
        impl.add_column("t", Column("B", String, nullable=False), if_not_exists=True)
        assert _table_sql(connection, "t") == "CREATE TABLE t(id INTEGER, b VARCHAR);"
        with pytest.raises(sa.exc.DBAPIError, match="zz"):
            impl.drop_column("t", Column("zz", Integer))


def test_reflected_sql_with_colons_survives_a_round_trip(
    make_engine: EngineFactory,
) -> None:
    engine = make_engine("duckdb://")
    with engine.connect() as connection:
        _run(
            connection,
            "CREATE TABLE t (j JSON DEFAULT '{\"a\":1}', "
            "u VARCHAR CHECK (regexp_matches(u, '^(?:a|b)\\:x\\:$')), "
            "n INTEGER GENERATED ALWAYS AS (length(u || ':zz')))",
            "CREATE INDEX i ON t ((u || ':ix'))",
        )
        before = _table_sql(connection, "t")
        table = Table("t", MetaData(), autoload_with=connection)
        table.drop(connection)
        table.create(connection)
        assert _table_sql(connection, "t") == before
        default = sa.inspect(connection).get_columns("t")[0]["default"]
        assert default == "'{\"a\":1}'"
        if sa.__version__.startswith("1."):
            return  # expression indexes need SQLAlchemy 2
        expression = connection.exec_driver_sql(
            "SELECT expressions FROM duckdb_indexes()"
        ).scalar()
        assert ":ix" in expression


def test_reflecting_keeps_sql_written_in_the_table(make_engine: EngineFactory) -> None:
    engine = make_engine("duckdb://")
    with engine.connect() as connection:
        _run(connection, "CREATE TABLE t (id INTEGER, j VARCHAR)")
        written = text(r"'\:mine'")
        table = Table(
            "t",
            MetaData(),
            Column("j", String, server_default=written),
            autoload_with=connection,
        )
        assert table.c.j.server_default.arg is written
        assert written.text == r"'\:mine'"


def test_scalar_and_array_changes_are_detected(make_engine: EngineFactory) -> None:
    engine = make_engine("duckdb://")
    with engine.connect() as connection:
        _run(
            connection,
            "CREATE TABLE t (a VARCHAR, b VARCHAR[], c INTEGER[], d DECIMAL(18, 3))",
        )
        same = [
            Column("a", String),
            Column("b", ARRAY(Text)),
            Column("c", ARRAY(Integer)),
            Column("d", Numeric),
        ]
        assert _changes(connection, *same) == []
        changed = [
            Column("a", ARRAY(String)),
            Column("b", String),
            Column("c", ARRAY(Integer, dimensions=2)),
            Column("d", Numeric(18)),
        ]
        operations = [change[0][0] for change in _changes(connection, *changed)]
        assert operations == ["modify_type"] * 4


def test_unchanged_model_has_no_changes(make_engine: EngineFactory) -> None:
    engine = make_engine("duckdb://")

    def columns() -> List[Any]:
        return [
            Column("a", BLOB),
            Column("b", sa.VARBINARY),
            Column("c", ARRAY(BLOB)),
            Column("d", sa.DATETIME),
            Column("e", sa.CHAR(4)),
            Column("f", TimestampS),
            Column("g", TimestampMs),
            Column("h", DateTime, server_default=text("now()::timestamp")),
            Column("i", sa.JSON, server_default=text("'{\"a\"\\:1}'::json")),
            Column("j", sa.REAL, server_default=text("1::real")),
            Column(
                "k", DateTime(timezone=True), server_default=text("now()::timestamptz")
            ),
        ]

    with engine.connect() as connection:
        Table("t", MetaData(), *columns()).create(connection)
        assert _changes(connection, *columns(), compare_server_default=True) == []


@pytest.mark.parametrize(
    "type_, default, changed",
    [
        (ARRAY(Integer), "[1, 2]", "[2, 1]"),
        (sa.Date, "DATE '2026-01-01'", "DATE '2026-01-02'"),
        (sa.Interval, "INTERVAL 1 DAY", "INTERVAL 2 DAY"),
        (Integer, "CASE WHEN true THEN 1 ELSE 2 END", "CASE WHEN true THEN 2 END"),
        (Struct({"a": Integer}), "{'a': 1}", "{'a': 2}"),
        (String, "'main.a' || 'b'", "'a' || 'b'"),
        (Integer, "1 + 2 * 3", "(1 + 2) * 3"),
    ],
    ids=str,
)
def test_expression_defaults_compare_by_meaning(
    type_: Any, default: str, changed: str, make_engine: EngineFactory
) -> None:
    def column(expression: str) -> Any:
        return Column("a", type_, server_default=text(expression))

    with make_engine("duckdb://").connect() as connection:
        Table("t", MetaData(), column(default)).create(connection)
        same = _changes(connection, column(default), compare_server_default=True)
        assert same == []
        different = _changes(connection, column(changed), compare_server_default=True)
        assert [change[0][0] for change in different] == ["modify_default"]
        # Text DuckDB cannot parse is a change and leaves the transaction usable.
        broken = _changes(connection, column("1 +"), compare_server_default=True)
        assert [change[0][0] for change in broken] == ["modify_default"]


def test_defaults_compare_quoted_function_names(make_engine: EngineFactory) -> None:
    def column(expression: str) -> Any:
        return Column("a", Integer, server_default=text(expression))

    with make_engine("duckdb://").connect() as connection:
        connection.execute(text('CREATE MACRO "main.a b"() AS 1'))
        connection.execute(text('CREATE MACRO "a b"() AS 2'))
        Table("t", MetaData(), column('"main.a b"()')).create(connection)
        same = _changes(connection, column('"main.a b"()'), compare_server_default=True)
        assert same == []
        changed = _changes(connection, column('"a b"()'), compare_server_default=True)
        assert [change[0][0] for change in changed] == ["modify_default"]


def test_collated_columns_create_again(make_engine: EngineFactory) -> None:
    engine = make_engine("duckdb://")
    with engine.connect() as connection:
        _run(
            connection,
            "CREATE TABLE t (a VARCHAR COLLATE nocase, "
            "b VARCHAR COLLATE nocase.noaccent DEFAULT 'x' NOT NULL, c VARCHAR)",
        )
        nested = DUCKDB_2
        if nested:
            _run(
                connection,
                "CREATE TABLE n (a VARCHAR('nocase')[], s STRUCT(f VARCHAR('nocase')))",
            )
        metadata = MetaData()
        metadata.reflect(connection)
        before = _table_sql(connection, "t")
        metadata.drop_all(connection)
        # COLLATE does not fit inside a nested type, so those lose the collation.
        metadata.create_all(connection)
        assert _table_sql(connection, "t") == before
        assert sa.inspect(connection).has_table("n") is nested


@pytest.mark.skipif(not DUCKDB_2, reason="GEOMETRY is part of DuckDB 2.0")
def test_geometry_crs_reflects(make_engine: EngineFactory) -> None:
    engine = make_engine("duckdb://")
    with engine.connect() as connection:
        try:
            _run(connection, "CREATE TABLE t (g GEOMETRY('OGC:CRS84'), p GEOMETRY)")
        except sa.exc.DBAPIError as error:
            pytest.skip(str(error.orig))
        metadata = MetaData()
        metadata.reflect(connection)
        geometry = metadata.tables["t"].c.g.type
        assert isinstance(geometry, Geometry) and geometry.crs == "OGC:CRS84"
        before = _table_sql(connection, "t")
        metadata.drop_all(connection)
        metadata.create_all(connection)
        assert _table_sql(connection, "t") == before


def test_table_with_every_constraint_reflects(make_engine: EngineFactory) -> None:
    engine = make_engine("duckdb://")
    with engine.connect() as connection:
        _run(
            connection,
            "CREATE TABLE p (id INTEGER PRIMARY KEY)",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, u INTEGER UNIQUE, "
            "c INTEGER CHECK (c > 0), f INTEGER REFERENCES p (id))",
        )
        table = Table("t", MetaData(), autoload_with=connection)
        kinds = sorted(type(item).__name__ for item in table.constraints)
    assert kinds == [
        "CheckConstraint",
        "ForeignKeyConstraint",
        "PrimaryKeyConstraint",
        "UniqueConstraint",
    ]


def test_domains_are_empty(make_engine: EngineFactory) -> None:
    engine = make_engine("duckdb://")
    with engine.connect() as connection:
        assert sa.inspect(connection).get_domains() == []
        assert connection.scalar(text("SELECT 1")) == 1


@pytest.mark.parametrize("schema", ["information_schema", "system.information_schema"])
def test_named_system_views_reflect(make_engine: EngineFactory, schema: str) -> None:
    engine = make_engine("duckdb://")
    inspector = sa.inspect(engine)
    assert inspector.has_table("tables", schema=schema)
    names = [column["name"] for column in inspector.get_columns("tables", schema)]
    assert "table_name" in names
    table = Table("tables", MetaData(), schema=schema, autoload_with=engine)
    assert table.c.keys() == names
    with engine.connect() as connection:
        connection.exec_driver_sql("CREATE TABLE mine (i INTEGER)")
        assert connection.scalars(sa.select(table.c.table_name)).all() == ["mine"]
    # Listings still hide system views, as do lookups without a schema.
    assert inspector.get_view_names(schema=schema) == []
    with pytest.raises(sa.exc.NoSuchTableError):
        inspector.get_columns("tables")
