"""Reflected tables recreate the same schema and hold the same data."""

from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pytest
from packaging.version import Version
from sqlalchemy import Column, Integer, MetaData, Table, event, inspect, select, text
from sqlalchemy.engine.reflection import ObjectScope
from sqlalchemy.exc import NoSuchTableError

from duckdb_sqlalchemy.datatypes import TimestampTzNs

from .conftest import EngineFactory

SOURCE_DDL = """
CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');
CREATE TABLE parent (id INTEGER PRIMARY KEY, code VARCHAR UNIQUE);
CREATE TABLE source (
    id BIGINT PRIMARY KEY,
    parent_id INTEGER REFERENCES parent (id),
    tiny TINYINT, small SMALLINT, huge HUGEINT, ubig UBIGINT, utiny UTINYINT,
    flag BOOLEAN NOT NULL DEFAULT false,
    ratio REAL, score DOUBLE, amount DECIMAL(18, 4), wide DECIMAL(38, 10),
    label VARCHAR DEFAULT 'none', payload BLOB, uid UUID, doc JSON,
    day DATE, at_time TIME, at_ts TIMESTAMP, at_tz TIMESTAMPTZ, span INTERVAL,
    feeling mood,
    tags VARCHAR[], matrix INTEGER[][], fixed DOUBLE[3],
    profile STRUCT(city VARCHAR, "zip code" INTEGER, geo STRUCT(lat DOUBLE, lon DOUBLE)),
    attrs MAP(VARCHAR, INTEGER[]),
    choice UNION(num INTEGER, str VARCHAR),
    CHECK (score >= 0)
);
COMMENT ON TABLE source IS 'every type';
COMMENT ON COLUMN source.label IS 'display label';
CREATE INDEX ix_source_day ON source (day);
INSERT INTO parent VALUES (1, 'a');
INSERT INTO source VALUES (
    1, 1, -128, 32767, 170141183460469231731687303715884105727,
    18446744073709551615, 255, true, 1.5, 2.25, 12345678901234.5678,
    1234567890123456789012345678.0123456789, 'ten', '\\x00\\xff'::BLOB,
    '00000000-0000-0000-0000-000000000001', '{"a": [1, null]}',
    DATE '2026-01-31', TIME '23:59:59.999999', TIMESTAMP '2026-01-31 01:02:03.456789',
    TIMESTAMPTZ '2026-01-31 01:02:03+00', INTERVAL 1 YEAR + INTERVAL 2 DAYS,
    'happy', ['x', NULL], [[1, 2], [3]], [1.0, 2.0, 3.0],
    {'city': 'Rome', 'zip code': 100, 'geo': {'lat': 41.9, 'lon': 12.5}},
    MAP {'k': [1, 2]}, union_value(str := 'text'),
);
INSERT INTO source (id, score) VALUES (2, 0);
"""


def _signature(conn, table: str) -> list:
    return conn.execute(
        text(
            "SELECT column_name, data_type, is_nullable FROM duckdb_columns() "
            "WHERE table_name = :t ORDER BY column_index"
        ),
        {"t": table},
    ).all()


def test_reflect_clone_and_copy_every_supported_type(
    make_engine: EngineFactory,
) -> None:
    engine = make_engine("duckdb:///:memory:")
    with engine.begin() as conn:
        conn.exec_driver_sql(SOURCE_DDL)

    reflected = MetaData()
    source = Table("source", reflected, autoload_with=engine)
    assert source.comment == "every type"
    assert source.c.label.comment == "display label"
    clone = source.to_metadata(reflected, name="clone")
    for index in clone.indexes:  # index names are schema-wide
        index.name = f"{index.name}_clone"
    clone.create(engine)

    with engine.begin() as conn:
        conn.execute(clone.insert().from_select(list(source.c.keys()), source.select()))
        assert _signature(conn, "clone") == _signature(conn, "source")
        for left, right in (("source", "clone"), ("clone", "source")):
            assert (
                conn.execute(
                    text(f"SELECT count(*) FROM (FROM {left} EXCEPT ALL FROM {right})")
                ).scalar_one()
                == 0
            )
        # Python values survive a reflected-type round trip unchanged.
        original = conn.execute(source.select().order_by(source.c.id)).all()
        copied = conn.execute(clone.select().order_by(clone.c.id)).all()
        assert copied == original

    def strip(value: dict) -> dict:
        return {key: item for key, item in value.items() if key != "name"}

    inspector = inspect(engine)
    for getter in ("get_pk_constraint", "get_foreign_keys", "get_check_constraints"):
        source_value = getattr(inspector, getter)("source")
        clone_value = getattr(inspector, getter)("clone")
        if isinstance(source_value, list):
            assert [strip(v) for v in clone_value] == [strip(v) for v in source_value]
        else:
            assert strip(clone_value) == strip(source_value)
    assert [i["column_names"] for i in inspector.get_indexes("clone")] == [["day"]]


@pytest.mark.skipif(
    Version(duckdb.__version__) < Version("2.0.0.dev0"),
    reason="TIMESTAMPTZ_NS arrived in DuckDB 2.0",
)
def test_timestamptz_ns_reflects_and_recreates_with_nanoseconds(
    make_engine: EngineFactory, db_path: Path
) -> None:
    engine = make_engine(db_path)
    metadata = MetaData()
    events = Table(
        "events",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("happened_at", TimestampTzNs),
    )
    metadata.create_all(engine)
    moment = datetime(2026, 12, 4, 10, 30, 15, 123456, tzinfo=timezone.utc)
    with engine.begin() as conn:
        conn.execute(events.insert(), [{"id": 1, "happened_at": moment}])
        conn.exec_driver_sql(
            "INSERT INTO events VALUES "
            "(2, '2026-12-04 10:30:15.123456789+00'::TIMESTAMPTZ_NS)"
        )
        assert (
            conn.execute(
                select(events.c.happened_at).where(events.c.id == 1)
            ).scalar_one()
            == moment
        )

    reflected = MetaData()
    source = Table("events", reflected, autoload_with=engine)
    assert isinstance(source.c.happened_at.type, TimestampTzNs)
    assert source.c.happened_at.type.timezone is True
    clone = source.to_metadata(reflected, name="events_clone")
    clone.create(engine)
    with engine.begin() as conn:
        conn.execute(clone.insert().from_select(["id", "happened_at"], source.select()))
        assert _signature(conn, "events_clone") == _signature(conn, "events")
        # The clone keeps the nanoseconds a TIMESTAMPTZ column would drop.
        assert (
            conn.exec_driver_sql(
                "SELECT epoch_ns(happened_at) % 1000 FROM events_clone WHERE id = 2"
            ).scalar_one()
            == 789
        )


@pytest.mark.parametrize(
    ("schema", "temporary", "expected"),
    [
        (None, False, "local"),
        (None, True, "temp"),
        ("main", True, "local"),
        ('"other.schema"', True, "schema"),
        ('"other catalog"."other.schema"', True, "attached"),
    ],
)
def test_multi_metadata_stays_with_the_selected_relation(
    db_path: Path,
    make_engine: EngineFactory,
    schema: str | None,
    temporary: bool,
    expected: str,
) -> None:
    engine = make_engine(db_path, isolation_level="AUTOCOMMIT")
    with engine.connect() as conn:
        conn.exec_driver_sql("ATTACH ':memory:' AS \"other catalog\"")
        conn.exec_driver_sql('CREATE SCHEMA "other.schema"')
        conn.exec_driver_sql('CREATE SCHEMA "other catalog"."other.schema"')
        locations = [
            ("main", "local", ""),
            ('"other.schema"', "schema", ""),
            ('"other catalog"."other.schema"', "attached", ""),
        ]
        if temporary:
            locations.append(("temp.main", "temp", "TEMP"))
        for namespace, label, modifier in locations:
            target = f'{namespace}."Shared Table"'
            conn.exec_driver_sql(
                f"CREATE {modifier} TABLE {target} ("
                f"{label}_id INTEGER PRIMARY KEY, {label}_value VARCHAR UNIQUE, "
                f'payload STRUCT("field name" INTEGER[]), CHECK ({label}_id > 0))'
            )
            # Create in reverse name order to exercise reflection ordering.
            conn.exec_driver_sql(f"CREATE INDEX {label}_z ON {target} ({label}_id)")
            conn.exec_driver_sql(f"CREATE INDEX {label}_a ON {target} ({label}_value)")
            conn.exec_driver_sql(
                f"INSERT INTO {target} VALUES (1, '{label}', "
                "{'field name': [1, NULL]})"
            )

        requested = "SHARED TABLE"
        inspector = inspect(conn)
        options = dict(
            schema=schema,
            filter_names=[requested, "missing"],
            scope=ObjectScope.ANY,
        )
        key = (schema, requested)
        columns = inspector.get_multi_columns(**options)
        assert list(columns) == [key]
        assert [column["name"] for column in columns[key]] == [
            f"{expected}_id",
            f"{expected}_value",
            "payload",
        ]
        primary_keys = inspector.get_multi_pk_constraint(**options)
        assert list(primary_keys) == [key]
        assert primary_keys[key]["constrained_columns"] == [f"{expected}_id"]
        unique = inspector.get_multi_unique_constraints(**options)
        assert list(unique) == [key]
        assert [item["column_names"] for item in unique[key]] == [[f"{expected}_value"]]
        checks = inspector.get_multi_check_constraints(**options)
        assert list(checks) == [key]
        assert len(checks[key]) == 1
        assert f"{expected}_id" in checks[key][0]["sqltext"]
        indexes = inspector.get_multi_indexes(**options)
        assert list(indexes) == [key]
        assert [index["name"] for index in indexes[key]] == [
            f"{expected}_a",
            f"{expected}_z",
        ]
        assert [index["column_names"] for index in indexes[key]] == [
            [f"{expected}_value"],
            [f"{expected}_id"],
        ]
        # DuckDB also searches temp.main for a main-qualified SQL name. Use
        # the catalog explicitly when reading the persistent main table.
        read_schema = f'"{db_path.stem}".main' if schema == "main" else schema
        reflected = Table(requested, MetaData(), schema=read_schema, autoload_with=conn)
        assert conn.execute(select(reflected)).all() == [
            (1, expected, {"field name": [1, None]})
        ]
        for getter in (
            inspector.get_multi_columns,
            inspector.get_multi_pk_constraint,
            inspector.get_multi_unique_constraints,
            inspector.get_multi_check_constraints,
            inspector.get_multi_indexes,
        ):
            assert getter(schema=schema, filter_names=[], scope=ObjectScope.ANY) == {}


def test_multi_foreign_keys_stay_with_the_selected_schema(
    db_path: Path, make_engine: EngineFactory
) -> None:
    engine = make_engine(db_path, isolation_level="AUTOCOMMIT")
    with engine.connect() as conn:
        conn.exec_driver_sql('CREATE SCHEMA "other schema"')
        for namespace, column in (("main", "local_id"), ('"other schema"', "other_id")):
            conn.exec_driver_sql(
                f"CREATE TABLE {namespace}.parent (id INTEGER PRIMARY KEY)"
            )
            conn.exec_driver_sql(
                f'CREATE TABLE {namespace}."Child Table" '
                f"({column} INTEGER REFERENCES {namespace}.parent(id))"
            )
        inspector = inspect(conn)
        for namespace, column in (("main", "local_id"), ('"other schema"', "other_id")):
            options = dict(schema=namespace, filter_names=["CHILD TABLE", "missing"])
            result = inspector.get_multi_foreign_keys(**options)
            assert list(result) == [(namespace, "CHILD TABLE")]
            foreign_key = result[(namespace, "CHILD TABLE")][0]
            assert foreign_key["constrained_columns"] == [column]
            assert foreign_key["referred_table"] == "parent"
            assert foreign_key["referred_columns"] == ["id"]
            assert (
                inspector.get_multi_foreign_keys(schema=namespace, filter_names=[])
                == {}
            )


def test_reflecting_a_schema_resolves_its_relations_once(
    make_engine: EngineFactory, db_path: Path
) -> None:
    """Each kind of metadata asks which relations exist; one query answers all."""
    engine = make_engine(db_path)
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE parent (id INTEGER PRIMARY KEY, name TEXT)"))
        conn.execute(
            text(
                "CREATE TABLE child (id INTEGER PRIMARY KEY, "
                "parent_id INTEGER REFERENCES parent (id), qty INTEGER CHECK (qty > 0))"
            )
        )
        conn.execute(text("CREATE INDEX child_qty ON child (qty)"))

    statements = []
    event.listen(
        engine,
        "before_cursor_execute",
        lambda conn, cursor, statement, *args: statements.append(statement),
    )
    metadata = MetaData()
    metadata.reflect(engine)

    assert set(metadata.tables) == {"parent", "child"}
    child = metadata.tables["child"]
    assert [fk.column.table.name for fk in child.foreign_keys] == ["parent"]
    assert [index.name for index in child.indexes] == ["child_qty"]
    assert len(child.constraints) == 3  # primary key, foreign key, check
    relation_lookups = [s for s in statements if "relation_kind" in s]
    name_resolutions = [s for s in statements if "current_schemas(false)" in s]
    # One listing of the schema's tables, and one lookup of the tables to reflect.
    assert len(relation_lookups) <= 2
    assert len(name_resolutions) <= 2
    assert sum("duckdb_columns()" in s for s in statements) == 1


def test_reflecting_a_table_reads_its_constraints_once(
    make_engine: EngineFactory, db_path: Path
) -> None:
    """Primary key, foreign keys, unique and check constraints share one query."""
    engine = make_engine(db_path)
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE parent (id INTEGER PRIMARY KEY)"))
        conn.execute(
            text(
                "CREATE TABLE child (id INTEGER PRIMARY KEY, "
                "parent_id INTEGER REFERENCES parent (id), code VARCHAR UNIQUE, "
                "qty INTEGER CHECK (qty > 0))"
            )
        )

    statements = []
    event.listen(
        engine,
        "before_cursor_execute",
        lambda conn, cursor, statement, *args: statements.append(statement),
    )
    child = Table("child", MetaData(), autoload_with=engine, resolve_fks=False)

    assert list(child.primary_key.columns.keys()) == ["id"]
    assert [fk.target_fullname for fk in child.foreign_keys] == ["parent.id"]
    assert sorted(type(c).__name__ for c in child.constraints) == [
        "CheckConstraint",
        "ForeignKeyConstraint",
        "PrimaryKeyConstraint",
        "UniqueConstraint",
    ]
    assert len([s for s in statements if "duckdb_constraints()" in s]) == 1

    # The single-table methods of one Inspector also share the rows.
    inspector = inspect(engine)
    statements.clear()
    assert inspector.get_pk_constraint("child")["constrained_columns"] == ["id"]
    assert [u["column_names"] for u in inspector.get_unique_constraints("child")] == [
        ["code"]
    ]
    assert [c["sqltext"] for c in inspector.get_check_constraints("child")] == [
        "qty > 0"
    ]
    assert [f["referred_table"] for f in inspector.get_foreign_keys("child")] == [
        "parent"
    ]
    assert len([s for s in statements if "duckdb_constraints()" in s]) == 1


def test_a_new_inspector_sees_tables_created_after_the_previous_one(
    make_engine: EngineFactory, db_path: Path
) -> None:
    engine = make_engine(db_path)
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE first (id INTEGER PRIMARY KEY)"))
        assert set(inspect(conn).get_multi_pk_constraint()) == {(None, "first")}
        conn.execute(text("CREATE TABLE second (id INTEGER PRIMARY KEY)"))
        inspector = inspect(conn)
        assert set(inspector.get_multi_pk_constraint()) == {
            (None, "first"),
            (None, "second"),
        }
        assert set(inspector.get_multi_columns()) == {(None, "first"), (None, "second")}


def test_a_table_created_after_a_failed_lookup_reflects_on_the_same_inspector(
    make_engine: EngineFactory, db_path: Path
) -> None:
    engine = make_engine(db_path)
    with engine.begin() as conn:
        inspector = inspect(conn)
        with pytest.raises(NoSuchTableError):
            inspector.get_pk_constraint("late")
        conn.execute(
            text("CREATE TABLE late (id INTEGER PRIMARY KEY, n INTEGER UNIQUE)")
        )
        assert inspector.get_pk_constraint("late")["constrained_columns"] == ["id"]
        assert [
            constraint["column_names"]
            for constraint in inspector.get_unique_constraints("late")
        ] == [["n"]]


def test_column_spellings_follow_catalog_and_schema_and_clear_with_inspector(
    make_engine: EngineFactory, db_path: Path
) -> None:
    with make_engine(db_path).begin() as conn:
        conn.exec_driver_sql("CREATE SCHEMA other")
        inspector = inspect(conn)
        for namespace, parent, key, value in (
            ("main", "Parent", "ID", "Label"),
            ("other", "PARENT", "Id", "LABEL"),
        ):
            conn.exec_driver_sql(
                f"CREATE TABLE {namespace}.{parent} ({key} INT PRIMARY KEY)"
            )
            conn.exec_driver_sql(
                f"CREATE TABLE {namespace}.child (pid INT REFERENCES {namespace}.parent(id), {value} INT)"
            )
            conn.exec_driver_sql(f"CREATE INDEX ix ON {namespace}.child(label)")
            requested = ["parent", "CHILD"]
            columns = inspector.get_multi_columns(
                schema=namespace, filter_names=requested
            )
            assert columns[(namespace, "parent")][0]["name"] == key
            (fk,) = inspector.get_foreign_keys("child", schema=namespace)
            assert fk["referred_table"] == parent
            assert fk["referred_columns"] == [key]
            assert inspector.get_indexes("child", schema=namespace)[0][
                "column_names"
            ] == [value]

        conn.exec_driver_sql("DROP TABLE main.child")
        conn.exec_driver_sql("CREATE TABLE main.child (lAbel INT)")
        conn.exec_driver_sql("CREATE INDEX ix2 ON main.child(label)")
        inspector.clear_cache()
        assert inspector.get_indexes("child", schema="main")[0]["column_names"] == [
            "lAbel"
        ]
