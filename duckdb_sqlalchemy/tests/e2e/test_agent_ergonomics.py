"""First-use paths: file URLs, PostgreSQL-shaped models, hints and diagnostics."""

import json
import os
import subprocess
import sys
import threading
from pathlib import Path
from typing import Any, List

import duckdb
import pytest
from sqlalchemy import (
    Column,
    ForeignKey,
    ForeignKeyConstraint,
    Integer,
    MetaData,
    String,
    Table,
    delete,
    insert,
    inspect,
    select,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.exc import ArgumentError, DBAPIError

from ... import URL, create_engine_from_paths
from .conftest import EngineFactory

needs_notes = pytest.mark.skipif(
    sys.version_info < (3, 11), reason="exception notes need Python 3.11"
)


def hints(exc: DBAPIError) -> str:
    return "\n".join(getattr(exc.orig, "__notes__", []))


@pytest.fixture
def ducks_file(db_path: Path) -> Path:
    with duckdb.connect(str(db_path)) as conn:
        conn.execute("CREATE TABLE ducks AS SELECT 1 AS id")
    return db_path


@pytest.mark.parametrize("value", ["true", "1", "True"])
def test_url_read_only_reads_but_rejects_writes(
    ducks_file: Path, make_engine: EngineFactory, value: str
) -> None:
    engine = make_engine(f"duckdb:///{ducks_file.as_posix()}?read_only={value}")
    with engine.connect() as conn:
        assert conn.execute(text("SELECT id FROM ducks")).scalar_one() == 1
        with pytest.raises(DBAPIError, match="read-only"):
            conn.execute(text("INSERT INTO ducks VALUES (2)"))


def test_url_read_only_does_not_create_a_missing_file(
    db_path: Path, make_engine: EngineFactory
) -> None:
    with pytest.raises(DBAPIError):
        make_engine(f"duckdb:///{db_path.as_posix()}?read_only=true").connect()
    assert not db_path.exists()


def test_read_only_false_and_connect_args_precedence(
    ducks_file: Path, make_engine: EngineFactory
) -> None:
    url = f"duckdb:///{ducks_file.as_posix()}"
    writer = make_engine(f"{url}?read_only=false")
    with writer.begin() as conn:
        conn.execute(text("INSERT INTO ducks VALUES (2)"))
    writer.dispose()
    duckdb_args = {"read_only": True}
    with pytest.raises(ArgumentError, match="read_only must be true or false"):
        make_engine(f"{url}?read_only=maybe").connect()
    engine = make_engine(f"{url}?read_only=false", connect_args=duckdb_args)
    with engine.connect() as conn:
        with pytest.raises(DBAPIError, match="read-only"):
            conn.execute(text("INSERT INTO ducks VALUES (3)"))


def test_path_objects_build_urls_and_engines(
    ducks_file: Path, make_engine: EngineFactory
) -> None:
    reader = make_engine(URL(database=ducks_file, read_only=True))
    with reader.connect() as conn:
        assert conn.execute(text("SELECT id FROM ducks")).scalar_one() == 1
    reader.dispose()
    engine = create_engine_from_paths([ducks_file])
    try:
        with engine.connect() as conn:
            assert conn.execute(text("SELECT id FROM ducks")).scalar_one() == 1
    finally:
        engine.dispose()


def test_schema_whose_name_starts_with_pg_is_reflected(
    db_path: Path, make_engine: EngineFactory
) -> None:
    engine = make_engine(db_path)
    with engine.begin() as conn:
        conn.execute(text("CREATE SCHEMA pg_raw"))
        conn.execute(text("CREATE TABLE pg_raw.ducks (id INTEGER PRIMARY KEY)"))
        conn.execute(text("CREATE VIEW pg_raw.v AS SELECT 1 AS n"))
    inspector = inspect(engine)
    schemas = inspector.get_schema_names()
    assert any(name.endswith("pg_raw") for name in schemas)
    assert not any("pg_catalog" in name for name in schemas)
    assert inspector.get_table_names(schema="pg_raw") == ["ducks"]
    assert inspector.get_view_names(schema="pg_raw") == ["v"]
    ducks = Table("ducks", MetaData(), schema="pg_raw", autoload_with=engine)
    assert [column.name for column in ducks.primary_key] == ["id"]


def test_postgresql_jsonb_column_round_trips(
    db_path: Path, make_engine: EngineFactory
) -> None:
    engine = make_engine(db_path)
    events = Table(
        "events",
        MetaData(),
        Column("id", Integer, primary_key=True),
        Column("body", JSONB),
    )
    events.create(engine)
    with engine.begin() as conn:
        conn.execute(insert(events), {"body": {"kind": "quack", "n": [1, 2]}})
        row = conn.execute(select(events.c.body, events.c.body["kind"].astext)).one()
    assert row == ({"kind": "quack", "n": [1, 2]}, "quack")
    assert str(inspect(engine).get_columns("events")[1]["type"]) == "JSON"


def test_default_threshold_loads_one_full_page_as_a_single_statement(
    db_path: Path, make_engine: EngineFactory
) -> None:
    pytest.importorskip("pyarrow")
    engine = make_engine(db_path)
    ducks = Table("ducks", MetaData(), Column("id", Integer), Column("name", String))
    ducks.create(engine)
    rows = [{"id": i, "name": f"duck {i}"} for i in range(1500)]
    with engine.begin() as conn:
        assert conn.execute(insert(ducks), rows).rowcount == 1500
        stored = conn.execute(select(ducks).order_by(ducks.c.id)).all()
    assert [tuple(row) for row in stored] == [(r["id"], r["name"]) for r in rows]


@needs_notes
@pytest.mark.parametrize(
    "statements, hint",
    [
        (["CREATE TABLE t (id SERIAL)"], "no SERIAL type"),
        (["SELECT read_parquet('x.parquet')"], "columns="),
        (
            [
                "CREATE TABLE p (id INTEGER PRIMARY KEY)",
                "CREATE TABLE k (pid INTEGER REFERENCES p (id))",
                "INSERT INTO p VALUES (1)",
                "INSERT INTO k VALUES (1)",
                "DELETE FROM p",
            ],
            "Commit the child deletes",
        ),
        (
            [
                "CREATE TABLE p (id INTEGER PRIMARY KEY)",
                "CREATE TABLE k (pid INTEGER REFERENCES p (id) ON DELETE CASCADE)",
            ],
            "Remove ondelete/onupdate",
        ),
    ],
)
def test_common_errors_carry_a_hint(
    make_engine: EngineFactory, statements: List[str], hint: str
) -> None:
    with make_engine("duckdb:///:memory:").connect() as conn:
        with pytest.raises(DBAPIError) as caught:
            for statement in statements:
                conn.execute(text(statement))
    assert hint in hints(caught.value)
    assert hint not in str(caught.value)


@needs_notes
def test_open_file_with_other_settings_carries_a_hint(
    ducks_file: Path, make_engine: EngineFactory
) -> None:
    url = f"duckdb:///{ducks_file.as_posix()}"
    with make_engine(url).connect():
        with pytest.raises(DBAPIError) as caught:
            make_engine(f"{url}?read_only=true").connect()
    assert "engine.dispose()" in hints(caught.value)


@needs_notes
def test_missing_table_hint_only_for_thread_private_memory(
    db_path: Path, make_engine: EngineFactory
) -> None:
    memory = make_engine("duckdb:///:memory:")
    with memory.begin() as conn:
        conn.execute(text("CREATE TABLE ducks (id INTEGER)"))
    found: List[Any] = []

    def read() -> None:
        try:
            with memory.connect() as conn:
                conn.execute(text("SELECT * FROM ducks"))
        except DBAPIError as exc:
            found.append(hints(exc))

    thread = threading.Thread(target=read)
    thread.start()
    thread.join()
    assert len(found) == 1 and ":memory:shared" in found[0]

    with make_engine(db_path).connect() as conn:
        with pytest.raises(DBAPIError) as caught:
            conn.execute(text("SELECT * FROM ducks"))
    assert not hints(caught.value)


@needs_notes
def test_second_in_memory_connection_carries_a_hint(make_engine: EngineFactory) -> None:
    query = text("SELECT 1")
    memory = make_engine("duckdb://")
    with memory.connect() as conn:
        conn.execute(query)
        with memory.connect() as second:
            with pytest.raises(DBAPIError) as caught:
                second.execute(query)
    assert ":memory:shared" in hints(caught.value)

    shared = make_engine("duckdb:///:memory:shared_by_two")
    with shared.connect() as conn:
        conn.execute(query)
        with shared.connect() as second:
            assert second.execute(query).scalar() == 1


def test_foreign_key_kept_off_duckdb_allows_deletes_in_one_transaction(
    db_path: Path, make_engine: EngineFactory
) -> None:
    # The pattern in docs/orm.md for schemas shared with PostgreSQL.
    metadata = MetaData()
    parent = Table("parent", metadata, Column("id", Integer, primary_key=True))
    enforced = Table("enforced", metadata, Column("parent_id", ForeignKey("parent.id")))
    relaxed = Table(
        "relaxed",
        metadata,
        Column("parent_id", Integer),
        ForeignKeyConstraint(["parent_id"], ["parent.id"], ondelete="CASCADE").ddl_if(
            dialect="postgresql"
        )
        if hasattr(ForeignKeyConstraint, "ddl_if")
        else Column("unused", Integer),
    )
    engine = make_engine(db_path)
    metadata.create_all(engine)

    def load(child: Table) -> None:
        with engine.begin() as conn:
            conn.execute(insert(parent), {"id": 1})
            conn.execute(insert(child), {"parent_id": 1})

    load(relaxed)
    with engine.begin() as conn:
        conn.execute(delete(relaxed))
        conn.execute(delete(parent))

    load(enforced)
    with pytest.raises(DBAPIError, match="foreign key"):
        with engine.begin() as conn:
            conn.execute(delete(enforced))
            conn.execute(delete(parent))
    with engine.begin() as conn:
        conn.execute(delete(enforced))
    with engine.begin() as conn:
        conn.execute(delete(parent))


def test_diagnostic_command_reports_versions_without_the_token() -> None:
    result = subprocess.run(
        [sys.executable, "-m", "duckdb_sqlalchemy", "--json"],
        capture_output=True,
        text=True,
        env={**os.environ, "MOTHERDUCK_TOKEN": "secret-value"},
    )
    report = json.loads(result.stdout)
    assert result.returncode == (1 if report["problems"] else 0)
    assert report["packages"]["duckdb"] == duckdb.__version__
    assert report["motherduck_token_set"] is True
    assert "secret-value" not in result.stdout + result.stderr
