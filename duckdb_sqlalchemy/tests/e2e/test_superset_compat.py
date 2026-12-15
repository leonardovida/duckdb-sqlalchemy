"""Superset's DBAPI fetch pattern and SQLAlchemy 1.4 compatibility."""

from pathlib import Path
from typing import Any

import pytest
import sqlalchemy
from sqlalchemy import (
    Column,
    Integer,
    MetaData,
    String,
    Table,
    bindparam,
    inspect,
    select,
    text,
)
from sqlalchemy.engine import URL
from sqlalchemy.exc import IntegrityError

from .conftest import EngineFactory

legacy = sqlalchemy.__version__.startswith("1.")


def test_cursor_description_restore_is_limited_to_current_result(
    db_path: Path, make_engine: EngineFactory
) -> None:
    with make_engine(db_path).connect() as conn:
        cursor: Any = conn.connection.cursor()
        cursor.execute("SELECT i AS first_name FROM range(2) AS t(i) ORDER BY i")
        original = cursor.description
        assert original[0][0] == "first_name"
        assert cursor.fetchmany(1) == [(0,)]
        if legacy:
            cursor.description = original
        else:
            with pytest.raises(AttributeError):
                cursor.description = original
        assert cursor.fetchall() == [(1,)]
        if legacy:
            cursor.description = original
        assert cursor.description is original
        with pytest.raises(AttributeError):
            cursor.description = list(original)
        cursor.execute("SELECT 42 AS second_name")
        with pytest.raises(AttributeError):
            cursor.description = original
        assert cursor.description[0][0] == "second_name"
        assert cursor.fetchall() == [(42,)]
        cursor.close()


@pytest.mark.skipif(not legacy, reason="Superset 6 uses the legacy 1.4 Connection API")
def test_legacy_quack_inspection_and_repeated_filters(
    quack_server: URL, make_engine: EngineFactory
) -> None:
    engine = make_engine(quack_server, future=False)
    with engine.connect() as conn:
        schema = "quack_demo.main"
        inspector = inspect(conn)
        assert inspector.has_schema(schema_name=schema)
        assert "ducks" in inspector.get_table_names(schema=schema)
        assert inspector.get_view_names(schema=schema) == []
        assert (
            inspector.get_pk_constraint("ducks", schema=schema)["constrained_columns"]
            == []
        )
        assert inspector.get_foreign_keys("ducks", schema=schema) == []
        assert inspector.get_indexes("ducks", schema=schema) == []
        assert inspector.get_check_constraints("ducks", schema=schema) == []
        ducks = Table("ducks", MetaData(), schema=schema, autoload_with=conn)
        allowed = bindparam("ids", expanding=True)
        query = select(ducks.c.name).where(ducks.c.id.in_(allowed)).order_by(ducks.c.id)
        assert conn.execute(query, {"ids": [1, 3]}).scalars().all() == ["Huey", "Louie"]
        assert conn.execute(query, {"ids": [2]}).scalar_one() == "Dewey"
        assert conn.execute(
            text("SELECT :n + :n, :word"), {"n": 7, "word": "O'Brien"}
        ).one() == (14, "O'Brien")
        with conn.begin():
            conn.exec_driver_sql("CREATE TABLE inspector_refresh (id INTEGER)")
        assert "inspector_refresh" not in inspector.get_table_names(schema=schema)
        inspector.clear_cache()
        assert "inspector_refresh" in inspector.get_table_names(schema=schema)


@pytest.mark.skipif(
    not legacy, reason="1.4 uses executemany instead of insertmanyvalues"
)
def test_legacy_returning_preserves_order_and_rolls_back(
    db_path: Path, make_engine: EngineFactory
) -> None:
    engine = make_engine(db_path)
    items = Table(
        "items",
        MetaData(),
        Column("id", Integer, primary_key=True),
        Column("name", String, unique=True),
    )
    items.create(engine)
    insert = items.insert().returning(items.c.id, items.c.name)
    with engine.begin() as conn:
        result = conn.execute(insert, [{"name": "b"}, {"name": "a"}])
        assert result.all() == [(1, "b"), (2, "a")]
    with pytest.raises(IntegrityError):
        with engine.begin() as conn:
            conn.execute(insert, [{"name": "c"}, {"name": "a"}])
    with engine.begin() as conn:
        assert conn.execute(
            select(items.c.name).order_by(items.c.id)
        ).scalars().all() == ["b", "a"]
