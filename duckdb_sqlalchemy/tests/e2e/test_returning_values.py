"""RETURNING expressions with values, which DuckDB does not take as parameters."""

import datetime as dt
from decimal import Decimal
from typing import Any, Iterator

import pytest
import sqlalchemy as sa
from sqlalchemy import (
    Column,
    DateTime,
    Integer,
    Numeric,
    String,
    Table,
    bindparam,
    case,
    delete,
    func,
    literal,
    literal_column,
    select,
    update,
)
from sqlalchemy.engine import Connection
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session, declarative_base

from duckdb_sqlalchemy import insert

from .conftest import EngineFactory

SQLALCHEMY_2 = not sa.__version__.startswith("1.")
BASE: Any = declarative_base()


class Item(BASE):
    __table__ = Table(
        "item",
        BASE.metadata,
        Column("id", Integer, primary_key=True, autoincrement=False),
        Column("qty", Integer),
        Column("name", String),
        Column("price", Numeric(10, 2)),
        Column("made", DateTime),
    )


item: Any = Item.__table__


@pytest.fixture
def connection(make_engine: EngineFactory) -> Iterator[Connection]:
    engine = make_engine("duckdb://")
    BASE.metadata.create_all(engine)
    with engine.connect() as conn:
        conn.execute(
            item.insert(),
            {
                "id": 1,
                "qty": 2,
                "name": "it's",
                "price": Decimal("1.50"),
                "made": dt.datetime(2026, 1, 1),
            },
        )
        yield conn


def test_values_of_many_types(connection: Connection) -> None:
    statement = (
        update(item)
        .where(item.c.id == 1)
        .returning(
            item.c.qty + 3,
            item.c.name + "'!",
            item.c.price + Decimal("0.25"),
            item.c.made + dt.timedelta(days=1),
            item.c.made > dt.datetime(2025, 1, 1),
            case((item.c.qty > 5, "many"), else_="few"),
            func.coalesce(item.c.qty, 0),
            literal(b"\x00a"),
        )
    )
    row = connection.execute(statement.values(qty=item.c.qty + 10)).one()
    assert tuple(row) == (
        15,
        "it's'!",
        Decimal("1.75"),
        dt.datetime(2026, 1, 2),
        True,
        "many",
        12,
        b"\x00a",
    )


def test_cached_statements_use_their_own_values(connection: Connection) -> None:
    for step in (1, 20):
        statement = (
            insert(item).values(id=step + 1, qty=step).returning(item.c.qty + step)
        )
        assert connection.execute(statement).scalar() == 2 * step
    # The same parameter in WHERE, SET and RETURNING.
    key = bindparam("key")
    shared = update(item).where(item.c.id == key).values(name="x")
    shared = shared.returning(item.c.qty + key)
    for value, expected in ((1, 3), (2, 3), (21, 41)):
        assert connection.execute(shared, {"key": value}).scalar() == expected
    changed = update(item).where(item.c.id == 1).values(qty=key)
    assert (
        connection.execute(changed.returning(item.c.qty + key), {"key": 4}).one()[0]
        == 8
    )


def test_upsert_and_delete(make_engine: EngineFactory) -> None:
    engine = make_engine("duckdb://")
    BASE.metadata.create_all(engine)
    upsert = insert(item).values(id=1, qty=9)
    upsert = upsert.on_conflict_do_update(index_elements=["id"], set_={"qty": 7})
    for expected in (18, 14):
        with engine.begin() as conn:
            assert conn.execute(upsert.returning(item.c.qty * 2)).scalar() == expected
    gone = delete(item).where(item.c.id == 1).returning(func.coalesce(item.c.qty, -1))
    with engine.begin() as conn:
        assert conn.execute(gone).scalar() == 7


@pytest.mark.skipif(not SQLALCHEMY_2, reason="needs SQLAlchemy 2")
def test_orm_statements(connection: Connection) -> None:
    entity: Any = Item
    with Session(connection) as session:
        changed: Any = update(entity).where(entity.qty == 2).values(qty=5)
        assert session.execute(changed.returning(entity.qty + 1)).scalar() == 6
        added: Any = insert(entity).values(id=2, qty=1)
        assert session.execute(added.returning(entity.qty + 1)).scalar() == 2


def test_several_rows_need_a_literal(connection: Connection) -> None:
    rows = [{"id": 5, "qty": 1}, {"id": 6, "qty": 2}]
    literals = insert(item).returning(item.c.qty + literal_column("5"))
    if SQLALCHEMY_2:
        assert sorted(connection.execute(literals, rows).scalars()) == [6, 7]
    else:
        connection.execute(literals, rows)
    assert connection.scalar(select(func.count()).select_from(item)) == 3
    with pytest.raises(DBAPIError) as caught:
        connection.execute(insert(item).returning(item.c.qty + 5), rows)
    notes = getattr(caught.value, "__notes__", None)
    assert notes is None or "literal_column" in "".join(notes)
