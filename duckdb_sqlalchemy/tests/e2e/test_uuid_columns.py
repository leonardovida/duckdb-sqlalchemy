"""UUID columns return uuid.UUID objects on every SQLAlchemy version."""

import uuid

from sqlalchemy import ARRAY, Column, Integer, MetaData, Table, select
from sqlalchemy.dialects.postgresql import UUID

from .conftest import EngineFactory

FIRST, SECOND = uuid.UUID(int=1), uuid.UUID(int=2**127 + 1)


def test_uuid_objects_round_trip(make_engine: EngineFactory) -> None:
    table = Table(
        "items",
        MetaData(),
        Column("n", Integer),
        Column("id", UUID(as_uuid=True)),
        Column("others", ARRAY(UUID(as_uuid=True))),
    )
    rows = [(1, FIRST, [SECOND, None]), (2, SECOND, []), (3, None, None)]
    with make_engine("duckdb://").connect() as connection:
        table.create(connection)
        names = table.columns.keys()
        connection.execute(table.insert(), [dict(zip(names, row)) for row in rows])
        stored = connection.execute(select(table).order_by(table.c.n)).all()
        assert [tuple(row) for row in stored] == rows
        matching = select(table.c.n).where(table.c.id == SECOND)
        assert connection.scalar(matching) == 2
        matching = select(table.c.n).where(table.c.id.in_([FIRST]))
        assert connection.scalar(matching) == 1
