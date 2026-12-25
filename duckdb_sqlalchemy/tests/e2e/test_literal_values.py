"""Values inlined with ``literal_binds`` match the same values sent as parameters."""

import datetime as dt
import math
import uuid
from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy import func, literal, select, text
from sqlalchemy.engine import Engine

from .conftest import EngineFactory

SQLALCHEMY_2 = not sa.__version__.startswith("1.")
TZ = dt.timezone(dt.timedelta(hours=2))
VALUES = [
    dt.date(2024, 1, 2),
    dt.datetime(2024, 1, 2, 3, 4, 5, 600),
    dt.time(1, 2, 3, 4),
    dt.time(1, 2, 3, tzinfo=TZ),
    dt.timedelta(days=-1, seconds=3, microseconds=7),
    dt.timedelta(days=400),
    dt.timedelta(hours=30),
    b"",
    b"\\x41",
    b"\x00\xff",
    b"it's",
    float("inf"),
    float("-inf"),
]
if SQLALCHEMY_2:
    VALUES.append(uuid.UUID(int=5))


def _inline(engine: Engine, statement: Any) -> str:
    return str(statement.compile(engine, compile_kwargs={"literal_binds": True}))


@pytest.mark.parametrize("value", VALUES, ids=repr)
def test_inlined_value_keeps_value_and_type(
    make_engine: EngineFactory, value: Any
) -> None:
    engine = make_engine("duckdb://")
    statement = select(literal(value).label("a"), func.typeof(literal(value)))
    with engine.connect() as connection:
        bound = connection.execute(statement).one()
        inlined = connection.exec_driver_sql(_inline(engine, statement)).one()
    assert tuple(inlined) == tuple(bound)
    assert inlined[0] == value


@pytest.mark.parametrize(
    "value",
    [
        ["it's", None, "100%:x"],
        [[1], [2, 3]],
        [dt.date(2024, 1, 2)],
        {"a b": {"c": [True, None]}, "d": 1.5},
    ],
    ids=repr,
)
def test_inlined_list_or_mapping_without_a_type(
    value: Any, make_engine: EngineFactory
) -> None:
    engine = make_engine("duckdb:///:memory:")
    statement = select(literal(value))
    inlined = statement.compile(engine, compile_kwargs={"literal_binds": True})
    with engine.connect() as conn:
        assert conn.execute(statement).scalar_one() == value
        assert conn.exec_driver_sql(str(inlined)).scalar_one() == value


def test_inlined_nan_and_aware_timestamp(make_engine: EngineFactory) -> None:
    engine = make_engine("duckdb://")
    moment = dt.datetime(2024, 1, 2, 3, 4, 5, tzinfo=TZ)
    statement = select(
        literal(float("nan")).label("a"),
        (literal(moment) == text("TIMESTAMPTZ '2024-01-02 01:04:05+00'")).label("b"),
        func.typeof(literal(moment)).label("c"),
    )
    with engine.connect() as connection:
        row = connection.exec_driver_sql(_inline(engine, statement)).one()
    assert math.isnan(row[0])
    assert tuple(row[1:]) == (True, "TIMESTAMP WITH TIME ZONE")


def test_inlined_dates_and_intervals_work_in_arithmetic(
    make_engine: EngineFactory,
) -> None:
    engine = make_engine("duckdb://")
    events = sa.table("events", sa.column("at", sa.DateTime))
    start = dt.datetime(2024, 1, 31)
    statement = select(
        events.c.at - start, events.c.at + dt.timedelta(days=1, seconds=5)
    ).where(events.c.at >= start)
    with engine.connect() as connection:
        connection.execute(
            text("CREATE TABLE events AS SELECT TIMESTAMP '2024-01-31 12:00:00' AS at")
        )
        row = connection.exec_driver_sql(_inline(engine, statement)).one()
    assert tuple(row) == (
        dt.timedelta(hours=12),
        dt.datetime(2024, 2, 1, 12, 0, 5),
    )


@pytest.mark.skipif(not hasattr(sa, "CreateView"), reason="needs SQLAlchemy 2.1")
def test_view_columns_keep_the_types_of_inlined_values(
    make_engine: EngineFactory,
) -> None:
    engine = make_engine("duckdb://")
    query = select(
        literal(dt.date(2024, 1, 2)).label("d"),
        literal(b"\\x41").label("b"),
        literal(dt.timedelta(days=2)).label("i"),
    )
    with engine.begin() as connection:
        connection.execute(sa.CreateView(query, "v"))
        types = {
            column["name"]: str(column["type"])
            for column in sa.inspect(connection).get_columns("v")
        }
        row = connection.execute(text("FROM v")).one()
    assert types == {"d": "DATE", "b": "BLOB", "i": "INTERVAL"}
    assert tuple(row) == (dt.date(2024, 1, 2), b"\\x41", dt.timedelta(days=2))


def test_between_symmetric_accepts_bounds_in_any_order(
    make_engine: EngineFactory,
) -> None:
    engine = make_engine("duckdb://")
    n = sa.table("n", sa.column("i", sa.Integer)).c.i
    with engine.connect() as connection:
        connection.exec_driver_sql(
            "CREATE TABLE n AS SELECT range::INT AS i FROM range(6)"
        )
        inside = select(n).where(n.between(4, 2, symmetric=True)).order_by(n)
        outside = select(n).where(~n.between(4, 2, symmetric=True)).order_by(n)
        assert connection.execute(inside).scalars().all() == [2, 3, 4]
        assert connection.execute(outside).scalars().all() == [0, 1, 5]


def test_dbapi_exposes_pep_249_exceptions(make_engine: EngineFactory) -> None:
    engine = make_engine("duckdb://")
    dbapi: Any = engine.dialect.dbapi
    for name in (
        "InterfaceError",
        "DatabaseError",
        "DataError",
        "OperationalError",
        "IntegrityError",
        "InternalError",
        "ProgrammingError",
        "NotSupportedError",
    ):
        assert issubclass(getattr(dbapi, name), dbapi.Error)
    assert issubclass(dbapi.Warning, Exception)
    raw = engine.raw_connection()
    try:
        with pytest.raises(dbapi.ProgrammingError):
            raw.cursor().execute("SELECT * FROM missing_table")
    finally:
        raw.close()
