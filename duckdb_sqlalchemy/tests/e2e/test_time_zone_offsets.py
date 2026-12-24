"""Times with a UTC offset bind alone, in lists and at every batch size."""

import datetime as dt
from typing import Any

import pytest
from sqlalchemy import ARRAY, Column, Integer, MetaData, Table, Time, literal, select

from duckdb_sqlalchemy.datatypes import Struct

from .conftest import EngineFactory

NEGATIVE = dt.timezone(dt.timedelta(hours=-3, minutes=-30))
POSITIVE = dt.timezone(dt.timedelta(hours=5, minutes=45))
TIMES = [
    dt.time(1, 2, 3, 4, tzinfo=NEGATIVE),
    dt.time(23, 59, tzinfo=POSITIVE),
    dt.time(12, tzinfo=dt.timezone.utc),
]


@pytest.mark.parametrize("value", TIMES)
@pytest.mark.parametrize("rows", [1, 3, 1000])
def test_time_with_offset_round_trips(
    make_engine: EngineFactory, value: dt.time, rows: int
) -> None:
    times = Table(
        "times",
        MetaData(),
        Column("i", Integer),
        Column("t", Time(timezone=True)),
        Column("many", ARRAY(Time(timezone=True))),
        Column("nested", Struct({"at": Time(timezone=True)})),
    )
    engine = make_engine("duckdb://")
    row: dict[str, Any] = {"t": value, "many": [value, None], "nested": {"at": value}}
    with engine.connect() as connection:
        times.create(connection)
        connection.execute(times.insert(), [{"i": i, **row} for i in range(rows)])
        stored = connection.execute(select(times.c["t", "many", "nested"])).all()
        assert len(stored) == rows
        for t, many, nested in stored:
            # Equal times can have different offsets, so compare both.
            for result in (t, many[0], nested["at"]):
                assert (result, result.utcoffset()) == (value, value.utcoffset())
            assert many[1] is None
        matches = select(times.c.i).where(times.c.t == value)
        assert len(connection.scalars(matches).all()) == rows


def test_time_with_negative_offset_in_plain_statements(
    make_engine: EngineFactory,
) -> None:
    value = TIMES[0]
    with make_engine("duckdb://").connect() as connection:
        assert connection.scalar(select(literal(value))) == value
        assert connection.exec_driver_sql("SELECT $1", (value,)).scalar() == value
        connection.exec_driver_sql("CREATE TABLE plain (t TIME)")
        connection.exec_driver_sql("INSERT INTO plain VALUES ($1)", (value,))
        stored = connection.exec_driver_sql("SELECT t FROM plain").scalar()
        assert stored == value.replace(tzinfo=None)
