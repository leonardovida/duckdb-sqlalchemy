"""Large batches store what small ones do, with Arrow and with pandas."""

import datetime as dt
from decimal import Decimal
from typing import Any, Dict, List, Optional
from unittest.mock import patch

import pytest
import sqlalchemy as sa
from sqlalchemy import (
    ARRAY,
    BigInteger,
    Column,
    DateTime,
    Float,
    Integer,
    MetaData,
    String,
    Table,
    text,
)

from duckdb_sqlalchemy import _bulk_insert, copy_from_rows, insert_from_arrow
from duckdb_sqlalchemy.datatypes import FixedArray, Struct, Variant, VarInt

from .conftest import EngineFactory

UTC = dt.timezone.utc
NOON = dt.datetime(2024, 7, 1, 12, tzinfo=UTC)
PERSON = Struct({"a": Integer, "b": String})


def _has_variant() -> bool:
    import duckdb

    return tuple(map(int, duckdb.__version__.split(".")[:2])) >= (1, 5)


def _stored(engine: Any, type_: Any, values: List[Any], rows: int) -> Any:
    """Stored text of ``values``, or the error that every insert path raises."""
    table = Table("t", MetaData(), Column("i", Integer), Column("v", type_))
    with engine.connect() as connection:
        table.drop(connection, checkfirst=True)
        table.create(connection)
        data = [{"i": i, "v": values[i % len(values)]} for i in range(rows)]
        try:
            connection.execute(table.insert(), data)
        except sa.exc.DBAPIError as error:
            return type(error).__name__
        query = text("SELECT v::VARCHAR FROM t ORDER BY i LIMIT :n")
        stored = connection.scalars(query, {"n": len(values)}).all()
        assert connection.scalar(text("SELECT count(*) FROM t")) == rows
        return stored


CASES: Dict[str, Any] = {
    "date and int": (sa.Date(), [dt.date(2024, 2, 29), 5]),
    "datetime and epoch": (DateTime(), [dt.datetime(2024, 2, 29, 12), 1709208000]),
    "time and int": (sa.Time(), [dt.time(1, 2), 5]),
    "text date and int": (String(), [dt.date(2024, 2, 29), 5]),
    "list datetime and int": (ARRAY(String), [[NOON.replace(tzinfo=None)], [5]]),
    "list bool and int": (ARRAY(Integer), [[True], [2]]),
    "text dicts": (String(), [{"a": 1}, {"b": 2}]),
    "struct key order": (PERSON, [{"a": 1, "b": "x"}, {"b": "y", "a": 2}]),
    "struct missing key": (PERSON, [{"a": 1, "b": "x"}, {"a": 2}]),
    "struct list": (ARRAY(PERSON), [[{"a": 1, "b": "x"}], [{"b": "y", "a": 2}], []]),
    "struct in struct": (
        Struct({"P": PERSON}),
        [{"P": {"a": 1, "b": "x"}}, {"p": {"b": "y", "a": 2}}, None],
    ),
}
if _has_variant():
    CASES["variant events"] = (Variant(), [{"type": "c", "x": 1}, {"type": "v"}])
    CASES["variant one shape"] = (Variant(), [{"a": 1, "b": "x"}])
    CASES["variant bool and int"] = (Variant(), [{"f": True}, {"f": 2}])


@pytest.mark.parametrize("library", ["arrow", "pandas"])
@pytest.mark.parametrize("name", list(CASES))
def test_batch_size_does_not_change_values(
    make_engine: EngineFactory, name: str, library: str
) -> None:
    pytest.importorskip("pyarrow" if library == "arrow" else "pandas")
    engine = make_engine("duckdb://")
    type_, values = CASES[name]
    expected = _stored(engine, type_, values, 999)
    if library == "arrow":
        assert _stored(engine, type_, values, 1000) == expected
        return
    with patch.dict("sys.modules", {"pyarrow": None}):
        assert _stored(engine, type_, values, 1000) == expected


def test_declared_struct_rows_keep_the_fast_path() -> None:
    pytest.importorskip("pyarrow")
    rows = [({"a": 1, "b": "x"},), ({"b": "y", "a": 2},)]
    paths: Dict[str, Any] = {"v": {()}}
    build = _bulk_insert.build_bulk_insert_data
    assert build(rows, ["v"], (), (), paths) is not None
    assert build(rows, ["v"], (), (), {"v": set()}) is None
    same: List[Any] = [({"a": 1},), ({"a": 2},)]
    assert build(same, ["v"], (), (), {"v": set()}) is not None
    dates: List[Any] = [(dt.date(2024, 1, 1),), (None,)]
    assert build(dates, ["v"], (), (), {}) is not None
    assert build([*dates, (Decimal(1),)], ["v"], (), (), {}) is None


@pytest.mark.parametrize("dimensions", [None, 1])
def test_list_of_fixed_size_arrays(
    make_engine: EngineFactory, dimensions: Optional[int]
) -> None:
    engine = make_engine("duckdb://")
    table = Table(
        "t",
        MetaData(),
        Column("s", ARRAY(FixedArray(String, 2), dimensions=dimensions)),
        Column("f", ARRAY(FixedArray(Float, 2), dimensions=dimensions)),
    )
    row = ([["ab", "cd"], ["ef", "gh"]], [[1.0, 2.0]])
    with engine.connect() as connection:
        table.create(connection)
        connection.execute(table.insert(), {"s": row[0], "f": row[1]})
        assert connection.execute(sa.select(table)).one() == row


def test_varint_round_trips_as_int(make_engine: EngineFactory) -> None:
    engine = make_engine("duckdb://")
    table = Table("t", MetaData(), Column("i", Integer), Column("v", VarInt))
    values = [5, -5, 2**127, -(2**127) - 1, 2**200 + 1, None]
    with engine.connect() as connection:
        table.create(connection)
        rows = [{"i": i, "v": value} for i, value in enumerate(values)]
        connection.execute(table.insert(), rows)
        query = sa.select(table.c.v).order_by(table.c.i)
        assert connection.scalars(query).all() == values
        for value in values[:-1]:
            query = sa.select(table.c.v).where(table.c.v == value)
            assert connection.scalars(query).all() == [value]
            inlined = query.compile(
                connection, compile_kwargs={"literal_binds": True}
            ).string
            assert connection.exec_driver_sql(inlined).scalar() == str(value)
        larger = sa.select(table.c.v).where(table.c.v > 2**190)
        assert connection.scalars(larger).all() == [2**200 + 1]
        connection.execute(table.insert(), rows * 300)
        total = sa.select(sa.func.count()).where(table.c.v == 2**200 + 1)
        assert connection.scalar(total) == 301


@pytest.mark.parametrize("columns", [None, ["i", "v", "at", "tz"]])
def test_copy_from_rows_text_matches_insert(
    make_engine: EngineFactory, columns: Optional[List[str]]
) -> None:
    engine = make_engine("duckdb://")
    table = Table(
        "t",
        MetaData(),
        Column("i", BigInteger),
        Column("v", String),
        Column("at", DateTime),
        Column("tz", DateTime(timezone=True)),
    )
    moments = [NOON, NOON.replace(microsecond=120000), NOON.replace(month=1)]
    # 05:30 and 06:30 UTC are both 01:30 in New York.
    moments += [dt.datetime(2024, 11, 3, hour, 30, tzinfo=UTC) for hour in (5, 6)]
    query = sa.select(table).order_by(table.c.i)
    for zone in ("America/New_York", "Asia/Kolkata", "UTC"):
        with engine.connect() as connection:
            connection.execute(text(f"SET TimeZone = '{zone}'"))
            table.drop(connection, checkfirst=True)
            table.create(connection)
            rows = [(i, value, value, value) for i, value in enumerate(moments)]
            rows += [(7, True, None, None), (8, False, None, None)]
            names = table.c.keys()
            connection.execute(table.insert(), [dict(zip(names, r)) for r in rows])
            inserted = connection.execute(query).all()
            connection.execute(table.delete())
            copy_from_rows(connection, table, rows, columns=columns)
            assert connection.execute(query).all() == inserted
            assert inserted[-1].v == "false"


def test_copy_from_rows_spells_text_like_insert(make_engine: EngineFactory) -> None:
    np = pytest.importorskip("numpy")
    engine = make_engine("duckdb://")
    table = Table("t", MetaData(), Column("i", Integer), Column("v", String))
    values = [
        dt.datetime(2024, 7, 1, 12, 0, 0, 500),
        dt.time(1, 2, 3, 500000),
        dt.time(1, 2, tzinfo=dt.timezone(dt.timedelta(hours=-3, minutes=-30))),
        dt.time(
            1, 2, tzinfo=dt.timezone(dt.timedelta(hours=5, minutes=30, seconds=45))
        ),
        Decimal("1E+3"),
        Decimal("1E-10"),
        np.bool_(True),
        np.datetime64("2024-07-01"),
        np.datetime64("2024-07-01T12:00:00.500"),
        np.datetime64("2024-07-01T12:00", "ns"),
        np.datetime64("2024-07-01T12:30"),
        np.datetime64("2024-07-01T12", "h"),
        np.datetime64("2024-07"),
        np.datetime64("2024"),
        np.datetime64("NaT", "ns"),
    ]
    rows = list(enumerate(values))
    query = sa.select(table).order_by(table.c.i)
    with engine.connect() as connection:
        table.create(connection)
        for i, value in rows:
            connection.exec_driver_sql("INSERT INTO t VALUES ($1, $2)", (i, value))
        inserted = connection.execute(query).all()
        connection.execute(table.delete())
        copy_from_rows(connection, table, rows)
        assert connection.execute(query).all() == inserted
        assert inserted[-1].v is None


def test_insert_from_arrow_leaves_nothing_after_rollback(
    make_engine: EngineFactory,
) -> None:
    pa = pytest.importorskip("pyarrow")
    engine = make_engine("duckdb://")
    table = Table("t", MetaData(), Column("i", Integer))
    table.create(engine)
    data = pa.table({"i": [1, 2]})
    count = sa.select(sa.func.count()).select_from(table)
    with engine.connect() as connection:
        insert_from_arrow(connection, table, data)
        connection.rollback()
        assert sa.inspect(connection).get_temp_view_names() == []
        assert connection.scalar(count) == 0
        connection.rollback()
        insert_from_arrow(connection, table, data)
        connection.commit()
        assert connection.scalar(count) == 2


def test_copy_from_rows_keeps_text_with_the_comment_character(
    make_engine: EngineFactory,
) -> None:
    engine = make_engine("duckdb://")
    table = Table("t", MetaData(), Column("i", Integer), Column("v", String))
    rows = [(1, "#x"), (2, "y#z"), (3, None), (4, ""), (5, "plain")]
    with engine.connect() as connection:
        table.create(connection)
        copy_from_rows(connection, table, rows, comment="#")
        query = sa.select(table).order_by(table.c.i)
        assert connection.execute(query).all() == rows
