"""Integers beyond 64 bits keep every digit, whatever DuckDB version binds them."""

from typing import Any

import pytest
from sqlalchemy import ARRAY, Column, Integer, MetaData, Table, literal, select

from duckdb_sqlalchemy.datatypes import HugeInteger, Struct, UHugeInteger

from .conftest import EngineFactory

LARGE = [2**63, -(2**63) - 1, 2**64, 2**64 + 1, 2**100 + 1, -(2**127) + 1, 2**127 - 1]


@pytest.mark.parametrize("rows", [1, 3, 1000])
def test_hugeint_columns_store_every_digit(
    make_engine: EngineFactory, rows: int
) -> None:
    table = Table(
        "large",
        MetaData(),
        Column("i", Integer),
        Column("n", HugeInteger),
        Column("many", ARRAY(HugeInteger)),
        Column("nested", Struct({"n": HugeInteger})),
    )
    records: list[dict[str, Any]] = [
        {"i": i, "n": n, "many": [n, None, 1], "nested": {"n": n}}
        for i, n in enumerate((LARGE * 1000)[:rows])
    ]
    engine = make_engine("duckdb://")
    with engine.connect() as connection:
        table.create(connection)
        connection.execute(table.insert(), records)
        stored = connection.execute(select(table).order_by(table.c.i)).mappings()
        assert [dict(row) for row in stored] == records


@pytest.mark.parametrize("value", LARGE)
def test_large_integers_in_filters(make_engine: EngineFactory, value: int) -> None:
    with make_engine("duckdb://").connect() as connection:
        column = literal(value, HugeInteger).label("n")
        source = select(column).subquery()
        assert connection.scalar(select(source.c.n).where(source.c.n == value)) == value
        off_by_one = select(source.c.n).where(source.c.n == value - 1)
        assert connection.execute(off_by_one).all() == []


def test_uhugeint_columns_store_every_digit(make_engine: EngineFactory) -> None:
    table = Table("large", MetaData(), Column("n", UHugeInteger))
    values = [2**64 + 1, 2**127, 2**128 - 1]
    with make_engine("duckdb://").connect() as connection:
        table.create(connection)
        connection.execute(table.insert(), [{"n": value} for value in values])
        assert connection.scalars(select(table.c.n)).all() == values
