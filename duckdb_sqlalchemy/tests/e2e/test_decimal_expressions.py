"""Numeric expressions keep the digits DuckDB computed."""

from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy import (
    Column,
    Integer,
    MetaData,
    Numeric,
    Table,
    func,
    select,
    type_coerce,
)

from .conftest import EngineFactory

orders = Table(
    "orders",
    MetaData(),
    Column("price", Numeric(10, 2)),
    Column("percent", Numeric(3, 0)),
    Column("items", Integer),
    Column("rate", Numeric(18, 12)),
)
price, percent, items, rate = orders.c


@pytest.mark.parametrize(
    ("expression", "expected"),
    [
        (price / percent, "3.3333333333"),
        (price * percent / 100, "0.3"),
        (percent / 100, "0.03"),
        (price / items, "2.5"),
        (func.sum(price) / func.sum(percent), "3.3333333333"),
        (price / rate, "80000000"),
        (rate / 1000, "0.000000000125"),
        (price * percent, "30.00"),
        (price, "10.00"),
        (type_coerce(price / percent, Numeric(10, 2, decimal_return_scale=2)), "3.33"),
    ],
)
def test_numeric_expressions_keep_their_digits(
    make_engine: EngineFactory, expression: Any, expected: str
) -> None:
    row = {"price": 10, "percent": 3, "items": 4, "rate": Decimal("0.000000125")}
    with make_engine("duckdb://").connect() as connection:
        orders.create(connection)
        connection.execute(orders.insert(), row)
        value = connection.scalar(select(expression))
    assert isinstance(value, Decimal)
    assert value == Decimal(expected)
