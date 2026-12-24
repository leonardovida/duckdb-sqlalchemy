"""BIT columns hold any number of bits, so their DDL has no length."""

import pytest
from sqlalchemy import Column, MetaData, Table, func, inspect, select, text
from sqlalchemy.dialects.postgresql import BIT

from .conftest import EngineFactory


def test_reflected_bit_columns_can_be_created_again(make_engine: EngineFactory) -> None:
    source, target = make_engine("duckdb://"), make_engine("duckdb://")
    with source.connect() as connection:
        connection.execute(text("CREATE TABLE flags (mask BIT, masks BIT[])"))
        reflected = Table("flags", MetaData(), autoload_with=connection)
    with target.connect() as connection:
        reflected.create(connection)
        columns = inspect(connection).get_columns("flags")
        assert [column["name"] for column in columns] == ["mask", "masks"]
        connection.execute(reflected.insert(), {"mask": "10101", "masks": ["1", "01"]})
        length = select(func.bit_length(reflected.c.mask))
        assert connection.scalar(length) == 5


@pytest.mark.parametrize("type_", [BIT(), BIT(3), BIT(varying=True), BIT(8, True)])
def test_bit_types_render_without_a_length(
    make_engine: EngineFactory, type_: BIT
) -> None:
    table = Table("flags", MetaData(), Column("mask", type_))
    with make_engine("duckdb://").connect() as connection:
        table.create(connection)
        connection.execute(table.insert(), {"mask": "101"})
        assert connection.scalar(select(table.c.mask)) == "101"
