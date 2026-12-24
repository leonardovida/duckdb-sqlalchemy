"""Models written for other databases create their tables on DuckDB."""

import datetime
from typing import Any

import pytest
from sqlalchemy import (
    BINARY,
    CLOB,
    TIMESTAMP,
    VARBINARY,
    Column,
    Integer,
    Interval,
    MetaData,
    Table,
    cast,
    select,
)
from sqlalchemy.dialects import postgresql

from .conftest import EngineFactory

UTC = datetime.timezone.utc
MOMENT = datetime.datetime(2026, 1, 2, 3, 4, 5, 678901)


@pytest.mark.parametrize(
    "type_, value, duckdb_type",
    [
        (BINARY(16), b"\x00\xff", "BLOB"),
        (VARBINARY(255), b"\x00\xff", "BLOB"),
        (CLOB(), "text", "VARCHAR"),
        (CLOB(100), "text", "VARCHAR"),
        (Interval(second_precision=3), datetime.timedelta(hours=1), "INTERVAL"),
        (
            postgresql.INTERVAL(fields="DAY TO SECOND", precision=3),
            datetime.timedelta(hours=1),
            "INTERVAL",
        ),
        (postgresql.TIME(precision=3), MOMENT.time(), "TIME"),
        (
            postgresql.TIME(timezone=True, precision=3),
            MOMENT.time().replace(tzinfo=UTC),
            "TIME WITH TIME ZONE",
        ),
        (
            postgresql.TIMESTAMP(timezone=True, precision=3),
            MOMENT.replace(tzinfo=UTC),
            "TIMESTAMP WITH TIME ZONE",
        ),
    ],
)
def test_lengths_and_precisions_duckdb_rejects_are_left_out(
    type_: Any, value: Any, duckdb_type: str, make_engine: EngineFactory
) -> None:
    table = Table("t", MetaData(), Column("id", Integer), Column("c", type_))
    with make_engine("duckdb://").connect() as connection:
        table.create(connection)
        connection.execute(table.insert(), {"id": 1, "c": value})
        assert connection.scalar(select(table.c.c)) == value
        assert connection.scalar(select(cast(table.c.c, type_))) == value
        stored = connection.exec_driver_sql("SELECT typeof(c) FROM t").scalar()
        assert stored == duckdb_type


@pytest.mark.parametrize("precision", [0, 1, 3, 4, 6, 9])
def test_timestamp_precision_matches_its_reflected_type(
    precision: int, make_engine: EngineFactory
) -> None:
    pytest.importorskip("alembic")
    from alembic.autogenerate import compare_metadata
    from alembic.migration import MigrationContext

    def metadata(type_: Any) -> MetaData:
        result = MetaData()
        Table("t", result, Column("c", type_))
        return result

    model = metadata(postgresql.TIMESTAMP(precision=precision))
    with make_engine("duckdb://").connect() as connection:
        model.create_all(connection)
        context = MigrationContext.configure(connection, opts={"compare_type": True})
        assert compare_metadata(context, model) == []
        # A precision that DuckDB stores in another type is still a change.
        changed = compare_metadata(context, metadata(TIMESTAMP()))
        assert bool(changed) == (precision not in (4, 6))
