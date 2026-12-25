"""NumPy scalars bind alone, in small batches and in large ones."""

import datetime as dt
import enum
import pathlib
from fractions import Fraction
from typing import Any, List
from unittest.mock import patch

import pytest
import sqlalchemy as sa
from sqlalchemy import (
    ARRAY,
    BigInteger,
    Boolean,
    Column,
    DateTime,
    Float,
    Integer,
    Interval,
    MetaData,
    Numeric,
    String,
    Table,
)

from duckdb_sqlalchemy import _bulk_insert, _dialect
from duckdb_sqlalchemy.datatypes import Struct

from .conftest import EngineFactory

np = pytest.importorskip("numpy")


class Color(enum.Enum):
    red = "r"


def _insert(engine: Any, type_: Any, value: Any, rows: int) -> Any:
    table = Table("t", MetaData(), Column("i", Integer), Column("v", type_))
    with engine.connect() as connection:
        table.drop(connection, checkfirst=True)
        table.create(connection)
        connection.execute(table.insert(), [{"i": i, "v": value} for i in range(rows)])
        return connection.execute(sa.select(table.c.v).distinct()).scalar_one()


@pytest.mark.parametrize("library", ["arrow", "pandas"])
@pytest.mark.parametrize(
    "type_, value, expected",
    [
        (Integer, np.int64(3), 3),
        (BigInteger, np.int8(-3), -3),
        (Numeric(20, 0), np.uint64(2**64 - 1), 2**64 - 1),
        (Float, np.float32(1.5), 1.5),
        (Float, np.float16(1.5), 1.5),
        (String, np.float32(1.1), "1.1"),
        (Boolean, np.bool_(True), True),
        (String, np.bool_(True), "true"),
        (String, np.datetime64("2024-02-29"), "2024-02-29"),
        (DateTime, np.datetime64("2024-02-29T01:02:03"), dt.datetime(2024, 2, 29, 1, 2, 3)),
        (DateTime, np.datetime64("2024-02-29T01:02:03", "ns"), dt.datetime(2024, 2, 29, 1, 2, 3)),
        (String, np.datetime64("2024-02-29T01:02:03.123456789"), "2024-02-29 01:02:03.123456789"),
        (DateTime, np.datetime64("NaT", "ns"), None),
        (ARRAY(DateTime), [np.datetime64("2024-02-29", "ns")], [dt.datetime(2024, 2, 29)]),
        (Interval, np.timedelta64(30, "h"), dt.timedelta(hours=30)),
        (Interval, np.timedelta64(5_000_000_000, "ns"), dt.timedelta(seconds=5)),
        (ARRAY(String), [np.float32(1.1), None], ["1.1", None]),
        (ARRAY(Float), [np.float32(1.5)] * 3, [1.5] * 3),
        (ARRAY(Integer), np.array([1, 2], dtype=object), [1, 2]),
        (Struct({"a": Integer}), {"a": np.int64(1)}, {"a": 1}),
    ],
)  # fmt: skip
def test_numpy_scalars_at_every_batch_size(
    make_engine: EngineFactory, library: str, type_: Any, value: Any, expected: Any
) -> None:
    pytest.importorskip("pyarrow" if library == "arrow" else "pandas")
    engine = make_engine("duckdb://")
    build = _bulk_insert.build_bulk_insert_data

    def build_with_library(*args: Any, **kwargs: Any) -> Any:
        # Hide pyarrow from the dialect only. DuckDB remembers a failed import.
        hidden = {"pyarrow": None} if library == "pandas" else {}
        with patch.dict("sys.modules", hidden):
            return build(*args, **kwargs)

    with patch.object(_dialect, "_build_bulk_insert_data", build_with_library):
        for rows in (1, 5, 1000):
            assert _insert(engine, type_, value, rows) == expected


def test_numpy_scalars_in_plain_statements(make_engine: EngineFactory) -> None:
    with make_engine("duckdb://").connect() as connection:
        query = sa.text("SELECT :a + 1, :b")
        row = connection.execute(query, {"a": np.int64(1), "b": [np.int16(2)]}).one()
        assert row == (2, [2])
        connection.exec_driver_sql("CREATE TABLE t (i INTEGER, f DOUBLE)")
        connection.exec_driver_sql(
            "INSERT INTO t VALUES (?, ?)",
            [(1, np.float32(0.5)), (np.int32(2), np.float64(1.5))],
        )
        assert connection.exec_driver_sql("FROM t ORDER BY i").all() == [
            (1, 0.5),
            (2, 1.5),
        ]


@pytest.mark.parametrize("rows", [1, 1000])
@pytest.mark.parametrize("value", [Color.red, Fraction(1, 2), pathlib.Path("x"), object()])  # fmt: skip
@pytest.mark.parametrize("nested", [False, True])
def test_objects_duckdb_cannot_bind_raise(
    make_engine: EngineFactory, rows: int, value: Any, nested: bool
) -> None:
    engine = make_engine("duckdb://")
    type_: Any = ARRAY(String) if nested else String
    with pytest.raises(sa.exc.DBAPIError, match="Unable to transform"):
        _insert(engine, type_, [value] if nested else value, rows)


@pytest.mark.parametrize(
    "values, unsafe",
    [
        ([[2**53 + 1, 1.5]], True),
        ([[1.5], [1, 2**53 + 1]], True),
        ([[-(2**53) - 1, 0], [0.5]], True),
        ([[1.5, 2, None]], False),
        ([np.array([2**24 + 1]), np.array([0.5], dtype="float32")], True),
        ([np.array([2**24]), np.array([0.5], dtype="float32")], False),
        ([np.array([[1, 2**53 + 1]]), [[0.5]]], True),
        ([[np.float32(0.5)] * 2 + [2**24 + 1]], True),
        ([np.array([], dtype="int64"), [0.5]], False),
    ],
)
def test_precision_check_reads_one_number_per_type(
    values: List[Any], unsafe: bool
) -> None:
    assert _bulk_insert._has_unsafe_nested_numeric_coercion(values) is unsafe


@pytest.mark.parametrize("rows", [2, 1000])
@pytest.mark.parametrize("nested", [False, True])
def test_float32_next_to_float_keeps_its_text(
    make_engine: EngineFactory, rows: int, nested: bool
) -> None:
    values = [0.25, np.float32(1.1)]
    stored = _insert_pair(make_engine("duckdb://"), values, rows, nested)
    assert stored == ["0.25", "1.1"]


@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize("other", [np.bool_(True), np.int8(1), np.float32(1.5)])
def test_datetime64_next_to_other_scalars_does_not_crash(
    make_engine: EngineFactory, other: Any, nested: bool
) -> None:
    # pyarrow ends the process with a segmentation fault on these batches.
    values = [np.datetime64("2024-02-29T01:02:03"), other]
    engine = make_engine("duckdb://")
    small = _insert_pair(engine, values, 2, nested)
    assert _insert_pair(engine, values, 1000, nested) == small
    assert small[0] == "2024-02-29 01:02:03"


@pytest.mark.parametrize("rows", [2, 1000])
def test_mixed_numpy_integers_are_not_read_as_text(
    make_engine: EngineFactory, rows: int
) -> None:
    # An INTERVAL column took 7 for the text of seven seconds.
    values = [np.int8(0), np.uint16(7)]
    with pytest.raises(sa.exc.DBAPIError, match="INTERVAL"):
        _insert(make_engine("duckdb://"), Interval, values[1], rows)
    table = Table("t", MetaData(), Column("v", Interval))
    with make_engine("duckdb://").connect() as connection:
        table.create(connection)
        with pytest.raises(sa.exc.DBAPIError, match="INTERVAL"):
            connection.execute(
                table.insert(), [{"v": values[i % 2]} for i in range(rows)]
            )


def _insert_pair(engine: Any, values: List[Any], rows: int, nested: bool) -> List[Any]:
    """Store both values as text, in alternating rows."""
    type_: Any = ARRAY(String) if nested else String
    table = Table("t", MetaData(), Column("i", Integer), Column("v", type_))
    data = [[value] if nested else value for value in values]
    with engine.connect() as connection:
        table.drop(connection, checkfirst=True)
        table.create(connection)
        connection.execute(
            table.insert(), [{"i": i, "v": data[i % 2]} for i in range(rows)]
        )
        query = sa.select(table.c.v).order_by(table.c.i).limit(2)
        stored = connection.execute(query).scalars().all()
    return [value[0] for value in stored] if nested else list(stored)
