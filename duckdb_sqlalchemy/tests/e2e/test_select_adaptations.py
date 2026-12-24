"""SELECT features that PostgreSQL spells differently from DuckDB."""

from decimal import Decimal
from typing import Any

import pytest
from sqlalchemy import (
    BigInteger,
    Column,
    Integer,
    MetaData,
    Numeric,
    Sequence,
    Table,
    bindparam,
    cast,
    exc,
    func,
    insert,
    literal,
    select,
    tablesample,
)
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import Session
from sqlalchemy.sql.functions import FunctionElement
from sqlalchemy.sql.operators import ColumnOperators

from ..._supports import SQLALCHEMY_2
from .conftest import EngineFactory

needs_floor_division = pytest.mark.skipif(
    not SQLALCHEMY_2, reason="SQLAlchemy 1.4 has no // operator"
)


def _numbers(make_engine: EngineFactory, count: int) -> Table:
    engine = make_engine("duckdb:///:memory:")
    metadata = MetaData()
    numbers = Table("numbers", metadata, Column("n", Integer, primary_key=True))
    metadata.create_all(engine)
    with engine.begin() as conn:
        conn.execute(insert(numbers), [{"n": n} for n in range(count)])
    numbers.info["engine"] = engine
    return numbers


@pytest.mark.skipif(
    not hasattr(ColumnOperators, "bitwise_xor"),
    reason="bitwise operators need SQLAlchemy 2.0.2",
)
def test_bitwise_xor_runs(make_engine: EngineFactory) -> None:
    numbers = _numbers(make_engine, 4)
    with numbers.info["engine"].connect() as conn:
        rows = conn.scalars(select(numbers.c.n.bitwise_xor(1)).order_by(numbers.c.n))
        assert list(rows) == [1, 0, 3, 2]


def test_with_for_update_is_ignored(make_engine: EngineFactory) -> None:
    numbers = _numbers(make_engine, 3)
    with Session(numbers.info["engine"]) as session:
        for options in [{}, {"read": True}, {"nowait": True, "of": numbers}]:
            stmt = select(numbers.c.n).where(numbers.c.n > 0).with_for_update(**options)
            assert sorted(session.scalars(stmt)) == [1, 2]
        session.execute(numbers.update().values(n=numbers.c.n + 10))
        session.commit()


def test_fetch_percent_limits_by_percentage(make_engine: EngineFactory) -> None:
    numbers = _numbers(make_engine, 10)
    stmt = select(numbers.c.n).order_by(numbers.c.n).offset(2).fetch(30, percent=True)
    with numbers.info["engine"].connect() as conn:
        assert list(conn.scalars(stmt)) == [2, 3, 4]
        with pytest.raises(exc.CompileError, match="WITH TIES"):
            conn.execute(
                select(numbers.c.n).order_by(numbers.c.n).fetch(2, with_ties=True)
            )


def test_tablesample_samples_a_percentage(make_engine: EngineFactory) -> None:
    numbers = _numbers(make_engine, 5000)
    count = select(func.count())
    with numbers.info["engine"].connect() as conn:
        everything = tablesample(numbers, 100)
        assert conn.scalar(count.select_from(everything)) == 5000
        seeded = tablesample(numbers, func.bernoulli(10), seed=literal(7))
        sampled = conn.scalar(count.select_from(seeded))
        assert 300 < sampled < 700  # 10 percent, not 10 rows
        assert conn.scalar(count.select_from(seeded)) == sampled


def test_cached_percent_fetch_uses_current_limit_and_offset(
    make_engine: EngineFactory,
) -> None:
    numbers = _numbers(make_engine, 100)
    with numbers.info["engine"].connect() as conn:
        base = select(numbers.c.n).order_by(numbers.c.n)
        for percent, offset in [(10, 2), (25, 2), (25, 5), (0, 3), (100, 0)]:
            stmt = base.offset(offset).fetch(percent, percent=True)
            assert list(conn.scalars(stmt)) == list(range(offset, offset + percent))


def test_percent_fetch_with_execution_parameters(make_engine: EngineFactory) -> None:
    numbers = _numbers(make_engine, 101)
    n = numbers.c.n
    stmt = (
        select(n)
        .where(n >= bindparam("minimum"))
        .order_by(n)
        .offset(bindparam("start"))
        .fetch(bindparam("percent", type_=Integer), percent=True)
    )
    with numbers.info["engine"].connect() as conn:
        for percent in (10, 20):
            params = {"minimum": 1, "start": 2, "percent": percent}
            assert list(conn.scalars(stmt, params)) == list(range(3, 3 + percent))


def test_shared_percent_bind_in_select_filter_and_fetch(
    make_engine: EngineFactory,
) -> None:
    numbers = _numbers(make_engine, 100)
    n = numbers.c.n
    percent = bindparam("pct")
    limited = (
        select(n).where(n < percent).order_by(n).fetch(percent, percent=True).subquery()
    )
    stmt = select(limited.c.n, percent).order_by(limited.c.n)
    with numbers.info["engine"].connect() as conn:
        for value in (20, 10):
            rows = conn.execute(stmt, {"pct": value}).all()
            assert rows == [(i, value) for i in range(value * value // 100)]


def test_fractional_percent_parameter(make_engine: EngineFactory) -> None:
    numbers = _numbers(make_engine, 200)
    stmt = (
        select(numbers.c.n).order_by(numbers.c.n).fetch(bindparam("pct"), percent=True)
    )
    with numbers.info["engine"].connect() as conn:
        assert list(conn.scalars(stmt, {"pct": 12.5})) == list(range(25))
        with pytest.raises(exc.StatementError):
            conn.execute(stmt, {"pct": "invalid"})


def test_cached_tablesample_uses_current_percent_and_seed(
    make_engine: EngineFactory,
) -> None:
    numbers = _numbers(make_engine, 500)
    with numbers.info["engine"].connect() as conn:
        for percent in (0, 100, 0):
            sample = tablesample(numbers, percent)
            assert conn.scalar(select(func.count()).select_from(sample)) == 5 * percent
        for seed in (7, 42, 7):
            sample = tablesample(numbers, func.bernoulli(50), seed=literal(seed))
            expected = conn.exec_driver_sql(
                f"SELECT n FROM numbers TABLESAMPLE bernoulli(50 PERCENT) REPEATABLE ({seed}) ORDER BY n"
            ).all()
            assert (
                conn.execute(select(sample.c.n).order_by(sample.c.n)).all() == expected
            )


def test_division_is_not_integer_division(make_engine: EngineFactory) -> None:
    numbers = _numbers(make_engine, 8)
    n = numbers.c.n
    with make_engine("duckdb:///:memory:").connect() as conn:
        query = select(literal(7) / 2, literal(7) / 2.0, literal(1) / (literal(1) / 4))
        assert tuple(conn.execute(query).one()) == (3.5, 3.5, 4.0)
        numbers.create(conn, checkfirst=True)
        conn.execute(insert(numbers), [{"n": value} for value in range(8, 12)])
        assert conn.scalar(select(func.sum(n) / func.count(n))) == 9.5


def test_exact_decimal_division_with_bound_operands(
    make_engine: EngineFactory,
) -> None:
    engine = make_engine("duckdb:///:memory:", exact_decimal_division=True)
    left = cast(Decimal("10.00"), Numeric(10, 2))
    right = cast(Decimal("3"), Numeric(3, 0))
    with engine.connect() as conn:
        quotient = conn.scalar(select(left / right).where(literal(1) == 1))
        assert quotient == Decimal("3.3333333333333333")


@needs_floor_division
@pytest.mark.parametrize("literal_binds", [False, True])
def test_integer_floor_division_is_exact(
    make_engine: EngineFactory, literal_binds: bool
) -> None:
    values = [0, 1, 7, -7, 2**53 + 1, -(2**53) - 1, 2**62 + 1, -(2**62) - 1]
    divisors = [1, -1, 2, -2, 3, -3, 10**9 + 7]
    engine = make_engine("duckdb:///:memory:")
    metadata = MetaData()
    numbers = Table(
        "numbers",
        metadata,
        Column("a", BigInteger),
        Column("b", BigInteger),
        Column("small", Integer),
    )
    metadata.create_all(engine)
    pairs = [(a, b) for a in values for b in divisors]
    kwargs = {"literal_binds": literal_binds}
    with engine.begin() as conn:
        conn.execute(insert(numbers), [{"a": a, "b": b, "small": 5} for a, b in pairs])
        a, b = numbers.c.a, numbers.c.b
        rows = conn.execute(select(a, b, a // b)).all()
        assert [(x, y, x // y) for x, y, _ in rows] == [tuple(row) for row in rows]
        assert all(type(row[2]) is int for row in rows)

        for divisor in divisors:
            stmt = select(a, a // divisor, a - 1 - (a // divisor) * divisor)
            sql = str(stmt.compile(engine, compile_kwargs=kwargs))
            result = conn.exec_driver_sql(sql) if literal_binds else conn.execute(stmt)
            for value, quotient, remainder in result:
                assert quotient == value // divisor
                assert remainder == value % divisor - 1

        nested = select((numbers.c.small * 3 - 50) // 4 // 3).limit(1)
        assert conn.scalar(nested) == (5 * 3 - 50) // 4 // 3
        assert conn.scalar(select(a // 0).limit(1)) is None


@needs_floor_division
def test_floor_division_evaluates_sequences_once(make_engine: EngineFactory) -> None:
    engine = make_engine("duckdb:///:memory:")
    sequence = Sequence("ids", start=10)
    with engine.begin() as conn:
        sequence.create(conn)
        assert conn.scalar(select(sequence.next_value() // 5)) == 2
        assert conn.scalar(select(sequence.next_value())) == 11
        by_name = func.NEXTVAL("ids", type_=Integer)
        assert conn.scalar(select(by_name // 5)) == 2
        assert conn.scalar(select(sequence.next_value())) == 13


@needs_floor_division
def test_floor_division_of_a_custom_function(make_engine: EngineFactory) -> None:
    class Seven(FunctionElement):  # type: ignore[type-arg]
        type = Integer()
        inherit_cache = True

    @compiles(Seven)
    def render(element: Seven, compiler: Any, **kw: Any) -> str:
        return "7"

    with make_engine("duckdb:///:memory:").connect() as conn:
        assert conn.scalar(select(Seven() // 2)) == 3


@needs_floor_division
def test_floor_division_of_grouped_buckets(make_engine: EngineFactory) -> None:
    numbers = _numbers(make_engine, 10)
    bucket = numbers.c.n // 4
    stmt = select(bucket, func.count()).group_by(bucket).order_by(bucket)
    with numbers.info["engine"].connect() as conn:
        assert [tuple(row) for row in conn.execute(stmt)] == [(0, 4), (1, 4), (2, 2)]
