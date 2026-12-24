"""Large executemany INSERTs load identically through the register fast path."""

import datetime
import decimal
from collections import UserDict
from pathlib import Path
from typing import Any, Dict, List

import pytest
import sqlalchemy
from packaging.version import Version
from sqlalchemy import (
    JSON,
    BigInteger,
    Column,
    DateTime,
    Integer,
    MetaData,
    Numeric,
    String,
    Table,
    func,
    insert,
    select,
    text,
)
from sqlalchemy.orm import Session

from ... import Dialect
from ...datatypes import UBigInteger
from .conftest import EngineFactory

ROWS = Dialect.duckdb_copy_threshold + 1
# The preserve_rowcount execution option arrived in SQLAlchemy 2.0.28.
PRESERVES_ROWCOUNT = Version(sqlalchemy.__version__) >= Version("2.0.28")
UTC = datetime.timezone.utc


def _table(metadata: MetaData, name: str) -> Table:
    return Table(
        name,
        metadata,
        Column("id", Integer),
        Column("big", BigInteger),
        Column("ubig", UBigInteger),
        Column("amount", Numeric(38, 12)),
        Column("at", DateTime(timezone=True)),
        Column("label", String),
        Column("doc", JSON),
    )


def _row(i: int) -> Dict[str, Any]:
    nulls = i % 7 == 0
    return {
        "id": i,
        "big": None if nulls else (-(2**63) + i % 3 if i % 2 else 2**63 - 1 - i % 3),
        # Unsigned values beyond int64 mixed with NULLs have no safe Arrow or
        # pandas form and correctly fall back to ordinary inserts.
        "ubig": 2**64 - 1 - i,
        "amount": decimal.Decimal(f"{i}.{i:012d}"[:30]) * (-1 if i % 5 else 1),
        "at": datetime.datetime(2026, 1, 1, tzinfo=UTC)
        + datetime.timedelta(seconds=i, microseconds=i % 1000),
        "label": None if nulls else f'row {i} ✓ "quoted", comma\nnewline',
        "doc": None if nulls else {"i": i, "tags": ["x", i]},
    }


@pytest.fixture
def register_calls(monkeypatch: pytest.MonkeyPatch) -> List[bool]:
    """Record whether each executemany took the register path (pass-through)."""
    calls: List[bool] = []
    original = Dialect._bulk_insert_via_register

    def spy(self: Dialect, *args: Any, **kwargs: Any) -> bool:
        used = original(self, *args, **kwargs)
        calls.append(used)
        return used

    monkeypatch.setattr(Dialect, "_bulk_insert_via_register", spy)
    return calls


@pytest.mark.parametrize("row_type", [dict, UserDict], ids=["dict", "mapping"])
def test_fast_path_and_ordinary_inserts_store_identical_rows(
    row_type: type,
    db_path: Path,
    make_engine: EngineFactory,
    register_calls: List[bool],
) -> None:
    engine = make_engine(db_path)
    metadata = MetaData()
    fast, slow = _table(metadata, "fast"), _table(metadata, "slow")
    metadata.create_all(engine)
    rows = [row_type(_row(i)) for i in range(ROWS)]

    for table, threshold in ((fast, ROWS), (slow, 0)):
        with engine.begin() as conn:
            options = {"duckdb_copy_threshold": threshold, "preserve_rowcount": True}
            result = conn.execution_options(**options).execute(table.insert(), rows)
            if PRESERVES_ROWCOUNT:
                assert result.rowcount == ROWS
            assert (
                conn.execute(select(func.count()).select_from(table)).scalar() == ROWS
            )
    assert register_calls == [True]

    with engine.connect() as conn:
        for left, right in (("fast", "slow"), ("slow", "fast")):
            diff = conn.execute(
                text(f"SELECT count(*) FROM (FROM {left} EXCEPT ALL FROM {right})")
            ).scalar_one()
            assert diff == 0, f"{left} has rows missing from {right}"
        stored = conn.execute(select(fast).order_by(fast.c.id)).mappings().all()
    assert [dict(row) for row in stored[:50]] == [_row(i) for i in range(50)]


@pytest.mark.skipif(
    sqlalchemy.__version__.startswith("1."),
    reason="SQLAlchemy 1.4 sends these INSERTs through executemany()",
)
@pytest.mark.parametrize("rows, page_size", [(250, 100), (200, 100), (100, 100)])
def test_rowcount_adds_up_the_pages_of_an_insert(
    rows: int, page_size: int, db_path: Path, make_engine: EngineFactory
) -> None:
    engine = make_engine(db_path)
    items = Table("items", MetaData(), Column("id", Integer), Column("name", String))
    items.create(engine)
    values = [{"id": i, "name": str(i)} for i in range(rows)]

    with engine.begin() as conn:
        paged = conn.execution_options(insertmanyvalues_page_size=page_size)
        assert paged.execute(insert(items), values).rowcount == rows
        # A cached statement starts counting from zero again.
        assert paged.execute(insert(items), values[:-1]).rowcount == rows - 1
        assert conn.scalar(select(func.count()).select_from(items)) == 2 * rows - 1


def test_fast_path_rolls_back_with_the_transaction(
    make_engine: EngineFactory, register_calls: List[bool]
) -> None:
    engine = make_engine("duckdb:///:memory:")
    metadata = MetaData()
    table = _table(metadata, "t")
    metadata.create_all(engine)
    with pytest.raises(RuntimeError):
        with engine.begin() as conn:
            conn.execute(table.insert(), [_row(i) for i in range(ROWS)])
            raise RuntimeError("abort")
    assert register_calls == [True]
    with engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM t")).scalar_one() == 0


def test_orm_bulk_insert_above_threshold(
    db_path: Path, make_engine: EngineFactory, register_calls: List[bool]
) -> None:
    engine = make_engine(db_path)
    metadata = MetaData()
    table = _table(metadata, "events")
    metadata.create_all(engine)
    with Session(engine) as session:
        session.execute(insert(table), [_row(i) for i in range(ROWS)])
        session.commit()
    assert register_calls == [True]
    with engine.connect() as conn:
        total = conn.execute(text("SELECT count(*), sum(id) FROM events")).one()
    assert tuple(total) == (ROWS, ROWS * (ROWS - 1) // 2)


def test_pandas_to_sql_above_threshold_round_trips(
    db_path: Path, make_engine: EngineFactory
) -> None:
    pd = pytest.importorskip("pandas")
    engine = make_engine(db_path)
    frame = pd.DataFrame(
        {
            "id": range(ROWS),
            "score": [i / 4 for i in range(ROWS)],
            "name": [None if i % 9 == 0 else f"n{i}" for i in range(ROWS)],
        }
    )
    with engine.begin() as conn:
        frame.to_sql("scores", conn, index=False)
    with engine.connect() as conn:
        back = pd.read_sql("SELECT * FROM scores ORDER BY id", conn)
    pd.testing.assert_frame_equal(back, frame, check_dtype=False)


def test_bools_and_floats_in_a_text_column_store_like_ordinary_inserts(
    make_engine: EngineFactory, db_path: Path
) -> None:
    """Arrow infers DOUBLE for floats and bools, which would store "1.0"."""
    engine = make_engine(db_path)
    metadata = MetaData()
    bulk = Table("bulk", metadata, Column("id", Integer), Column("label", String))
    plain = Table("plain", metadata, Column("id", Integer), Column("label", String))
    rows = [{"id": i, "label": True if i % 2 else 1.5} for i in range(ROWS)]

    with engine.begin() as conn:
        metadata.create_all(conn)
        conn.execute(insert(bulk), rows)
        conn.execution_options(duckdb_copy_threshold=0).execute(insert(plain), rows)

    with engine.connect() as conn:
        stored = conn.execute(select(bulk.c.label).order_by(bulk.c.id)).scalars().all()
        expected = (
            conn.execute(select(plain.c.label).order_by(plain.c.id)).scalars().all()
        )
    assert stored == expected
    assert set(stored) == {"1.5", "true"}


def _store_bulk_and_ordinary(
    engine: Any, columns: Dict[str, Any], rows: List[Dict[str, Any]]
) -> List[List[Any]]:
    """Insert ``rows`` through the fast path and the ordinary path, read both."""
    metadata = MetaData()
    tables = [
        Table(
            name,
            metadata,
            Column("id", Integer),
            *(Column(column, type_) for column, type_ in columns.items()),
        )
        for name in ("bulk", "plain")
    ]
    with engine.begin() as conn:
        metadata.create_all(conn)
        conn.execute(insert(tables[0]), rows)
        conn.execution_options(duckdb_copy_threshold=0).execute(insert(tables[1]), rows)
    with engine.connect() as conn:
        return [
            [tuple(row) for row in conn.execute(select(t).order_by(t.c.id))]
            for t in tables
        ]


def test_pandas_fallback_keeps_decimals_and_large_integers_exact(
    make_engine: EngineFactory, db_path: Path, register_calls: List[bool]
) -> None:
    """An integer beyond int64 sends the batch to pandas, whose object columns
    DuckDB types from a sample of rows. A Decimal with a wider scale outside
    the sample was rounded, and a HUGEINT outside it raised."""
    from ...datatypes import HugeInteger

    rows = [
        {
            "id": i,
            "ref": 10**19 + i,
            "amount": decimal.Decimal("0.1234") if i == 1 else decimal.Decimal("10.5"),
            "huge": 2**64 if i == 1 else i,
        }
        for i in range(ROWS)
    ]
    bulk, plain = _store_bulk_and_ordinary(
        make_engine(db_path),
        {"ref": Numeric(38, 0), "amount": Numeric(18, 4), "huge": HugeInteger},
        rows,
    )
    assert bulk == plain
    assert bulk[1] == (1, 10**19 + 1, decimal.Decimal("0.1234"), 2**64)


def test_ints_and_floats_in_nested_text_fields_store_like_ordinary_inserts(
    make_engine: EngineFactory, db_path: Path
) -> None:
    """Arrow infers one type per nested field, which stored 1 and True as "1.0"."""
    import numpy as np

    from ...datatypes import Struct

    rows = [
        {
            "id": i,
            "tags": [1] if i % 3 == 0 else np.array([1.5]) if i % 3 else [True],
            "doc": {"a": True if i % 2 else 2.5},
        }
        for i in range(ROWS)
    ]
    bulk, plain = _store_bulk_and_ordinary(
        make_engine(db_path),
        {"tags": sqlalchemy.ARRAY(String), "doc": Struct({"a": String})},
        rows,
    )
    assert bulk == plain
    assert bulk[0] == (0, ["1"], {"a": "2.5"})
    assert bulk[1] == (1, ["1.5"], {"a": "true"})


@pytest.mark.parametrize(
    "shape", ["scalar", "list", "struct", "bytearray", "memoryview"]
)
def test_bytes_and_strings_in_text_fields_store_like_ordinary_inserts(
    make_engine: EngineFactory, db_path: Path, shape: str
) -> None:
    from ...datatypes import Struct

    column_type: Any = String
    source = "café\\path"
    value: Any = source.encode()
    if shape == "list":
        column_type = sqlalchemy.ARRAY(String)
        values = [[source], [value]]
    elif shape == "struct":
        column_type = Struct({"field": String})
        values = [{"field": source}, {"field": value}]
    else:
        binary = {"scalar": bytes, "bytearray": bytearray, "memoryview": memoryview}[
            shape
        ]
        values = [source, binary(value)]

    engine = make_engine(db_path)
    rows = [{"id": i, "label": item} for i, item in enumerate(values)]
    bulk, plain = _store_bulk_and_ordinary(
        engine.execution_options(duckdb_copy_threshold=2), {"label": column_type}, rows
    )
    assert bulk == plain
    assert bulk[0][1] == values[0]


def test_small_pandas_batch_loads_through_the_fast_path(
    make_engine: EngineFactory, db_path: Path, register_calls: List[bool]
) -> None:
    """Below pandas_analyze_sample rows the setting is read but not changed.
    DuckDB 2.0 refused register() after that read until its result was
    finished."""
    engine = make_engine(db_path)
    metadata = MetaData()
    table = Table(
        "t",
        metadata,
        Column("id", Integer),
        Column("ref", Numeric(38, 0)),
        Column("label", String),
    )
    rows = [{"id": i, "ref": 10**19 + i, "label": f"r{i}"} for i in range(10)]
    with engine.begin() as conn:
        metadata.create_all(conn)
        conn.execution_options(duckdb_copy_threshold=1).execute(insert(table), rows)
    with engine.connect() as conn:
        stored = conn.execute(select(table).order_by(table.c.id)).all()
        sample = conn.execute(text("SELECT current_setting('pandas_analyze_sample')"))
        assert sample.scalar_one() == 1000
    assert register_calls == [True]
    assert [tuple(row) for row in stored] == [tuple(r.values()) for r in rows]


def test_numeric_lists_and_structs_mixing_ints_and_floats_keep_the_fast_path(
    make_engine: EngineFactory, db_path: Path, register_calls: List[bool]
) -> None:
    from ...datatypes import Struct

    rows = [
        {"id": i, "xs": [i, 0.5] if i % 2 else [i], "point": {"x": i, "y": 0.5}}
        for i in range(ROWS)
    ]
    bulk, plain = _store_bulk_and_ordinary(
        make_engine(db_path),
        {
            "xs": sqlalchemy.ARRAY(sqlalchemy.Float),
            "point": Struct({"x": sqlalchemy.Float, "y": sqlalchemy.Float}),
        },
        rows,
    )
    assert register_calls == [True]
    assert bulk == plain
