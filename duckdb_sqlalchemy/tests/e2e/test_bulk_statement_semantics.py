"""SQLAlchemy INSERT semantics must survive the bulk registration threshold."""

from pathlib import Path
from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy import Column, Integer, MetaData, Table, bindparam, event, select, text
from sqlalchemy.engine import Engine

from .conftest import EngineFactory


def _engine(make_engine: EngineFactory, db_path: Path, batched: bool) -> Engine:
    if sa.__version__.startswith("1."):
        if batched:
            pytest.skip("insertmanyvalues requires SQLAlchemy 2")
        return make_engine(db_path)
    return make_engine(db_path, use_insertmanyvalues=batched)


@pytest.mark.parametrize("batched", [False, True])
@pytest.mark.parametrize("threshold", [0, 2])
def test_bulk_from_select_preserves_projection_filter_and_cardinality(
    make_engine: EngineFactory, db_path: Path, batched: bool, threshold: int
) -> None:
    engine = _engine(make_engine, db_path, batched)
    dest = Table("dest", MetaData(), Column("n", Integer), Column("amount", Integer))
    # A bind named like a real column used to turn the whole SELECT into
    # a direct write to n, even though only amount is a destination.
    n = bindparam("n", type_=Integer)
    source = (
        select(n + sa.literal_column("100"))
        .select_from(text("range(3)"))
        .where(n > sa.literal_column("1"))
    )
    stmt = dest.insert().from_select(["amount"], source)
    with engine.begin() as conn:
        dest.create(conn)
        conn.execution_options(duckdb_copy_threshold=threshold).execute(
            stmt, [{"n": 1}, {"n": 2}]
        )
    with engine.connect() as conn:
        assert conn.execute(select(dest)).all() == [(None, 102)] * 3


@pytest.mark.parametrize("batched", [False, True])
@pytest.mark.parametrize("change", ["target", "replace", "inplace"])
def test_bulk_insert_respects_cursor_event_changes(
    make_engine: EngineFactory, db_path: Path, batched: bool, change: str
) -> None:
    if change == "inplace" and sa.__version__.startswith("1."):
        pytest.skip("SQLAlchemy 1.4 delivers an immutable tuple of parameter sets")
    engine = _engine(make_engine, db_path, batched)
    meta = MetaData()
    original = Table("original", meta, Column("n", Integer))
    redirected = Table("redirected", meta, Column("n", Integer))
    meta.create_all(engine)
    with engine.begin() as conn:

        @event.listens_for(conn, "before_cursor_execute", retval=True)
        def change_insert(
            connection: Any,
            cursor: Any,
            statement: str,
            values: Any,
            context: Any,
            many: bool,
        ) -> tuple[str, Any]:
            if many and context.isinsert:
                if change == "target":
                    statement = statement.replace("original", "redirected")
                elif change == "replace":
                    values = [(31,), (32,)]
                else:
                    values[:] = [(31,), (32,)]
            return statement, values

        conn.execution_options(duckdb_copy_threshold=2).execute(
            original.insert(), [{"n": 1}, {"n": 2}]
        )
    with engine.connect() as conn:
        assert conn.execute(select(original).order_by(original.c.n)).all() == (
            [] if change == "target" else [(31,), (32,)]
        )
        assert conn.execute(select(redirected).order_by(redirected.c.n)).all() == (
            [(1,), (2,)] if change == "target" else []
        )


def test_bulk_insert_respects_dialect_event_and_rollback(
    make_engine: EngineFactory, db_path: Path
) -> None:
    engine = _engine(make_engine, db_path, batched=True)
    dest = Table("dest", MetaData(), Column("n", Integer))
    dest.create(engine)

    @event.listens_for(engine, "do_executemany")
    def adjust(cursor: Any, statement: str, values: Any, context: Any) -> None:
        if context.isinsert:
            values[:] = [(value + 10,) for (value,) in values]

    with engine.connect() as conn:
        conn.execution_options(duckdb_copy_threshold=2).execute(
            dest.insert(), [{"n": 1}, {"n": 2}]
        )
        assert conn.execute(select(dest).order_by(dest.c.n)).all() == [(11,), (12,)]
        conn.rollback()
    with engine.connect() as conn:
        assert conn.execute(select(dest)).all() == []
