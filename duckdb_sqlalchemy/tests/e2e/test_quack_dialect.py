"""End-to-end tests for duckdb+quack:// URLs against the shared Quack server."""

import pytest
from sqlalchemy import text
from sqlalchemy.pool import NullPool, QueuePool

from .conftest import QUACK_TEST_TOKEN, EngineFactory


def _quack_url(quack_server: str) -> str:
    host_port = quack_server.removeprefix("quack:")
    return f"duckdb+quack://:{QUACK_TEST_TOKEN}@{host_port}"


def test_connect_reads_demo_table(
    quack_server: str, make_engine: EngineFactory
) -> None:
    engine = make_engine(_quack_url(quack_server))
    with engine.connect() as conn:
        names = conn.execute(text("SELECT name FROM quack_demo.ducks ORDER BY id"))
        assert names.scalars().all() == ["Huey", "Dewey", "Louie"]


def test_bound_parameters_reach_the_server(
    quack_server: str, make_engine: EngineFactory
) -> None:
    engine = make_engine(_quack_url(quack_server))
    with engine.connect() as conn:
        name = conn.execute(
            text("SELECT name FROM quack_demo.ducks WHERE id = :id"), {"id": 2}
        )
        assert name.scalar_one() == "Dewey"


def test_executemany_inserts_every_row(
    quack_server: str, make_engine: EngineFactory
) -> None:
    engine = make_engine(_quack_url(quack_server))
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE quack_demo.geese (id INTEGER, name VARCHAR)"))
    try:
        with engine.begin() as conn:
            conn.execute(
                text("INSERT INTO quack_demo.geese VALUES (:id, :name)"),
                [{"id": 1, "name": "Gus"}, {"id": 2, "name": "O'Goose"}],
            )
        with engine.connect() as conn:
            rows = conn.execute(
                text("SELECT id, name FROM quack_demo.geese ORDER BY id")
            ).all()
        assert [tuple(row) for row in rows] == [(1, "Gus"), (2, "O'Goose")]
    finally:
        with engine.begin() as conn:
            conn.execute(text("DROP TABLE IF EXISTS quack_demo.geese"))


def test_engine_uses_queue_pool(
    quack_server: str, make_engine: EngineFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("DUCKDB_SQLALCHEMY_POOL", raising=False)
    engine = make_engine(_quack_url(quack_server))
    assert type(engine.pool) is QueuePool
    with engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM quack_demo.ducks")).scalar() == 3


def test_pool_override_still_applies(
    quack_server: str, make_engine: EngineFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("DUCKDB_SQLALCHEMY_POOL", raising=False)
    engine = make_engine(f"{_quack_url(quack_server)}?pool=null")
    assert type(engine.pool) is NullPool
    with engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM quack_demo.ducks")).scalar() == 3


def test_failed_block_rolls_back_on_server(
    quack_server: str, make_engine: EngineFactory
) -> None:
    engine = make_engine(_quack_url(quack_server))
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE quack_demo.swans (id INTEGER)"))
    try:
        with pytest.raises(RuntimeError):
            with engine.begin() as conn:
                conn.execute(text("INSERT INTO quack_demo.swans VALUES (1)"))
                raise RuntimeError("boom")
        with engine.connect() as conn:
            count = conn.execute(text("SELECT count(*) FROM quack_demo.swans"))
            assert count.scalar() == 0
    finally:
        with engine.begin() as conn:
            conn.execute(text("DROP TABLE IF EXISTS quack_demo.swans"))
