"""Results read after their connection was rolled back, closed or pooled again.

Great Expectations, for one, returns a result from a ``with engine.connect()``
block and fetches its rows afterwards. Drivers with client-side cursors allow
that, so rows must never go missing without an error.
"""

from pathlib import Path
from typing import Any

import duckdb
import pytest
from packaging.version import Version
from sqlalchemy import text
from sqlalchemy.engine import URL
from sqlalchemy.exc import InvalidRequestError
from sqlalchemy.pool import NullPool

from duckdb_sqlalchemy._dbapi import RELEASED_RESULT_ROW_LIMIT

from .conftest import EngineFactory


@pytest.mark.parametrize(
    "options",
    [
        {},
        {"poolclass": NullPool},
        {"poolclass": NullPool, "pool_reset_on_return": None},
        {"isolation_level": "AUTOCOMMIT"},
    ],
    ids=["pooled", "null-pool", "no-reset", "autocommit"],
)
def test_result_is_readable_after_its_connection_closes(
    db_path: Path, make_engine: EngineFactory, options: Any
) -> None:
    engine = make_engine(db_path, **options)
    with engine.connect() as conn:
        result = conn.execute(text("SELECT i FROM range(3) AS t(i) ORDER BY i"))
        assert result.fetchone() == (0,)
    # The next checkout must not disturb the rows kept for the first one.
    with engine.connect() as conn:
        assert conn.execute(text("SELECT 42")).scalar() == 42
    assert result.keys() == ["i"]
    assert result.fetchall() == [(1,), (2,)]


def test_result_is_readable_after_a_rollback(
    db_path: Path, make_engine: EngineFactory
) -> None:
    with make_engine(db_path).connect() as conn:
        conn.execute(text("CREATE TABLE t (i INTEGER)"))
        conn.commit()
        result = conn.execute(text("INSERT INTO t VALUES (1), (2) RETURNING i"))
        conn.rollback()
        assert result.fetchall() == [(1,), (2,)]
        assert conn.execute(text("SELECT count(*) FROM t")).scalar() == 0


def test_quack_result_is_readable_after_its_connection_closes(
    quack_server: URL, make_engine: EngineFactory
) -> None:
    with make_engine(quack_server).connect() as conn:
        result = conn.execute(text("SELECT name FROM ducks ORDER BY id"))
    assert result.fetchall() == [("Huey",), ("Dewey",), ("Louie",)]


def test_released_result_at_the_row_limit_is_complete(
    db_path: Path, make_engine: EngineFactory
) -> None:
    with make_engine(db_path).connect() as conn:
        result = conn.execute(text(f"SELECT * FROM range({RELEASED_RESULT_ROW_LIMIT})"))
    assert len(result.fetchall()) == RELEASED_RESULT_ROW_LIMIT


@pytest.mark.parametrize("fetch", ["fetchone", "fetchmany", "fetchall"])
def test_released_result_over_the_row_limit_raises(
    db_path: Path, make_engine: EngineFactory, fetch: str
) -> None:
    engine = make_engine(db_path)
    rows = RELEASED_RESULT_ROW_LIMIT + 1
    with engine.connect() as conn:
        result = conn.execute(text(f"SELECT * FROM range({rows})"))
    with pytest.raises(InvalidRequestError, match="Read the rows before"):
        getattr(result, fetch)()
    with engine.connect() as conn:
        assert conn.execute(text("SELECT 42")).scalar() == 42


def test_unread_arrow_statement_raises_instead_of_running_again(
    db_path: Path, make_engine: EngineFactory
) -> None:
    pytest.importorskip("pyarrow")
    engine = make_engine(db_path)
    with engine.connect().execution_options(duckdb_arrow=True) as conn:
        result = conn.execute(text("SELECT * FROM range(3)"))
    cursor: Any = result.cursor
    try:
        rows = cursor.fetchall()
    except InvalidRequestError as exc:
        assert "Read the rows before" in str(exc)
    else:
        # DuckDB 1.x runs these statements through the ordinary DB-API path.
        assert rows == [(0,), (1,), (2,)]


@pytest.mark.skipif(
    Version(duckdb.__version__) < Version("2.0.0"),
    reason="DuckDB 1.x raises this error from execute()",
)
def test_failed_read_on_release_still_ends_the_transaction(
    db_path: Path, make_engine: EngineFactory
) -> None:
    engine = make_engine(db_path)
    with engine.connect() as conn:
        # Streams many good rows, then fails while the rest is being read.
        result = conn.execute(
            text(
                "SELECT CASE WHEN i < 8000 THEN i ELSE error('boom')::BIGINT END, "
                "repeat('x', 5000) FROM range(9000) AS t(i)"
            )
        )
        assert result.fetchone()[0] == 0
    with pytest.raises(InvalidRequestError, match="could not be read"):
        result.fetchall()
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE after_failure (i INTEGER)"))
