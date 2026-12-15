"""Fixtures for end-to-end tests: real engines on real files, always disposed."""

import secrets
from pathlib import Path
from typing import Any, Callable, Generator, List

import pytest
import sqlalchemy
from sqlalchemy import create_engine
from sqlalchemy.engine import URL, Engine

EngineFactory = Callable[..., Engine]


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / "app.duckdb"


@pytest.fixture
def make_engine() -> Generator[EngineFactory, None, None]:
    engines: List[Engine] = []

    def factory(url: Any, **kwargs: Any) -> Engine:
        if isinstance(url, Path):
            url = f"duckdb:///{url.as_posix()}"
        if sqlalchemy.__version__.startswith("1."):
            # Run the shared transaction tests with the 2.x Connection API.
            # Superset itself uses 1.4's legacy mode.
            kwargs.setdefault("future", True)
        engine = create_engine(url, **kwargs)
        engines.append(engine)
        return engine

    yield factory
    for engine in engines:
        engine.dispose()


@pytest.fixture(scope="session")
def quack_server(
    tmp_path_factory: pytest.TempPathFactory,
) -> Generator[URL, None, None]:
    """Serve a real file alongside a different default catalog on loopback."""
    duckdb = pytest.importorskip("duckdb", minversion="2.0.0")
    db_file = tmp_path_factory.mktemp("quack") / "quack_demo.duckdb"
    token = secrets.token_urlsafe(24) + "'@/"
    with duckdb.connect() as server:
        server.execute("ATTACH ? AS quack_demo", [str(db_file)])
        server.execute("CREATE TABLE quack_demo.ducks (id INTEGER, name VARCHAR)")
        server.execute(
            "INSERT INTO quack_demo.ducks VALUES (1, 'Huey'), (2, 'Dewey'), (3, 'Louie')"
        )
        server.execute('ATTACH \':memory:\' AS "odd"" catalog"')
        server.execute("CREATE SCHEMA only_a_schema")
        uri = server.execute(
            "CALL quack_serve(?, token = ?)", ["quack:127.0.0.1:0", token]
        ).fetchone()[0]
        try:
            yield URL.create(
                "duckdb+quack",
                username="",
                password=token,
                host="127.0.0.1",
                port=int(uri.rsplit(":", 1)[1]),
                database="quack_demo",
            )
        finally:
            server.execute("CALL quack_stop(?)", [uri])
