"""Fixtures for end-to-end tests: real engines on real files, always disposed."""

import socket
from pathlib import Path
from typing import Any, Callable, Generator, List

import pytest
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

EngineFactory = Callable[..., Engine]

QUACK_TEST_TOKEN = "my_token"


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / "app.duckdb"


@pytest.fixture
def make_engine() -> Generator[EngineFactory, None, None]:
    engines: List[Engine] = []

    def factory(url: Any, **kwargs: Any) -> Engine:
        if isinstance(url, Path):
            url = f"duckdb:///{url.as_posix()}"
        engine = create_engine(url, **kwargs)
        engines.append(engine)
        return engine

    yield factory
    for engine in engines:
        engine.dispose()


@pytest.fixture(scope="session")
def quack_server(
    tmp_path_factory: pytest.TempPathFactory,
) -> Generator[str, None, None]:
    """Start one Quack server for the test session, plus a demo database file.

    The demo file, ``quack_demo.duckdb``, has one table:

        ducks(id INTEGER, name VARCHAR)
            1, 'Huey'
            2, 'Dewey'
            3, 'Louie'

    The server attaches it as ``quack_demo``, so clients name that database in
    the URL. Yields the ``quack:host:port`` URI. The token is QUACK_TEST_TOKEN.
    """
    duckdb = pytest.importorskip("duckdb", minversion="2.0.0")
    db_file = tmp_path_factory.mktemp("quack") / "quack_demo.duckdb"
    with duckdb.connect(str(db_file)) as setup:
        setup.execute("CREATE TABLE ducks (id INTEGER, name VARCHAR)")
        setup.execute(
            "INSERT INTO ducks VALUES (1, 'Huey'), (2, 'Dewey'), (3, 'Louie')"
        )

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        uri = f"quack:127.0.0.1:{sock.getsockname()[1]}"
    server = duckdb.connect()
    try:
        server.execute("ATTACH ? AS quack_demo", [str(db_file)])
        server.execute("CALL quack_serve(?, token = ?)", [uri, QUACK_TEST_TOKEN])
        yield uri
        server.execute("CALL quack_stop(?)", [uri])
    finally:
        server.close()
