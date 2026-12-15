"""Remote session loss and TLS checks using disposable loopback servers."""

import secrets
from collections.abc import Iterator
from contextlib import contextmanager
from multiprocessing import get_context
from multiprocessing.connection import Connection as Pipe
from pathlib import Path

import pytest
from sqlalchemy import exc, text
from sqlalchemy.engine import URL
from sqlalchemy.pool import QueuePool

from .conftest import EngineFactory

duckdb = pytest.importorskip("duckdb", minversion="2.0.0")


def _serve(path: Path, port: int, pipe: Pipe) -> None:
    with pipe, duckdb.connect(str(path)) as server:
        token = pipe.recv()
        row = server.execute(
            "CALL quack_serve(?, token = ?)", [f"quack:127.0.0.1:{port}", token]
        ).fetchone()
        assert row
        pipe.send(int(row[0].rsplit(":", 1)[1]))
        pipe.recv()


@contextmanager
def _server(path: Path, token: str, port: int = 0) -> Iterator[URL]:
    # Stopping the listener leaves accepted connections alive. To test a
    # real interruption, stop the entire child while a transaction is open.
    ctx = get_context("spawn")
    parent, child = ctx.Pipe()
    with parent:
        process = ctx.Process(target=_serve, args=(path, port, child))
        process.start()
        child.close()
        try:
            parent.send(token)
            assert parent.poll(60), "Quack startup timed out"
            yield URL.create(
                "duckdb+quack",
                username="",
                password=token,
                host="127.0.0.1",
                port=parent.recv(),
                database=path.stem,
            )
        finally:
            process.kill()
            process.join(timeout=10)
            assert not process.is_alive()


@pytest.mark.parametrize("failure", ["execute", "commit", "restart"])
def test_connection_loss_does_not_replay_writes(
    db_path: Path, make_engine: EngineFactory, failure: str
) -> None:
    token = secrets.token_urlsafe(27)
    with _server(db_path, token) as url:
        engine = make_engine(
            url,
            hide_parameters=True,
            poolclass=QueuePool,
            pool_size=1,
            max_overflow=0,
            execution_options={"duckdb_retry_count": 1},
        )
        with engine.begin() as writer:
            writer.exec_driver_sql("CREATE TABLE entries (id INTEGER)")
            writer.exec_driver_sql("INSERT INTO entries VALUES (1)")
        conn = engine.connect()
        conn.exec_driver_sql("INSERT INTO entries VALUES (2)")
        query = text("SELECT :n")
        assert conn.scalar(query, {"n": 3}) == 3

    def assert_lost() -> None:
        with conn, pytest.raises(exc.DBAPIError) as lost:
            if failure == "commit":
                conn.commit()
            else:
                conn.scalar(query, {"n": 4})
        assert lost.value.connection_invalidated

    if failure != "restart":
        assert_lost()
    assert url.port
    with _server(db_path, token, url.port):
        if failure == "restart":
            assert_lost()
        with engine.connect() as fresh:
            assert fresh.exec_driver_sql("SELECT id FROM entries").all() == [(1,)]
        engine.dispose()


def test_pinned_tls(
    quack_server: URL, tmp_path: Path, make_engine: EngineFactory
) -> None:
    with duckdb.connect() as server:
        keys = server.execute(
            "CALL quack_generate_keys(directory=?)", [str(tmp_path)]
        ).fetchone()
        assert keys
        cert, key, fingerprint, _ = keys
        address = server.execute(
            "CALL quack_serve(?, token=?, disable_ssl=false, ssl_cert_file=?, ssl_key_file=?)",
            ["quack:127.0.0.1:0", quack_server.password, cert, key],
        ).fetchone()
        assert address
        uri = address[0]
        try:
            url = quack_server.set(
                port=int(uri.rsplit(":", 1)[1]),
                database="",
                query={"ssl_fingerprint": fingerprint},
            )
            bad_pin = ("0" if fingerprint[0] != "0" else "1") + fingerprint[1:]
            with pytest.raises(exc.DBAPIError, match="certificate"):
                make_engine(
                    url.update_query_dict({"ssl_fingerprint": bad_pin})
                ).connect()
            with make_engine(url).connect() as conn:
                assert conn.scalar(text("SELECT :value"), {"value": 21}) == 21
        finally:
            server.execute("CALL quack_stop(?)", [uri])
