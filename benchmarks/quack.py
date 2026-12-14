"""Check and time real proxied queries against a separate loopback server.

Run from a source checkout with the dialect installed:
    python benchmarks/quack.py --rows 100000 --repeat 9
    python benchmarks/quack.py --suite
Each read is compared to the same SQLAlchemy query on embedded DuckDB.
Timings include fetching all rows. Server setup and comparisons are untimed.
"""

import argparse
import datetime as dt
import json
import multiprocessing as mp
import os
import platform
import secrets
import statistics
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from multiprocessing.connection import Connection as Pipe
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import duckdb
import sqlalchemy as sa

SETUP = (
    "CREATE TABLE teams AS SELECT i AS id, 'name-' || i AS name, i % 4 AS region "
    "FROM range(64) t(i)",
    "CREATE TABLE events AS SELECT i AS id, i % 64 AS team_id, "
    "DATE '2025-01-01' + (i % 365)::INT AS day, "
    "((i * 41) % 10000)::DECIMAL(16, 2) AS amount FROM range({rows}) t(i)",
)


def serve(pipe: Pipe, path: str, rows: int) -> None:
    with pipe, duckdb.connect(path, config={"threads": 2}) as server:
        if rows:
            for ddl in SETUP:
                server.execute(ddl.format(rows=rows))
        token = secrets.token_urlsafe(24)
        address = server.execute(
            "CALL quack_serve(?, token = ?)", ["quack:127.0.0.1:0", token]
        ).fetchone()
        if address is None:
            raise RuntimeError("Quack server did not report its address")
        uri = address[0]
        try:
            pipe.send((int(uri.rsplit(":", 1)[1]), token))
            pipe.recv()
        finally:
            server.execute("CALL quack_stop(?)", [uri])


@contextmanager
def remote(rows: int) -> Iterator[sa.URL]:
    context = mp.get_context("spawn")
    parent, child = context.Pipe()
    with TemporaryDirectory() as directory, parent:
        server = context.Process(
            target=serve, args=(child, str(Path(directory) / "analytics.duckdb"), rows)
        )
        server.start()
        child.close()
        try:
            if not parent.poll(60):
                raise TimeoutError("Quack server did not start within 60 seconds")
            port, token = parent.recv()
            try:
                yield sa.URL.create(
                    "duckdb+quack",
                    username="",
                    password=token,
                    host="127.0.0.1",
                    port=port,
                    database="analytics",
                )
            finally:
                parent.send("stop")
        finally:
            server.join(timeout=10)
            if server.is_alive():
                server.terminate()
                server.join()
                raise RuntimeError("Quack server failed to stop")
            if server.exitcode:
                raise RuntimeError(f"Quack server exited with status {server.exitcode}")


def queries(rows: int) -> dict[str, tuple[Any, dict[str, Any]]]:
    return {
        "point": (
            sa.text("SELECT id, amount FROM events WHERE id = :id"),
            {"id": rows // 2},
        ),
        "join_group": (
            sa.text(
                "SELECT t.region, count(*), sum(e.amount) "
                "FROM events e JOIN teams t ON e.team_id = t.id "
                "WHERE e.day >= :since AND e.amount > :minimum "
                "GROUP BY t.region ORDER BY t.region"
            ),
            {"since": dt.date(2025, 2, 1), "minimum": 100},
        ),
        "dashboard": (
            sa.text(
                "SELECT t.name, sum(e.amount) AS total "
                "FROM events e JOIN teams t ON e.team_id = t.id "
                "WHERE t.name IN :names GROUP BY t.name ORDER BY total DESC, t.name LIMIT :k"
            ).bindparams(sa.bindparam("names", expanding=True)),
            {"names": [f"name-{i}" for i in range(32)], "k": 10},
        ),
        "window": (
            sa.text(
                "WITH ranked AS (SELECT id, team_id, row_number() OVER "
                "(PARTITION BY team_id ORDER BY amount DESC, id) AS r FROM events) "
                "SELECT team_id, id FROM ranked WHERE r <= :k ORDER BY team_id, r"
            ),
            {"k": 3},
        ),
        "fetch": (
            sa.text("SELECT id, day, amount FROM events WHERE id < :n ORDER BY id"),
            {"n": min(rows, 10000)},
        ),
    }


def measure(run: Callable[[], Any], expected: Any, repeat: int) -> float:
    samples = []
    for _ in range(repeat + 1):
        start = time.perf_counter_ns()
        actual = run()
        samples.append((time.perf_counter_ns() - start) / 1e6)
        if actual != expected:
            raise AssertionError("The remote result differs from the reference")
    return round(statistics.median(samples[1:]), 3)


def benchmark(rows: int, repeat: int) -> dict[str, float]:
    times: dict[str, float] = {}
    with (
        remote(rows) as url,
        sa.create_engine(
            "duckdb:///:memory:", poolclass=sa.pool.NullPool
        ).connect() as reference,
    ):
        engine = sa.create_engine(url, poolclass=sa.pool.NullPool)
        for ddl in SETUP:
            reference.exec_driver_sql(ddl.format(rows=rows))

        def connect() -> int:
            with engine.connect() as conn:
                return conn.exec_driver_sql("SELECT count(*) FROM events").scalar_one()

        times["connect_read_close"] = measure(connect, rows, repeat)
        with engine.connect() as conn:
            for name, (stmt, params) in queries(rows).items():
                expected = reference.execute(stmt, params).all()
                times[name] = measure(
                    lambda: conn.execute(stmt, params).all(), expected, repeat
                )
            times["reflection"] = measure(
                lambda: sorted(sa.inspect(conn).get_table_names()),
                ["events", "teams"],
                repeat,
            )
            conn.exec_driver_sql("CREATE TEMP TABLE writes (id INTEGER, name VARCHAR)")
            conn.commit()
            data = [{"id": i, "name": f"O'Goose {i} 🦆"} for i in range(100)]
            table = sa.table(
                "writes", sa.column("id", sa.Integer), sa.column("name", sa.String)
            )

            def write() -> Sequence[Any]:
                conn.execute(insert, data)
                result = conn.exec_driver_sql(
                    "SELECT id, name FROM writes ORDER BY id"
                ).all()
                conn.rollback()
                return result

            for mode, insert in (
                ("executemany_100", sa.text("INSERT INTO writes VALUES (:id, :name)")),
                ("core_insert_100", table.insert()),
            ):
                times[mode] = measure(
                    write, [(row["id"], row["name"]) for row in data], repeat
                )
            if conn.exec_driver_sql("SELECT count(*) FROM writes").scalar_one() != 0:
                raise AssertionError("Rollback left rows on the server")
    return times


def run_suite() -> int:
    """Run SQLAlchemy's dialect tests on an empty, disposable server."""
    import pytest

    os.environ["DUCKDB_SQLA_SUITE"] = "1"
    with remote(0) as url:
        # Keep the generated test credential out of process arguments.
        return pytest.main(
            [
                "-q",
                "duckdb_sqlalchemy/tests/sqlalchemy_suite",
                "--dburi",
                url.update_query_dict({"pool": "queue"}).render_as_string(
                    hide_password=False
                ),
                "-r",
                "fE",
                "-o",
                "strict_parametrization_ids=false",
            ]
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument("--repeat", type=int, default=9)
    parser.add_argument(
        "--suite",
        action="store_true",
        help="Run the upstream SQLAlchemy suite instead of timing queries",
    )
    args = parser.parse_args()
    if args.suite:
        raise SystemExit(run_suite())
    if args.rows < 365 or args.repeat < 1:
        parser.error("Use at least 365 rows and one repetition")
    print(
        json.dumps(
            {
                "python": platform.python_version(),
                "platform": platform.platform(),
                "duckdb": duckdb.__version__,
                "sqlalchemy": sa.__version__,
                "rows": args.rows,
                "repeat": args.repeat,
                "median_ms": benchmark(args.rows, args.repeat),
            },
            indent=2,
        )
    )
