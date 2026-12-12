"""Reproducible timings, memory and exact-value checks in fresh worker processes."""

import argparse
import importlib.metadata
import json
import platform
import statistics
import subprocess
import sys
import time
import tracemalloc
from pathlib import Path
from typing import Any

CASES = [
    "startup",
    "native_insert",
    "core_insert",
    "copy_rows",
    "arrow_returning",
    "bulk_insert",
    "arrow_insert",
    "pandas_insert",
    "tuple_read",
    "arrow_read",
    "batch_read",
    "reflection",
    "schema_reflection",
]


def _stop_tracing() -> int | None:
    if not tracemalloc.is_tracing():
        return None
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    return peak


def worker(
    case: str, rows: int, baseline: bool = False, *, trace_memory: bool = True
) -> dict[str, Any]:
    if case == "startup":
        if trace_memory:
            tracemalloc.start()
        started = time.perf_counter()
        from sqlalchemy import create_engine, text

        import duckdb_sqlalchemy

        engine = create_engine("duckdb:///:memory:")
        with engine.connect() as connection:
            assert connection.execute(text("SELECT 1")).scalar_one() == 1
        engine.dispose()
        seconds = time.perf_counter() - started
        python_peak = _stop_tracing()
        return {"case": case, "seconds": seconds, "python_peak_bytes": python_peak}

    import pandas as pd
    import pyarrow as pa
    from sqlalchemy import (
        Column,
        Integer,
        MetaData,
        String,
        Table,
        create_engine,
        event,
        inspect,
        text,
    )

    import duckdb_sqlalchemy
    from duckdb_sqlalchemy._bulk_insert import build_bulk_insert_dataframe

    start_value = 2**53 + 1
    engine = create_engine(
        "duckdb:///:memory:", connect_args={"config": {"threads": 2}}
    )
    table = Table(
        "benchmark_data", MetaData(), Column("id", Integer), Column("value", String)
    )
    parameters = [(start_value + i, f"value-{i}") for i in range(rows)]
    arrow_table = pa.table(
        {"id": [row[0] for row in parameters], "value": [row[1] for row in parameters]}
    )
    query_count = 0

    def count_query(*args: Any) -> None:
        nonlocal query_count
        query_count += 1

    event.listen(engine, "before_cursor_execute", count_query)
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "CREATE TABLE benchmark_data(id BIGINT, value VARCHAR)"
        )
        if case.endswith("read"):
            connection.exec_driver_sql(
                "INSERT INTO benchmark_data SELECT ? + i, 'value-' || i FROM range(?) AS t(i)",
                (start_value, rows),
            )
        if case == "reflection":
            for index in range(100):
                connection.exec_driver_sql(
                    f"CREATE TABLE reflection_{index}(id INTEGER)"
                )
        if case == "schema_reflection":
            for index in range(50):
                connection.exec_driver_sql(
                    f"CREATE TABLE Parent{index}(ID INTEGER PRIMARY KEY)"
                )
                connection.exec_driver_sql(
                    f"CREATE TABLE Child{index}(p INTEGER REFERENCES parent{index}(id), Val INTEGER)"
                )
                connection.exec_driver_sql(
                    f"CREATE INDEX idx{index} ON child{index}(val)"
                )
        query_count = 0
        if trace_memory:
            tracemalloc.start()
        started = time.perf_counter()
        if case == "native_insert":
            native = connection.connection.dbapi_connection
            native.executemany("INSERT INTO benchmark_data VALUES (?, ?)", parameters)
        elif case in {"core_insert", "bulk_insert"}:
            connection.execution_options(
                duckdb_copy_threshold=0 if case == "core_insert" else 1
            ).execute(
                table.insert(), [{"id": row[0], "value": row[1]} for row in parameters]
            )
        elif case == "copy_rows":
            duckdb_sqlalchemy.copy_from_rows(connection, table, parameters)
        elif case == "arrow_returning":
            result = connection.execute(
                table.insert()
                .returning(table.c.id, table.c.value)
                .execution_options(duckdb_arrow=True),
                [{"id": row[0], "value": row[1]} for row in parameters],
            )
            assert result.rowcount == rows
            assert result.arrow.equals(arrow_table)
        elif case == "arrow_insert":
            duckdb_sqlalchemy.insert_from_arrow(connection, table, arrow_table)
        elif case == "pandas_insert":
            frame = build_bulk_insert_dataframe(parameters, ["id", "value"])
            assert isinstance(frame, pd.DataFrame)
            native = connection.connection.dbapi_connection
            native.register("benchmark_frame", frame)
            try:
                connection.exec_driver_sql(
                    "INSERT INTO benchmark_data SELECT * FROM benchmark_frame"
                )
            finally:
                native.unregister("benchmark_frame")
        elif case == "tuple_read":
            actual = connection.execute(text("SELECT * FROM benchmark_data")).all()
            assert len(actual) == rows and actual[0][0] == start_value
        elif case == "arrow_read":
            actual = (
                connection.execution_options(duckdb_arrow=True)
                .execute(text("SELECT * FROM benchmark_data"))
                .arrow
            )
            assert (
                actual.num_rows == rows and actual.column(0)[0].as_py() == start_value
            )
        elif case == "batch_read":
            result = connection.execution_options(duckdb_arrow=True).execute(
                text("SELECT * FROM benchmark_data")
            )
            count = 0
            with result.batches(2048) as reader:
                for batch in reader:
                    if count == 0:
                        assert batch.column(0)[0].as_py() == start_value
                    assert batch.num_rows <= 2048
                    count += batch.num_rows
            assert count == rows
        elif case == "schema_reflection":
            inspector = inspect(connection)
            columns = inspector.get_multi_columns()
            foreign_keys = inspector.get_multi_foreign_keys()
            indexes = inspector.get_multi_indexes()
            assert len(columns) == len(foreign_keys) == len(indexes) == 101
            for index in range(50):
                key = (None, f"Child{index}")
                assert indexes[key][0]["column_names"] == ["Val"]
                assert foreign_keys[key][0]["referred_table"] == f"Parent{index}"
                assert foreign_keys[key][0]["referred_columns"] == ["ID"]
        else:
            names = [f"reflection_{i}" for i in range(100)] + ["absent"]
            reflected = dict(connection.dialect.has_multi_table(connection, names))
            assert all(reflected[(None, name)] for name in names[:-1])
            assert not reflected[(None, "absent")]
            if not baseline:
                assert query_count <= 2, query_count
        seconds = time.perf_counter() - started
        python_peak = _stop_tracing()
        measured_queries = query_count
        if not case.endswith("read") and not case.endswith("reflection"):
            assert connection.execution_options(duckdb_arrow=False).exec_driver_sql(
                "SELECT count(*), min(id), max(id), sum(id) FROM benchmark_data"
            ).one() == (
                rows,
                start_value,
                start_value + rows - 1,
                rows * start_value + rows * (rows - 1) // 2,
            )
    engine.dispose()
    try:
        import resource

        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        peak_rss_bytes = rss if sys.platform == "darwin" else rss * 1024
    except ImportError:
        peak_rss_bytes = None
    return {
        "case": case,
        "rows": rows,
        "seconds": seconds,
        "rows_per_second": rows / seconds,
        "python_peak_bytes": python_peak,
        "process_peak_rss_bytes": peak_rss_bytes,
        "query_count": measured_queries,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=100000)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--worker", choices=CASES)
    parser.add_argument("--cases", nargs="+", choices=CASES, default=CASES)
    parser.add_argument("--baseline", action="store_true")
    parser.add_argument(
        "--no-tracemalloc",
        action="store_true",
        help="Measure elapsed time without Python allocation tracing overhead.",
    )
    args = parser.parse_args()
    if args.rows <= 0 or args.repeats <= 0:
        parser.error("rows and repeats must be positive")
    if args.worker:
        print(
            json.dumps(
                worker(
                    args.worker,
                    args.rows,
                    args.baseline,
                    trace_memory=not args.no_tracemalloc,
                )
            )
        )
        return
    results = []
    for case in args.cases:
        samples = []
        for _ in range(args.repeats):
            completed = subprocess.run(
                [
                    sys.executable,
                    str(Path(__file__).resolve()),
                    "--worker",
                    case,
                    "--rows",
                    str(args.rows),
                    *(["--baseline"] if args.baseline else []),
                    *(["--no-tracemalloc"] if args.no_tracemalloc else []),
                ],
                check=True,
                capture_output=True,
                text=True,
            )
            samples.append(json.loads(completed.stdout))
        results.append(
            {
                "case": case,
                "median_seconds": statistics.median(
                    sample["seconds"] for sample in samples
                ),
                "samples": samples,
            }
        )
    report = {
        "metadata": {
            "python": sys.version,
            "platform": platform.platform(),
            "machine": platform.machine(),
            "versions": {
                name: importlib.metadata.version(name)
                for name in [
                    "duckdb-sqlalchemy",
                    "duckdb",
                    "SQLAlchemy",
                    "pyarrow",
                    "pandas",
                ]
            },
            "baseline": args.baseline,
            "tracemalloc": not args.no_tracemalloc,
            "rows": args.rows,
            "repeats": args.repeats,
        },
        "results": results,
    }
    serialized = json.dumps(report, indent=2) + "\n"
    if args.output:
        args.output.write_text(serialized, encoding="utf-8")
    print(serialized, end="")


if __name__ == "__main__":
    main()
