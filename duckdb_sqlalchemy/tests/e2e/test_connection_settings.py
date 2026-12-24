"""Settings, extensions, filesystems and helper arguments on real connections."""

import json
import os
import warnings
from pathlib import Path
from typing import Any

import duckdb
import pytest
from packaging.version import Version
from sqlalchemy import exc, func, select, text
from sqlalchemy.pool import NullPool, QueuePool

import duckdb_sqlalchemy
from duckdb_sqlalchemy import (
    URL,
    create_engine_from_paths,
    create_motherduck_engine,
    table_function,
)
from duckdb_sqlalchemy.config import set_only_config
from duckdb_sqlalchemy.motherduck import append_query_to_database

from .conftest import EngineFactory


def _setting(connection: Any, name: str) -> Any:
    return connection.scalar(text(f"SELECT current_setting('{name}')"))


def test_filesystem_is_shared_by_every_pooled_connection(
    make_engine: EngineFactory, db_path: Path
) -> None:
    fsspec = pytest.importorskip("fsspec")
    memory = fsspec.filesystem("memory")
    engine = make_engine(db_path, connect_args={"register_filesystems": [memory]})
    with memory.open("/shared.csv", "wb") as handle:
        handle.write(b"a\n1\n")
    query = text("SELECT a FROM read_csv('memory:///shared.csv')")
    with engine.connect() as first, engine.connect() as second:
        assert first.scalar(query) == second.scalar(query) == 1


@pytest.mark.skipif(
    Version(duckdb.__version__) < Version("1.5"),
    reason="Earlier versions accept a second filesystem",
)
def test_other_filesystem_for_the_same_protocol_raises(
    make_engine: EngineFactory, tmp_path: Path
) -> None:
    fsspec = pytest.importorskip("fsspec")
    kind = type(fsspec.filesystem("memory"))
    one, two = (kind(skip_instance_cache=True) for _ in range(2))
    first, second = tmp_path / "1.db", tmp_path / "2.db"

    def open_with(path: Path, filesystem: Any) -> Any:
        options = {"register_filesystems": [filesystem]}
        return make_engine(path, connect_args=options).connect()

    # Each filesystem is registered somewhere, but not both in one database.
    with open_with(first, one), open_with(second, two), open_with(first, one):
        with pytest.raises(exc.DBAPIError, match="already been registered"):
            open_with(first, two)


def test_columns_must_be_a_list() -> None:
    with pytest.raises(TypeError, match=r"\['range'\]"):
        table_function("range", 3, columns="range")


def test_empty_pool_variable_is_ignored(
    make_engine: EngineFactory, db_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DUCKDB_SQLALCHEMY_POOL", "")
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert isinstance(make_engine(db_path).pool, QueuePool)


def test_locked_settings_must_match(make_engine: EngineFactory, db_path: Path) -> None:
    def open_with(**settings: Any) -> Any:
        config = {"memory_limit": "1GB", "lock_configuration": True, **settings}
        return make_engine(db_path, connect_args={"config": config}).connect()

    directories = [str(db_path.parent), str(db_path.parent / "sub")]
    with open_with(allowed_directories=directories):
        with open_with(allowed_directories=directories[::-1]) as connection:
            assert connection.scalar(text("SELECT 1")) == 1
        with pytest.raises(exc.DBAPIError, match="locked"):
            open_with(allowed_directories=directories[:1])


def test_settings_of_one_connection_apply_to_each_connection(
    make_engine: EngineFactory, db_path: Path
) -> None:
    with duckdb.connect(str(db_path)) as setup:
        setup.execute(
            "CREATE SCHEMA sales; CREATE TABLE sales.orders AS SELECT 7 AS id"
        )
    engine = make_engine(f"duckdb:///{db_path.as_posix()}?search_path=sales&threads=2")
    with engine.connect() as first, engine.connect() as second:
        for connection in (first, second):
            assert connection.scalar(text("SELECT id FROM orders")) == 7
            assert _setting(connection, "threads") == 2


def test_settings_of_a_running_database(
    make_engine: EngineFactory, tmp_path: Path
) -> None:
    engine = make_engine(
        "duckdb:///:memory:settings",
        connect_args={"config": {"allowed_directories": [str(tmp_path)]}},
    )
    with engine.connect() as first, engine.connect() as second:
        for connection in (first, second):
            directories = _setting(connection, "allowed_directories")
            assert tmp_path in map(Path, directories)


def test_invalid_setting_still_raises(make_engine: EngineFactory) -> None:
    engine = make_engine("duckdb://", connect_args={"config": {"threads": "many"}})
    with pytest.raises(exc.DBAPIError):
        engine.connect()


def test_setting_names_ignore_case(make_engine: EngineFactory, db_path: Path) -> None:
    duckdb.connect(str(db_path)).close()
    engine = make_engine(f"duckdb:///{db_path.as_posix()}?ACCESS_MODE=read_only")
    with engine.connect() as connection:
        assert _setting(connection, "access_mode").lower() == "read_only"


def test_lock_configuration_is_applied_after_other_settings(
    make_engine: EngineFactory, db_path: Path
) -> None:
    # allowed_paths needs a running database, so it is applied with SET.
    allowed = db_path.with_name("rows.csv").as_posix()
    engine = make_engine(
        db_path,
        connect_args={
            "config": {"lock_configuration": True, "allowed_paths": [allowed]}
        },
    )
    with engine.connect() as first, engine.connect() as second:
        for connection in (first, second):
            assert _setting(connection, "allowed_paths") == [allowed]
            assert _setting(connection, "lock_configuration") is True
    with engine.connect() as connection:
        with pytest.raises(exc.DBAPIError, match="locked"):
            connection.execute(text("SET threads = 1"))


def test_lock_configuration_keeps_a_search_path_on_each_connection(
    make_engine: EngineFactory, db_path: Path
) -> None:
    with duckdb.connect(str(db_path)) as setup:
        setup.execute("CREATE SCHEMA sales")
    engine = make_engine(
        f"duckdb:///{db_path.as_posix()}?lock_configuration=true&search_path=sales"
    )
    with engine.connect() as first, engine.connect() as second:
        for connection in (first, second):
            assert _setting(connection, "search_path") == "sales"
            assert _setting(connection, "lock_configuration") is True


def test_missing_extension_is_not_installed_when_autoinstall_is_off(
    make_engine: EngineFactory, tmp_path: Path
) -> None:
    engine = make_engine(
        "duckdb://",
        connect_args={
            "preload_extensions": ["spatial"],
            "config": {
                "extension_directory": str(tmp_path / "extensions"),
                "autoinstall_known_extensions": False,
            },
        },
    )
    # The empty directory proves that extension_directory reaches LOAD.
    with pytest.raises(exc.DBAPIError, match="spatial"):
        engine.connect()


def test_engine_from_paths_reads_paths_as_written(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    with pytest.raises(TypeError, match="list of databases"):
        create_engine_from_paths("shop.db")
    engine = create_engine_from_paths(["duckdb+duckdb_sqlalchemy:///shop.db"])
    with engine.begin() as connection:
        connection.execute(text("CREATE TABLE t AS SELECT 1 AS id"))
    engine.dispose()
    assert os.listdir(tmp_path) == ["shop.db"]


@pytest.mark.skipif(os.name == "nt", reason="'?' is not allowed in Windows file names")
def test_engine_from_paths_keeps_a_question_mark_in_a_path(tmp_path: Path) -> None:
    engine = create_engine_from_paths([tmp_path / "what?.db"])
    with engine.begin() as connection:
        connection.execute(text("CREATE TABLE t AS SELECT 1 AS id"))
    engine.dispose()
    assert os.listdir(tmp_path) == ["what?.db"]


def test_engine_from_paths_sends_motherduck_values_literally(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    opened = []

    def connect(database: str, **kwargs: Any) -> Any:
        opened.append(database)
        raise duckdb.IOException("not connecting in tests")

    database = append_query_to_database("md:db", {"session_name": "a+b%20c"})
    assert database is not None
    monkeypatch.setenv("MOTHERDUCK_TOKEN", "test")
    monkeypatch.setattr(duckdb_sqlalchemy._dialect.duckdb, "connect", connect)
    for path in (database, URL(database=database)):
        engine = create_engine_from_paths([path])
        with pytest.raises(exc.DBAPIError):
            engine.connect()
    assert opened == [database, database]


def test_url_encodes_a_session_context_mapping_as_json() -> None:
    url = URL(database="md:db", session_context={"tenant": "acme", "a": "b"})
    assert json.loads(str(url.query["session_context"])) == {"tenant": "acme", "a": "b"}


def test_motherduck_performance_defaults_respect_the_chosen_pool() -> None:
    engine = create_motherduck_engine(database="md:db", performance=True, pool="null")
    assert isinstance(engine.pool, NullPool)
    pool = QueuePool(lambda: None)  # type: ignore[arg-type, return-value]
    engine = create_motherduck_engine(database="md:db", performance=True, pool=pool)
    assert engine.pool is pool
    engine = create_motherduck_engine(database="md:db", performance=True)
    assert isinstance(engine.pool, QueuePool)


def test_table_function_accepts_paths_and_qualified_names(
    make_engine: EngineFactory, tmp_path: Path
) -> None:
    path = tmp_path / "rows.json"
    path.write_text('{"a": 1}\n{"a": 2}\n')
    engine = make_engine("duckdb://")
    with engine.connect() as connection:
        rows = table_function("read_json", path, columns=["a"])
        assert connection.scalar(select(func.sum(rows.c.a))) == 3
        connection.execute(text("CREATE SCHEMA s2"))
        connection.execute(
            text("CREATE MACRO s2.upto(n) AS TABLE SELECT range AS x FROM range(n)")
        )
        numbers = table_function("s2.upto", 3, columns=["x"])
        assert connection.execute(select(numbers.c.x)).scalars().all() == [0, 1, 2]


@pytest.mark.skipif(
    not hasattr(BaseException, "add_note"), reason="needs exception notes"
)
def test_catalog_conflict_has_its_own_hint(
    make_engine: EngineFactory, db_path: Path
) -> None:
    engine = make_engine(db_path)
    with engine.connect() as first, engine.connect() as second:
        first.execute(text("CREATE TABLE t (a INT)"))
        with pytest.raises(exc.DBAPIError) as error:
            second.execute(text("CREATE TABLE t (a INT)"))
    assert error.value.orig is not None
    assert "created, altered or dropped" in error.value.orig.__notes__[0]


@pytest.mark.parametrize(
    "extra", [{}, {"autoload_known_extensions": False}, {"lock_configuration": True}]
)
def test_settings_of_bundled_extensions(
    make_engine: EngineFactory, db_path: Path, extra: dict[str, Any]
) -> None:
    config = {"TimeZone": "America/Lima", "binary_as_string": True, "threads": 2}
    engine = make_engine(db_path, connect_args={"config": {**config, **extra}})
    # Each connection of the pool needs its own TimeZone.
    with engine.connect() as first, engine.connect() as second:
        for connection in (first, second):
            assert _setting(connection, "TimeZone") == "America/Lima"
            assert _setting(connection, "binary_as_string") is True
            assert _setting(connection, "threads") == 2
            local = text("SELECT CAST(TIMESTAMPTZ '2024-01-01 12:00:00+00' AS VARCHAR)")
            assert connection.scalar(local) == "2024-01-01 07:00:00-05"


def test_time_zone_in_the_url(make_engine: EngineFactory) -> None:
    engine = make_engine("duckdb:///:memory:?timezone=America/Lima")
    with engine.connect() as connection:
        assert _setting(connection, "TimeZone") == "America/Lima"


def test_query_log_path(make_engine: EngineFactory, tmp_path: Path) -> None:
    log = tmp_path / "it's 100%.log"
    engine = make_engine(
        "duckdb:///:memory:", connect_args={"config": {"log_query_path": str(log)}}
    )
    with engine.connect() as connection:
        connection.execute(text("SELECT 42 AS logged"))
    engine.dispose()
    assert "SELECT 42 AS logged" in log.read_text()


def test_motherduck_settings_stay_in_the_connect_call() -> None:
    error = duckdb.InvalidInputException("the icu extension needs to be loaded")
    settings = {"motherduck_token": "secret", "TimeZone": "America/Lima"}
    assert set_only_config(error, settings) == {"TimeZone"}
