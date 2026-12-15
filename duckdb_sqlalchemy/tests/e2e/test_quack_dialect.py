"""SQLAlchemy against a real Quack server, including session boundaries."""

import datetime as dt
import math
import uuid
from decimal import Decimal
from typing import Any, cast

import duckdb
import pytest
import sqlalchemy
from packaging.version import Version
from sqlalchemy import (
    Column,
    Integer,
    MetaData,
    String,
    Table,
    bindparam,
    exc,
    inspect,
    select,
    text,
)
from sqlalchemy.engine import URL
from sqlalchemy.orm import Session
from sqlalchemy.orm.exc import StaleDataError
from sqlalchemy.pool import NullPool, QueuePool

from duckdb_sqlalchemy.datatypes import Map

from .conftest import EngineFactory


def test_catalog_and_reflection(quack_server: URL, make_engine: EngineFactory) -> None:
    url = quack_server.update_query_dict(
        {"disable_ssl": "true", "client_id": "test-client"}
    )
    # Exercise SQLAlchemy's string URL parser with reserved password characters.
    engine = make_engine(url.render_as_string(hide_password=False))
    assert engine.driver == "quack"
    assert url.password is not None
    assert url.password not in repr(engine.dialect.create_connect_args(url))
    with engine.connect() as conn:
        assert (
            conn.exec_driver_sql("SELECT current_database()").scalar_one()
            == "quack_demo"
        )
        inspector = inspect(conn)
        assert "ducks" in inspector.get_table_names()
        assert inspector.has_table("ducks")
        assert [c["name"] for c in inspector.get_columns("ducks")] == ["id", "name"]
        ducks = Table("ducks", MetaData(), autoload_with=conn)
        stmt = (
            select(ducks.c.name)
            .where(ducks.c.id.in_(bindparam("ids", expanding=True)))
            .order_by(ducks.c.id)
        )
        assert conn.scalars(stmt, {"ids": [1, 3]}).all() == ["Huey", "Louie"]
        assert conn.scalars(stmt, {"ids": [2]}).all() == ["Dewey"]


def test_catalog_names_are_identifiers(
    quack_server: URL, make_engine: EngineFactory
) -> None:
    name = 'odd" catalog'
    with make_engine(quack_server.set(database=name)).connect() as conn:
        assert conn.exec_driver_sql("SELECT current_database()").scalar() == name
    with pytest.raises(exc.DBAPIError, match="missing_catalog"):
        make_engine(quack_server.set(database="missing_catalog")).connect()
    with pytest.raises(exc.DBAPIError, match="only_a_schema"):
        make_engine(quack_server.set(database="only_a_schema")).connect()
    with make_engine(quack_server.set(database="")).connect() as conn:
        assert conn.exec_driver_sql("SELECT current_database()").scalar() == "memory"
        assert (
            conn.exec_driver_sql("SELECT count(*) FROM quack_demo.ducks").scalar() == 3
        )


@pytest.mark.parametrize("level", ["READ COMMITTED", "AUTOCOMMIT"])
def test_pool_checkout_restores_remote_catalog(
    quack_server: URL,
    make_engine: EngineFactory,
    level: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("DUCKDB_SQLALCHEMY_POOL", raising=False)
    default = make_engine(quack_server, isolation_level=level)
    assert type(default.pool) is NullPool
    with default.connect() as conn:
        conn.exec_driver_sql("CREATE TEMP TABLE only_here AS SELECT 1")
    with default.connect() as conn:
        assert not inspect(conn).has_table("only_here")
    engine = make_engine(
        quack_server.update_query_dict({"pool": "queue"}),
        pool_size=1,
        max_overflow=0,
        isolation_level=level,
    )
    assert type(engine.pool) is QueuePool
    with engine.connect() as conn:
        original = conn.connection.driver_connection
        conn.exec_driver_sql("USE memory")
        conn.commit()
    with engine.connect() as conn:
        assert conn.connection.driver_connection is original
        assert conn.exec_driver_sql("SELECT count(*) FROM ducks").scalar() == 3
        conn.commit()
        # A caller with raw driver access can bypass SQLAlchemy. The next
        # borrower must get a fresh server connection even in AUTOCOMMIT.
        assert original is not None
        original.execute("DISCONNECT")
    with engine.connect() as conn:
        assert conn.connection.driver_connection is not original
        assert conn.exec_driver_sql("SELECT count(*) FROM ducks").scalar() == 3


def test_session_controls(quack_server: URL, make_engine: EngineFactory) -> None:
    with make_engine(quack_server).connect() as conn:
        for query in (
            "DISCONNECT",
            "/* x */; -- y\n DISCONNECT;",
            "CONNECT other",
            "SELECT 1; DISCONNECT",
        ):
            with pytest.raises(exc.InvalidRequestError):
                conn.exec_driver_sql(query)
        assert (
            conn.exec_driver_sql("SELECT 'x; DISCONNECT' FROM ducks LIMIT 1;").scalar()
            == "x; DISCONNECT"
        )
        assert conn.exec_driver_sql("SELECT count(*) FROM ducks").scalar() == 3


def test_visibility_across_connections(
    quack_server: URL, make_engine: EngineFactory
) -> None:
    engine = make_engine(quack_server)
    with engine.begin() as writer:
        writer.exec_driver_sql(
            "CREATE TABLE geese (id INTEGER PRIMARY KEY, name VARCHAR)"
        )
    stmt = text("INSERT INTO geese VALUES (:id, :name)")
    with engine.connect() as observer, engine.connect() as writer:
        writer.execute(stmt, [{"id": 1, "name": "Gus"}, {"id": 2, "name": "O'Goose"}])
        assert observer.exec_driver_sql("SELECT count(*) FROM geese").scalar() == 0
        observer.rollback()
        writer.commit()
        assert observer.exec_driver_sql("SELECT * FROM geese ORDER BY id").all() == [
            (1, "Gus"),
            (2, "O'Goose"),
        ]
        observer.rollback()
        writer.execute(stmt, {"id": 3, "name": "uncommitted"})
        writer.rollback()
        with pytest.raises(exc.IntegrityError):
            with writer.begin():
                writer.execute(
                    stmt, [{"id": 4, "name": "first"}, {"id": 1, "name": "duplicate"}]
                )
        assert observer.exec_driver_sql("SELECT count(*) FROM geese").scalar() == 2
        observer.rollback()
        writer.execution_options(isolation_level="AUTOCOMMIT")
        writer.execute(stmt, {"id": 5, "name": "auto"})
        writer.rollback()
        assert (
            observer.exec_driver_sql("SELECT name FROM geese WHERE id = 5").scalar_one()
            == "auto"
        )


def test_bound_counts_and_returning(
    quack_server: URL, make_engine: EngineFactory
) -> None:
    table = Table("counts", MetaData(), Column("id", Integer), Column("name", String))
    with make_engine(quack_server).begin() as conn:
        table.create(conn)
        conn.execution_options(
            duckdb_copy_threshold=1,
            insertmanyvalues_page_size=2,
            preserve_rowcount=True,
        )
        values = [{"id": i, "name": str(i)} for i in range(5)]
        inserted = conn.execute(table.insert(), values)
        if Version(sqlalchemy.__version__) >= Version("2.0.28"):
            assert inserted.rowcount == 5
        assert conn.exec_driver_sql("SELECT count(*) FROM counts").scalar_one() == 5
        assert (
            conn.execute(
                table.update().where(table.c.id == 1).values(name="one")
            ).rowcount
            == 1
        )
        assert conn.execute(table.delete().where(table.c.id == 21)).rowcount == 0
        result = conn.execute(
            text("/* change */ UPDATE counts SET name = :name WHERE id < :n;"),
            {"name": "new", "n": 2},
        )
        assert result.rowcount == 2
        assert result.all() == [(2,)]
        assert conn.execute(text('SELECT :v AS "Count"'), {"v": 9}).scalar_one() == 9
        result = conn.execute(
            table.delete().where(table.c.id == 1).returning(table.c.name)
        )
        assert result.rowcount == 1 and result.scalar_one() == "new"
        conn.execute(table.delete())
        assert sorted(
            conn.scalars(table.insert().returning(table.c.id), values)
        ) == list(range(5))


@pytest.mark.skipif(Version(sqlalchemy.__version__).major < 2, reason="2.x typed ORM")
def test_orm_versioning_and_keys(quack_server: URL, make_engine: EngineFactory) -> None:
    from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

    class Base(DeclarativeBase):
        pass

    class Versioned(Base):
        __tablename__ = "versioned"
        id: Mapped[int] = mapped_column(primary_key=True)
        name: Mapped[str]
        version: Mapped[int] = mapped_column(nullable=False)
        __mapper_args__ = {"version_id_col": version}

    engine = make_engine(quack_server)
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        row = Versioned(name="a")
        session.add(row)
        session.commit()
        assert row.id == 1
        row.name = "b"
        session.commit()
        assert row.version == 2
        session.execute(text("UPDATE versioned SET version = 99"))
        row.name = "c"
        with pytest.raises(StaleDataError):
            session.commit()
        session.rollback()
        assert row.name == "b"


def test_bound_values_match_native_duckdb(
    quack_server: URL, make_engine: EngineFactory
) -> None:
    # Compare against the same driver's parameter binder, including exact types.
    values: list[Any] = [
        None,
        True,
        False,
        -(2**31),
        -(2**31) + 1,
        2**31 - 1,
        2**31,
        -(2**63),
        2**63,
        2**64 - 1,
        -(2**127),
        2**128 - 1,
        -0.0,
        0.12345678901234568,
        float("inf"),
        float("-inf"),
        Decimal("1.234567890123456789"),
        Decimal("1E+2"),
        Decimal("1E-37"),
        "O'Goose; $1 ? -- \\ 🦆",
        "a\x00b",
        "",
        "001",
        "2026-01-02",
        "a" * 32768 + "'",
        bytes(range(256)),
        memoryview(b"duck"),
        uuid.uuid4(),
        dt.date(2024, 2, 29),
        dt.time(12, 13, 14, 123),
        dt.timedelta(days=-1, microseconds=1),
        dt.datetime(2025, 1, 1, 0, 0, 0, 5),
        dt.datetime(2025, 1, 1, tzinfo=dt.timezone.utc),
        ["x", 2],
        [],
        [None, 1],
        {"n": 42, "a'b": [1, 2]},
        {"key": [1, 2], "value": ["one", "two"]},
        [{"key": [1], "value": [True]}],
    ]
    with make_engine(quack_server).connect() as conn, duckdb.connect() as native:
        stmt = text("SELECT typeof(:v), :v")
        for value in values:
            expected = native.execute("SELECT typeof($1), $1", [value]).fetchone()
            assert conn.execute(stmt, {"v": value}).one() == expected, repr(value)
        assert math.isnan(
            conn.execute(text("SELECT :v"), {"v": float("nan")}).scalar_one()
        )
        with pytest.raises((exc.DBAPIError, TypeError)):
            conn.execute(stmt, {"v": object()})


def test_typed_maps_and_pending_rows(
    quack_server: URL, make_engine: EngineFactory
) -> None:
    table = Table("mapped", MetaData(), Column("v", Map(Integer, String)))
    with make_engine(quack_server).begin() as conn:
        table.create(conn)
        conn.execute(table.insert(), {"v": {1: "one", 2: "two"}})
        pending = conn.execute(
            text("SELECT i FROM range(:n) r(i) ORDER BY i"), {"n": 7}
        )
        assert pending.fetchone() == (0,)
        assert conn.scalar(select(table.c.v)) == {1: "one", 2: "two"}
        assert conn.exec_driver_sql(
            "SELECT $y, $x, $y", {"x": "a", "y": "b"}
        ).one() == ("b", "a", "b")
        assert conn.exec_driver_sql("SELECT ?, ?", (1, 2)).one() == (1, 2)
        assert pending.scalars().all() == list(range(1, 7))


def test_unsupported_arrow_fails_before_write(
    quack_server: URL, make_engine: EngineFactory
) -> None:
    with make_engine(quack_server).begin() as conn:
        conn.exec_driver_sql("CREATE TEMP TABLE arrow_test(id INT)")
        with pytest.raises(exc.InvalidRequestError, match="duckdb_arrow"):
            conn.execute(
                text("INSERT INTO arrow_test VALUES (:i)").execution_options(
                    duckdb_arrow=True
                ),
                {"i": 1},
            )
        assert conn.exec_driver_sql("SELECT count(*) FROM arrow_test").scalar() == 0


def test_repeated_read_rebinds_after_catalog_change(
    quack_server: URL, make_engine: EngineFactory
) -> None:
    with make_engine(quack_server).connect() as conn:
        conn.exec_driver_sql("CREATE TABLE quack_demo.scoped AS SELECT 1 AS id")
        conn.commit()  # A DuckDB transaction can only write to one database.
        conn.exec_driver_sql("CREATE TABLE memory.scoped AS SELECT 2 AS id")
        stmt = text("SELECT id + :offset_value FROM scoped")
        assert conn.scalar(stmt, {"offset_value": 1}) == 2
        assert conn.scalar(stmt, {"offset_value": 4}) == 5
        conn.exec_driver_sql("USE memory")
        assert conn.scalar(stmt, {"offset_value": 4}) == 6
        raw = conn.connection.driver_connection
        assert raw is not None
        raw.execute("USE quack_demo")
        assert conn.scalar(stmt, {"offset_value": 4}) == 5


def test_empty_parameter_sets_and_no_replay(
    quack_server: URL, make_engine: EngineFactory
) -> None:
    with make_engine(quack_server).begin() as conn:
        conn.exec_driver_sql("CREATE TEMP TABLE log_entries (i INTEGER)")
        cursor = conn.connection.cursor()
        with pytest.raises(duckdb.InvalidInputException):
            cursor.executemany("INSERT INTO log_entries VALUES (3)", [])
        cursor.executemany("INSERT INTO log_entries VALUES (1)", [(), ()])
        assert conn.exec_driver_sql("SELECT i FROM log_entries").all() == [(1,), (1,)]


def test_hidden_parameters_stay_out_of_driver_errors(
    quack_server: URL, make_engine: EngineFactory
) -> None:
    with make_engine(quack_server, hide_parameters=True).connect() as conn:
        marker = "invalid_number_for_redaction_test"
        with pytest.raises(exc.DataError) as err:
            conn.execute(text("SELECT CAST(:v AS INTEGER)"), {"v": marker})
        assert marker not in str(err.value)
        assert marker not in str(err.value.orig)


def test_remote_authentication_failure_does_not_expose_token(
    quack_server: URL, make_engine: EngineFactory
) -> None:
    marker = "incorrect_password_for_redaction_test"
    engine = make_engine(quack_server.set(password=marker))
    with pytest.raises(exc.DBAPIError) as err:
        engine.connect()
    assert marker not in str(err.value)
    assert marker not in str(err.value.orig)


@pytest.mark.parametrize(
    "query",
    [
        {"token": "in_query"},
        {"ToKeN": "in_query"},
        {"disable_ssl": "maybe"},
        {"disable_ssl": ["true", "false"]},
        {"client_id": "once", "CLIENT_ID": "twice"},
        {"type": "another"},
        {"type": "quack", "TYPE": "quack"},
        {"ssl_fingerprint": " ", "disable_ssl": "false"},
        {"ssl_fingerprint": "pin", "disable_ssl": "true"},
        {"heartbeat_timeout": "-1"},
        {"heartbeat_timeout": str(2**64)},
        {"unknown": "ignored"},
        {"not an option": "x"},
    ],
)
def test_invalid_attach_options_raise_before_connect(
    quack_server: URL, make_engine: EngineFactory, query: dict[str, Any]
) -> None:
    with pytest.raises(exc.ArgumentError):
        make_engine(quack_server.set(query=query))


@pytest.mark.parametrize(
    "url",
    [
        "duckdb+quack://localhost:1234",
        "duckdb+quack://:demo@localhost",
        "duckdb+quack://user:demo@localhost:1234",
        "duckdb+quack://:demo@localhost:0",
        "duckdb+quack://:demo@localhost:65536",
    ],
)
def test_url_requires_host_port_and_password(
    url: str, make_engine: EngineFactory
) -> None:
    with pytest.raises(exc.ArgumentError):
        make_engine(url)


@pytest.mark.skipif(Version(duckdb.__version__).major >= 2, reason="DuckDB 1.x only")
def test_legacy_client_explains_version_requirement(make_engine: EngineFactory) -> None:
    with pytest.raises(exc.ArgumentError, match="DuckDB 2.0"):
        make_engine("duckdb+quack://:demo@localhost:1234")


def test_control_statements_keep_transaction_open(
    quack_server: URL, make_engine: EngineFactory
) -> None:
    engine = make_engine(quack_server)
    with engine.connect() as conn:
        conn.exec_driver_sql("CREATE TABLE controls (i INTEGER)")
        conn.exec_driver_sql("/* raw */ COMMIT TRANSACTION;")
        conn.exec_driver_sql("INSERT INTO controls VALUES (?)", (1,))
        conn.exec_driver_sql("ROLLBACK")
        conn.exec_driver_sql("INSERT INTO controls VALUES (?)", (2,))
        conn.rollback()
        with engine.connect() as other:
            assert other.exec_driver_sql("SELECT count(*) FROM controls").scalar() == 0


def test_pool_without_catalog_restores_server_default(
    quack_server: URL, make_engine: EngineFactory
) -> None:
    engine = make_engine(
        quack_server.set(database=""),
        poolclass=QueuePool,
        pool_pre_ping=True,
        pool_size=1,
    )
    with engine.begin() as conn:
        assert (
            conn.exec_driver_sql("SELECT current_database()").scalar_one() == "memory"
        )
        conn.exec_driver_sql("USE quack_demo")
    with engine.connect() as conn:
        assert (
            conn.exec_driver_sql("SELECT current_database()").scalar_one() == "memory"
        )
        assert (
            conn.exec_driver_sql("SELECT count(*) FROM quack_demo.ducks").scalar_one()
            == 3
        )


def test_parallel_readers_have_independent_session_state(
    quack_server: URL, make_engine: EngineFactory
) -> None:
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    engine = make_engine(quack_server, poolclass=QueuePool, pool_size=3, max_overflow=0)
    joined = Barrier(3, timeout=30)

    def read(worker: int) -> list[tuple[int, str]]:
        with engine.connect() as conn:
            conn.exec_driver_sql("CREATE TEMP TABLE picks (i INTEGER)")
            conn.execute(text("INSERT INTO picks VALUES (:id)"), {"id": worker})
            joined.wait()
            query = text(
                "SELECT i, name FROM picks JOIN ducks ON id = i WHERE id >= :min"
            )
            return [tuple(conn.execute(query, {"min": n}).one()) for n in (0, 1)]

    with ThreadPoolExecutor(max_workers=3) as executor:
        assert list(executor.map(read, [1, 2, 3])) == [
            [(i, name)] * 2 for i, name in enumerate(("Huey", "Dewey", "Louie"), 1)
        ]


@pytest.mark.parametrize(
    "start,finish,keep",
    [
        ("BEGIN", "COMMIT", True),
        ("BEGIN TRANSACTION", None, True),
        ("BEGIN TRANSACTION ISOLATION LEVEL READ COMMITTED", "COMMIT", True),
        ("; /* outer /* nested */ */ BEGIN -- line\n WORK;", "END WORK", True),
        ("START /* scope */ TRANSACTION READ WRITE", "COMMIT TRANSACTION", True),
        ("BEGIN", "ROLLBACK", False),
        ("BEGIN TRANSACTION", "ABORT", False),
    ],
)
def test_explicit_transaction_in_autocommit(
    quack_server: URL,
    make_engine: EngineFactory,
    start: str,
    finish: str | None,
    keep: bool,
) -> None:
    engine = make_engine(quack_server, isolation_level="AUTOCOMMIT")
    name = "tx_" + uuid.uuid4().hex
    with engine.connect() as observer:
        observer.exec_driver_sql(f"CREATE TABLE {name}(id INTEGER)")
        with engine.connect() as writer:
            writer.exec_driver_sql(start)
            writer.exec_driver_sql(f"INSERT INTO {name} VALUES (?)", (1,))
            assert (
                observer.exec_driver_sql(f"SELECT count(*) FROM {name}").scalar_one()
                == 0
            )
            if finish:
                writer.exec_driver_sql(finish)
            else:
                writer.commit()
            assert observer.exec_driver_sql(
                f"SELECT count(*) FROM {name}"
            ).scalar_one() == int(keep)
            writer.exec_driver_sql(f"INSERT INTO {name} VALUES (2)")
            # A manual end must not leave the next statement in a transaction.
            writer.commit()
            writer.exec_driver_sql("COMMIT")
        assert observer.exec_driver_sql(
            f"SELECT id FROM {name} ORDER BY id"
        ).scalars().all() == ([1, 2] if keep else [2])


@pytest.mark.parametrize("use_api", [False, True])
def test_explicit_autocommit_rollback_on_pool_return(
    quack_server: URL, make_engine: EngineFactory, use_api: bool
) -> None:
    engine = make_engine(
        quack_server, isolation_level="AUTOCOMMIT", poolclass=QueuePool, pool_size=1
    )
    with engine.connect() as conn:
        conn.exec_driver_sql("CREATE TEMP TABLE pending_tx (v INTEGER)")
        conn.exec_driver_sql("BEGIN")
        conn.exec_driver_sql("INSERT INTO pending_tx VALUES (1)")
        if use_api:
            conn.rollback()
    with engine.connect() as other:
        assert (
            other.exec_driver_sql("SELECT count(*) FROM pending_tx").scalar_one() == 0
        )
        other.exec_driver_sql("BEGIN READ ONLY")
        assert other.exec_driver_sql("SELECT count(*) FROM ducks").scalar_one() == 3
        other.commit()
        other.exec_driver_sql("INSERT INTO pending_tx VALUES (2)")
        assert other.exec_driver_sql("SELECT v FROM pending_tx").scalar_one() == 2


@pytest.mark.parametrize("hide", [True, False])
@pytest.mark.parametrize(
    "mode", ["first", "explicit", "earlier_write", "write", "persistent", "permanent"]
)
def test_quack_retry_limits(
    quack_server: URL,
    make_engine: EngineFactory,
    monkeypatch: pytest.MonkeyPatch,
    hide: bool,
    mode: str,
) -> None:
    from duckdb_sqlalchemy._prepared import QuackBindings

    marker = "sensitive_value_to_hide"
    engine = make_engine(
        quack_server,
        hide_parameters=hide,
        isolation_level=("AUTOCOMMIT" if mode == "explicit" else "READ COMMITTED"),
    )
    attempts = 0
    original = QuackBindings.execute

    # Only the transport failure is injected. Real statements on the remote
    # session exercise the retry loop, transaction state and redaction.
    class Transport:
        def __init__(self, driver: Any) -> None:
            self.driver = driver

        def execute(self, query: str) -> Any:
            nonlocal attempts
            if query.startswith("EXECUTE "):
                attempts += 1
                if mode == "permanent":
                    raise duckdb.ConversionException(f"Invalid value {marker}")
                if attempts == 1 or mode == "persistent":
                    raise duckdb.IOException(
                        f"HTTP Error: 503 Service Unavailable {marker}"
                    )
            return self.driver.execute(query)

    def intercept(self: Any, driver: Any, *args: Any, **kw: Any) -> None:
        original(self, cast(Any, Transport(driver)), *args, **kw)

    with engine.connect() as conn:
        conn.exec_driver_sql("CREATE TEMP TABLE retry_log (v VARCHAR)")
        conn.commit()
        if mode == "explicit":
            conn.exec_driver_sql("BEGIN")
        if mode == "earlier_write":
            conn.exec_driver_sql("INSERT INTO retry_log VALUES ('kept')")
        monkeypatch.setattr(QuackBindings, "execute", intercept)
        conn.execution_options(duckdb_retry_count=1)
        if mode == "first":
            assert conn.scalar(text("SELECT :v"), {"v": marker}) == marker
            assert attempts == 2
            return
        sql = "INSERT INTO retry_log VALUES (:v)" if mode == "write" else "SELECT :v"
        with pytest.raises(exc.DBAPIError) as err:
            conn.execute(text(sql), {"v": marker})
        assert attempts == (2 if mode == "persistent" else 1)
        if hide:
            assert err.value.orig is not None
            assert err.value.orig.__context__ is None
            assert marker not in str(err.value)
            assert marker not in str(err.value.orig)
        if mode == "earlier_write":
            assert (
                conn.exec_driver_sql("SELECT v FROM retry_log").scalar_one() == "kept"
            )
        conn.rollback()


@pytest.mark.skipif(
    Version(sqlalchemy.__version__) < Version("2.0.43"),
    reason="skip_autocommit_rollback requires SQLAlchemy 2.0.43",
)
def test_autocommit_pool_reset_preserves_explicit_rollback(
    quack_server: URL, make_engine: EngineFactory
) -> None:
    engine = make_engine(
        quack_server,
        isolation_level="AUTOCOMMIT",
        skip_autocommit_rollback=True,
        poolclass=QueuePool,
        pool_size=1,
    )
    with engine.connect() as conn:
        conn.exec_driver_sql("CREATE TEMP TABLE pending (v INT)")
        conn.exec_driver_sql("START TRANSACTION")
        conn.exec_driver_sql("INSERT INTO pending VALUES (1)")
    with engine.connect() as conn:
        assert conn.exec_driver_sql("SELECT count(*) FROM pending").scalar_one() == 0


def test_missing_token_reports_first_unmet_requirement(
    make_engine: EngineFactory,
) -> None:
    expected = (
        "Could not find a Quack authentication token"
        if Version(duckdb.__version__).major >= 2
        else "requires DuckDB 2.0"
    )
    with pytest.raises(exc.ArgumentError, match=expected):
        make_engine("duckdb+quack://localhost:9494/analytics")
