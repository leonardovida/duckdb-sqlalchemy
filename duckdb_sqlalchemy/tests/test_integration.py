import os

import duckdb
import pandas as pd
from packaging.version import Version
from pytest import mark
from sqlalchemy import __version__, text
from sqlalchemy.engine import create_engine
from sqlalchemy.engine.base import Connection

df = pd.DataFrame([{"a": 1}])


@mark.skipif(not hasattr(Connection, "exec_driver_sql"), reason="Needs exec_driver_sql")
def test_register_driver(conn: Connection) -> None:
    conn.exec_driver_sql("register", ("test_df_driver", df))  # type: ignore[arg-type]
    conn.execute(text("select * from test_df_driver"))


def test_plain_register(conn: Connection) -> None:
    if __version__.startswith("1.3"):
        conn.execute(text("register"), {"name": "test_df", "df": df})
    else:
        conn.execute(text("register(:name, :df)"), {"name": "test_df", "df": df})
    conn.execute(text("select * from test_df"))


@mark.remote_data
@mark.skipif(
    not (os.getenv("MOTHERDUCK_TOKEN") or os.getenv("motherduck_token")),
    reason="Set MOTHERDUCK_TOKEN to run real MotherDuck integration",
)
def test_motherduck() -> None:
    from sqlalchemy import inspect
    from sqlalchemy.pool import QueuePool

    database = os.getenv("MOTHERDUCK_TEST_DATABASE", "")
    engine = create_engine(
        f"duckdb:///md:{database}",
        poolclass=QueuePool,
        pool_size=2,
        max_overflow=0,
    )
    try:
        with engine.connect() as connection:
            assert connection.execute(text("SELECT 42")).scalar_one() == 42
            assert connection.execute(text("SELECT current_database()")).scalar_one()
            assert isinstance(inspect(connection).get_table_names(), list)
            with (
                connection.execution_options(duckdb_arrow=True)
                .execute(text("SELECT i FROM range(5) AS t(i)"))
                .batches(2) as reader
            ):
                assert sum(batch.num_rows for batch in reader) == 5
        with engine.connect() as connection:
            assert connection.execute(text("SELECT 43")).scalar_one() == 43
    finally:
        engine.dispose()


@mark.remote_data
@mark.skipif(
    not (os.getenv("MOTHERDUCK_TOKEN") or os.getenv("motherduck_token")),
    reason="Set MOTHERDUCK_TOKEN to run real MotherDuck integration",
)
def test_motherduck_path_values_reach_the_extension_unchanged() -> None:
    from duckdb_sqlalchemy import create_motherduck_engine

    database = os.getenv("MOTHERDUCK_TEST_DATABASE", "")
    # Spaces were sent as "+", which the extension read literally: the TTL
    # arrived as "1+hour" and "2+minutes" failed to connect.
    engine = create_motherduck_engine(
        database=f"md:{database}",
        connection_timeout="2 minutes",
        dbinstance_inactivity_ttl="1 hour",
    )
    try:
        with engine.connect() as connection:
            assert (
                connection.exec_driver_sql(
                    "SELECT current_setting('motherduck_dbinstance_inactivity_ttl')"
                ).scalar_one()
                == "1 hour"
            )
    finally:
        engine.dispose()


@mark.remote_data
@mark.skipif(
    not (os.getenv("MOTHERDUCK_TOKEN") or os.getenv("motherduck_token")),
    reason="Set MOTHERDUCK_TOKEN to run real MotherDuck integration",
)
@mark.skipif(
    Version(duckdb.__version__) < Version("1.5.6"),
    reason="prompt_jev multiple_choice and box need the DuckDB 1.5.6 client",
)
def test_motherduck_prompt_jev_binds_multiple_choice_and_box() -> None:
    from sqlalchemy import select

    from duckdb_sqlalchemy import prompt_jev

    images = [{"name": "receipt.png", "image": b"\x89PNG\r\n\x1a\n"}]
    expected_types = {
        "STRUCT(choices VARCHAR[], ": prompt_jev(
            "I was charged twice and the app crashes",
            "Which teams should handle this?",
            multiple_choice=["billing", "technical"],
        ),
        "STRUCT(box STRUCT(top DOUBLE, ": prompt_jev(images, box="the total"),
    }
    database = os.getenv("MOTHERDUCK_TEST_DATABASE", "")
    engine = create_engine(f"duckdb:///md:{database}")
    try:
        with engine.connect() as connection:
            for expected_type, expression in expected_types.items():
                # DESCRIBE binds the call without running the classification.
                compiled = select(expression.label("result")).compile(engine)
                params = tuple(compiled.params[name] for name in compiled.positiontup)
                described = connection.exec_driver_sql(f"DESCRIBE {compiled}", params)
                assert described.one().column_type.startswith(expected_type)
    finally:
        engine.dispose()


@mark.remote_data
@mark.skipif(
    not (os.getenv("MOTHERDUCK_TOKEN") or os.getenv("motherduck_token")),
    reason="Set MOTHERDUCK_TOKEN to run real MotherDuck integration",
)
@mark.skipif(
    Version(duckdb.__version__) < Version("1.5.6"),
    reason="Session context needs an updated 1.5.6 or newer client",
)
def test_motherduck_session_context_isolated_between_engines() -> None:
    from duckdb_sqlalchemy import create_motherduck_engine

    database = os.getenv("MOTHERDUCK_TEST_DATABASE", "")
    first = create_motherduck_engine(
        database=f"md:{database}", session_context={"dialect_test": "a+b"}
    )
    second = create_motherduck_engine(
        database=f"md:{database}", query={"session_context.dialect_test": "second"}
    )
    try:
        query = text("SELECT session_context('dialect_test')")
        with first.connect() as a, second.connect() as b:
            assert a.scalar(query) == "a+b"
            assert b.scalar(query) == "second"
            assert a.scalar(query) == "a+b"
    finally:
        first.dispose()
        second.dispose()


@mark.remote_data
@mark.skipif(
    not (os.getenv("MOTHERDUCK_TOKEN") or os.getenv("motherduck_token")),
    reason="Set MOTHERDUCK_TOKEN to run real MotherDuck integration",
)
@mark.skipif(
    Version(duckdb.__version__) < Version("1.5.3"),
    reason="Flight helpers need DuckDB 1.5.3 or newer",
)
def test_motherduck_flight_helpers_match_extension() -> None:
    from sqlalchemy import select

    from duckdb_sqlalchemy import (
        md_create_flight,
        md_create_flight_from_github,
        md_flight_usage,
        md_get_flight,
        md_get_flight_version,
        md_link_flight_to_github,
        md_list_dive_grantees,
        md_list_flight_grantees,
        md_list_flight_versions,
        md_list_flights,
        md_list_github_installations,
        md_list_guide_grantees,
        md_pause_flight_github_link,
        md_resume_flight_github_link,
        md_unlink_flight_from_github,
        md_update_flight,
        md_update_flight_from_github,
    )

    flight_id = "00000000-0000-0000-0000-000000000000"
    helpers = [
        md_create_flight(name="team's daily", source_code="print(1)"),
        md_update_flight(flight_id=flight_id, name="renamed"),
    ]
    if Version(duckdb.__version__) >= Version("2.0.1"):
        github = "example/pipelines@main:flights/daily"
        helpers += [
            md_create_flight_from_github(
                github=github, name="daily", include_config=True, include_schedule=False
            ),
            md_update_flight_from_github(flight_id=flight_id),
            md_update_flight_from_github(
                flight_id=flight_id,
                github=github,
                name="renamed",
                include_config=False,
                include_schedule=True,
            ),
            md_link_flight_to_github(
                flight_id=flight_id,
                github=github,
                include_config=True,
                include_schedule=False,
            ),
            md_pause_flight_github_link(flight_id=flight_id),
            md_resume_flight_github_link(flight_id=flight_id),
            md_unlink_flight_from_github(flight_id=flight_id),
            md_list_flights(include_github_link=True),
            md_get_flight(flight_id=flight_id, include_github_link=True),
            md_list_flight_grantees(flight_id),
            md_list_dive_grantees(flight_id),
            md_list_guide_grantees(flight_id),
            md_list_github_installations(),
            md_flight_usage(),
            md_list_flight_versions(flight_id=flight_id, include_origin=True),
            md_get_flight_version(
                flight_id=flight_id, version_number=1, include_origin=True
            ),
        ]
    database = os.getenv("MOTHERDUCK_TEST_DATABASE", "")
    engine = create_engine(f"duckdb:///md:{database}")
    try:
        with engine.connect() as connection:
            for helper in helpers:
                # Bind the actual function without creating or changing a Flight.
                # SELECT * checks the extension's column order independently of .c.
                compiled = select(text("*")).select_from(helper).compile(engine)
                params = tuple(
                    compiled.params[name] for name in compiled.positiontup or ()
                )
                described = connection.exec_driver_sql(f"DESCRIBE {compiled}", params)
                assert [row.column_name for row in described] == list(helper.c.keys())
    finally:
        engine.dispose()
