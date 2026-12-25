"""Parquet/CSV export and import, and table functions joined to live tables."""

import datetime
import decimal
import uuid
from pathlib import Path
from typing import Any, Callable

import pytest
from sqlalchemy import (
    ARRAY,
    Column,
    Date,
    Integer,
    MetaData,
    Numeric,
    String,
    Table,
    bindparam,
    exc,
    func,
    select,
    text,
    true,
)

from ... import (
    copy_from_csv,
    copy_from_parquet,
    copy_from_rows,
    copy_to_parquet,
    md_create_flight,
    md_create_flight_from_github,
    md_create_job,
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
    md_update_flight_from_github,
    read_csv,
    read_parquet,
)
from ...olap import pragma_storage_info, table_function
from .conftest import EngineFactory

ROWS = [
    {
        "id": 1,
        "name": 'ada, "the" first',
        "amount": decimal.Decimal("1.10"),
        "day": datetime.date(2026, 1, 1),
    },
    {
        "id": 2,
        "name": None,
        "amount": decimal.Decimal("-2.25"),
        "day": datetime.date(2026, 2, 1),
    },
    {"id": 3, "name": "ünïcødé\nline", "amount": None, "day": None},
]


def _table(metadata: MetaData, name: str) -> Table:
    return Table(
        name,
        metadata,
        Column("id", Integer, primary_key=True),
        Column("name", String),
        Column("amount", Numeric(10, 2)),
        Column("day", Date),
    )


def _rows(conn, table: Table) -> list:
    return [
        dict(r) for r in conn.execute(select(table).order_by(table.c.id)).mappings()
    ]


def test_parquet_and_csv_round_trips_preserve_rows(
    tmp_path: Path, db_path: Path, make_engine: EngineFactory
) -> None:
    engine = make_engine(db_path)
    metadata = MetaData()
    source = _table(metadata, "source")
    targets = [
        _table(metadata, name) for name in ("from_parquet", "from_csv", "from_rows")
    ]
    metadata.create_all(engine)
    parquet = tmp_path / "out.parquet"
    csv_path = tmp_path / "out.csv"

    with engine.begin() as conn:
        conn.execute(source.insert(), ROWS)
        count = copy_to_parquet(
            conn,
            select(source).where(source.c.id >= bindparam("min_id")),
            parquet,
            parameters={"min_id": 1},
        ).scalar_one()
        assert count == 3
        conn.exec_driver_sql(f"COPY source TO '{csv_path.as_posix()}' (HEADER)")

        copy_from_parquet(conn, targets[0], parquet)
        copy_from_csv(conn, targets[1], csv_path, header=True)
        # Generator input crosses several COPY chunks.
        copy_from_rows(conn, targets[2], (dict(r) for r in ROWS), chunk_size=1)

        for target in targets:
            assert _rows(conn, target) == ROWS, target.name


def test_copy_to_parquet_exports_a_table_or_table_name(
    tmp_path: Path, make_engine: EngineFactory
) -> None:
    engine = make_engine("duckdb:///:memory:")
    metadata = MetaData()
    source = _table(metadata, "source")
    target = _table(metadata, "target")
    metadata.create_all(engine)
    with engine.begin() as conn:
        conn.execute(source.insert(), ROWS)
        for name, table in [("table.parquet", source), ("name.parquet", "source")]:
            assert copy_to_parquet(conn, table, tmp_path / name).scalar_one() == 3
            copy_from_parquet(conn, target, tmp_path / name)
            assert _rows(conn, target) == ROWS
            conn.execute(target.delete())
        with pytest.raises(ValueError):
            copy_to_parquet(conn, "source; DROP TABLE source", tmp_path / "x.parquet")


def test_copy_from_rows_is_transactional(
    db_path: Path, make_engine: EngineFactory
) -> None:
    engine = make_engine(db_path)
    metadata = MetaData()
    target = _table(metadata, "target")
    metadata.create_all(engine)
    with pytest.raises(RuntimeError):
        with engine.begin() as conn:
            copy_from_rows(conn, target, ROWS, chunk_size=2)
            assert len(_rows(conn, target)) == 3
            raise RuntimeError("abort")
    with engine.connect() as conn:
        assert _rows(conn, target) == []


def test_table_functions_join_live_tables(
    tmp_path: Path, make_engine: EngineFactory
) -> None:
    engine = make_engine("duckdb:///:memory:")
    orders_path = tmp_path / "orders.parquet"
    regions_path = tmp_path / "regions.csv"
    regions_path.write_text("code;label\nus;United States\neu;Europe\n")
    metadata = MetaData()
    customers = Table(
        "customers",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("region", String),
    )
    metadata.create_all(engine)

    with engine.begin() as conn:
        conn.execute(
            customers.insert(),
            [
                {"id": 1, "region": "us"},
                {"id": 2, "region": "eu"},
                {"id": 3, "region": "us"},
            ],
        )
        conn.exec_driver_sql(
            f"COPY (SELECT i % 3 + 1 AS customer_id, i AS total FROM range(10) t(i)) "
            f"TO '{orders_path.as_posix()}' (FORMAT parquet)"
        )

        orders = read_parquet(orders_path, columns=["customer_id", "total"]).alias("o")
        regions = read_csv(
            regions_path,
            columns={"code": "VARCHAR", "label": "VARCHAR"},
            delim=";",
            header=True,
        ).alias("r")
        per_customer = (
            select(orders.c.customer_id, func.sum(orders.c.total).label("total"))
            .where(orders.c.total >= bindparam("floor"))
            .group_by(orders.c.customer_id)
            .cte("per_customer")
        )
        query = (
            select(regions.c.label, func.sum(per_customer.c.total).label("total"))
            .join_from(
                per_customer, customers, customers.c.id == per_customer.c.customer_id
            )
            .join(regions, regions.c.code == customers.c.region)
            .group_by(regions.c.label)
            .order_by(regions.c.label)
        )
        # Orders 2..9 go to customer i % 3 + 1: Europe gets 4 and 7.
        assert conn.execute(query, {"floor": 2}).all() == [
            ("Europe", 11),
            ("United States", 33),
        ]

    # Committed rows are in table storage, not transaction-local storage.
    with engine.connect() as conn:
        storage = conn.execute(select(pragma_storage_info("customers"))).mappings()
        assert {row["column_name"] for row in storage} == {"id", "region"}


def test_storage_info_segment_flag_matches_documented_support(
    make_engine: EngineFactory,
) -> None:
    engine = make_engine("duckdb:///:memory:")
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE t AS SELECT 1 AS i"))
    with engine.connect() as conn:
        query = select(pragma_storage_info("t", include_segment_info=True))
        try:
            rows = conn.execute(query).mappings().all()
        except exc.ProgrammingError as error:
            # docs/olap.md: released DuckDB 1.5.x rejects the argument.
            assert "Invalid named parameter" in str(error)
        else:
            assert {row["column_name"] for row in rows} == {"i"}


def test_table_function_column_mapping_sets_duckdb_types(
    tmp_path: Path, make_engine: EngineFactory
) -> None:
    source = tmp_path / "events.json"
    source.write_text('{"code": "007", "score": 1}\n{"code": "008", "score": 2}\n')
    engine = make_engine("duckdb:///:memory:")
    events = table_function(
        "read_json", str(source), columns={"code": "VARCHAR", "score": "DOUBLE"}
    )
    with engine.connect() as conn:
        rows = conn.execute(select(events.c.code, events.c.score)).all()
    assert rows == [("007", 1.0), ("008", 2.0)]
    assert all(isinstance(score, float) for _, score in rows)


@pytest.mark.parametrize("into", ["VIEW", "TABLE"])
def test_view_or_table_from_files_with_list_and_mapping_options(
    into: str, tmp_path: Path, make_engine: EngineFactory
) -> None:
    # DDL takes no parameters, so every reader option is written into the SQL.
    source = tmp_path / "it's 100%.csv"
    source.write_text("id,score\n1,7\n2,n/a\n3,'\n")
    scores = read_csv(
        [source],
        columns=["id", "score"],
        header=True,
        types={"id": "VARCHAR", "score": "DOUBLE"},
        nullstr=["n/a", "'"],
    )
    engine = make_engine("duckdb:///:memory:")
    query = select(scores).compile(engine, compile_kwargs={"literal_binds": True})
    with engine.begin() as conn:
        conn.exec_driver_sql(f"CREATE {into} scores AS {query}")
        rows = conn.exec_driver_sql("SELECT * FROM scores ORDER BY id").all()
    assert rows == [("1", 7.0), ("2", None), ("3", None)]


def test_table_function_distinguishes_function_and_flight_names(
    make_engine: EngineFactory, db_path: Path
) -> None:
    # Local table macros let us exercise the SQL and bindings without writing
    # to a MotherDuck organization.
    engine = make_engine(db_path)
    with engine.begin() as conn:
        conn.exec_driver_sql(
            "CREATE MACRO md_create_flight(name := 'untitled', source_code := '') "
            "AS TABLE SELECT name AS flight_name"
        )
        by_keyword = table_function(name="md_create_flight", columns=["flight_name"])
        assert conn.scalar(select(by_keyword)) == "untitled"
        for name in ("team's daily", "daily: $1 & ?"):
            generic = table_function(
                "md_create_flight", name=name, columns=["flight_name"]
            )
            flight = md_create_flight(name=name, source_code="print(1)")
            with pytest.warns(DeprecationWarning, match="md_create_job"):
                job = md_create_job(
                    job_name=name, source_code="print(1)", columns=["job_name"]
                )
            assert conn.scalar(select(generic)) == name
            assert conn.scalar(select(flight.c.flight_name)) == name
            assert conn.scalar(select(job.c.job_name)) == name


def test_flight_github_arguments_and_nested_results(
    make_engine: EngineFactory, db_path: Path
) -> None:
    engine = make_engine(db_path)
    with engine.begin() as conn:
        conn.exec_driver_sql(
            "CREATE MACRO md_create_flight_from_github(github := '', name := '', "
            "include_config := false, include_schedule := false) AS TABLE "
            "SELECT name AS flight_name, struct_pack(ref := split_part(split_part(github, '@', 2), ':', 1)) AS github "
            "WHERE include_config AND NOT include_schedule"
        )
        conn.exec_driver_sql(
            "CREATE MACRO md_update_flight_from_github(flight_id := '', github := 'previous') "
            "AS TABLE SELECT flight_id AS flight_id, struct_pack(ref := github) AS github, "
            "NULL::VARCHAR AS check_run_url"
        )
        conn.exec_driver_sql(
            "CREATE MACRO md_list_github_installations() AS TABLE "
            "SELECT [struct_pack(repo_full_name := 'org/repo', default_branch := 'main')] AS repositories"
        )
        source = "org/repo@feature/v2:flights/daily"
        created = md_create_flight_from_github(
            github=source,
            name="team's daily",
            include_config=True,
            include_schedule=False,
            columns=["flight_name", "github"],
        )
        assert conn.execute(select(created)).one() == (
            "team's daily",
            {"ref": "feature/v2"},
        )
        updated = md_update_flight_from_github(flight_id="existing")
        assert conn.execute(
            select(updated.c.flight_id, updated.c.github, updated.c.check_run_url)
        ).one() == ("existing", {"ref": "previous"}, None)
        installs = md_list_github_installations()
        assert conn.scalar(select(installs.c.repositories)) == [
            {"repo_full_name": "org/repo", "default_branch": "main"}
        ]


def test_flight_github_link_arguments_and_nested_state(
    make_engine: EngineFactory, db_path: Path
) -> None:
    engine = make_engine(db_path)
    with engine.begin() as conn:
        conn.exec_driver_sql(
            "CREATE MACRO md_link_flight_to_github(flight_id := '', github := '', "
            "include_config := false) AS TABLE SELECT flight_id AS flight_id, "
            "struct_pack(path := split_part(github, ':', 2), include_config := include_config) AS github_link"
        )
        linked = md_link_flight_to_github(
            flight_id="existing",
            github="org/repo@main:flights/team's",
            include_config=True,
        )
        assert conn.execute(select(linked.c.flight_id, linked.c.github_link)).one() == (
            "existing",
            {"path": "flights/team's", "include_config": True},
        )
        for helper in (md_list_flights, md_get_flight):
            conn.exec_driver_sql(
                f"CREATE MACRO {helper.__name__}(flight_id := '') AS TABLE "
                "SELECT 'daily' AS flight_name, struct_pack(state := 'paused') AS github_link"
            )
            assert "github_link" not in helper().c
            flights = helper(flight_id="existing", include_github_link=True)
            assert conn.scalar(select(flights.c.github_link)) == {"state": "paused"}


@pytest.mark.parametrize(
    "helper", [md_list_flight_grantees, md_list_dive_grantees, md_list_guide_grantees]
)
def test_grantee_helpers_pass_a_uuid(
    helper: Callable[..., Any], make_engine: EngineFactory, db_path: Path
) -> None:
    engine = make_engine(db_path)
    object_id = uuid.UUID("80000000-0000-0000-0000-000000000001")
    with engine.begin() as conn:
        # The real functions have no overload for a plain string.
        conn.exec_driver_sql(
            f"CREATE MACRO {helper.__name__}(id) AS TABLE SELECT id::VARCHAR AS grantee_name, "
            "typeof(id) AS grantee_type, 'read' AS privilege"
        )
        for value in (object_id, str(object_id)):
            assert conn.execute(select(helper(value))).one() == (
                str(object_id),
                "UUID",
                "read",
            )
        assert list(helper(value, columns=["privilege"]).c.keys()) == ["privilege"]


def test_flight_version_origin_is_a_projection_option(
    make_engine: EngineFactory, db_path: Path
) -> None:
    engine = make_engine(db_path)
    with engine.begin() as conn:
        for helper in (md_list_flight_versions, md_get_flight_version):
            conn.exec_driver_sql(
                f"CREATE MACRO {helper.__name__}(flight_id := '') AS TABLE "
                "SELECT 1 AS flight_version, struct_pack(github := struct_pack(commit_sha := 'abc')) AS origin"
            )
            versions = helper(flight_id="existing", include_origin=True)
            assert "origin" not in helper().c
            assert conn.scalar(select(versions.c.origin)) == {
                "github": {"commit_sha": "abc"}
            }
            custom = helper(include_origin=True, columns=["flight_version"])
            assert conn.execute(select(custom)).one() == (1,)


def test_flight_usage_by_trigger(make_engine: EngineFactory, db_path: Path) -> None:
    engine = make_engine(db_path)
    with engine.begin() as conn:
        conn.exec_driver_sql(
            "CREATE MACRO md_flight_usage() AS TABLE "
            "SELECT * FROM (VALUES ('scheduled', 0.5), ('scheduled', 0.25), ('manual', 1)) "
            "AS runs(trigger_type, flight_hours)"
        )
        usage = md_flight_usage()
        total = select(func.sum(usage.c.flight_hours)).where(
            usage.c.trigger_type == "scheduled"
        )
        assert conn.scalar(total) == 0.75


def test_read_parquet_accepts_a_generator_of_paths(
    tmp_path: Path, make_engine: EngineFactory
) -> None:
    engine = make_engine("duckdb:///:memory:")
    with engine.connect() as conn:
        for n in (1, 2):
            conn.exec_driver_sql(
                f"COPY (SELECT {n} AS a) TO '{(tmp_path / f'p{n}.parquet').as_posix()}'"
            )
        files = read_parquet(
            (tmp_path / f"p{n}.parquet" for n in (1, 2)), columns=["a"]
        )
        assert sorted(conn.execute(select(files.c.a)).scalars()) == [1, 2]


def test_column_valued_functions_return_plain_values(
    make_engine: EngineFactory,
) -> None:
    table = Table("t", MetaData(), Column("i", Integer), Column("l", ARRAY(Integer)))
    item = func.unnest(table.c.l).column_valued("the item")
    number = func.generate_series(1, 3).column_valued()
    numbers = select(func.range(2).column_valued("n")).cte()
    with make_engine("duckdb://").connect() as conn:
        table.create(conn)
        conn.execute(table.insert(), [{"i": 1, "l": [5, 6]}, {"i": 2, "l": [7]}])
        query = select(table.c.i, item).where(item > 5).order_by(item)
        assert conn.execute(query).all() == [(1, 6), (2, 7)]
        assert conn.execute(select(func.sum(number))).scalar() == 6
        assert sorted(conn.execute(select(numbers.c.n)).scalars()) == [0, 1]
        # Without column_valued(), the function's own column name still works.
        series = func.generate_series(1, 2).alias("s")
        query = select(text("s.generate_series")).select_from(series)
        assert sorted(conn.execute(query).scalars()) == [1, 2]
        # So it does next to a column_valued() function with the same alias.
        plain = select(func.range(1).column_valued("s")).subquery()
        series = func.generate_series(1, 2).table_valued("generate_series", name="s")
        both = plain.join(select(series.c[0]).subquery(), true())
        assert sorted(conn.execute(select(both)).all()) == [(0, 1), (0, 2)]


def test_preload_extensions_accepts_a_single_name(make_engine: EngineFactory) -> None:
    engine = make_engine(
        "duckdb:///:memory:", connect_args={"preload_extensions": "json"}
    )
    with engine.connect() as conn:
        assert conn.execute(text("SELECT json_valid('{}')")).scalar() is True


def test_repeated_url_keys_reach_duckdb_as_a_list(
    tmp_path: Path, make_engine: EngineFactory
) -> None:
    import duckdb

    from ... import URL

    with duckdb.connect() as probe:
        if not probe.execute(
            "SELECT 1 FROM duckdb_settings() WHERE name = 'extension_directories'"
        ).fetchone():
            pytest.skip("extension_directories needs DuckDB 1.4 or newer")
    dirs = [str(tmp_path / "a"), str(tmp_path / "b")]
    engine = make_engine(URL(database=":memory:", extension_directories=dirs))
    with engine.connect() as conn:
        value = conn.execute(
            text("SELECT current_setting('extension_directories')")
        ).scalar()
    assert list(value) == dirs
