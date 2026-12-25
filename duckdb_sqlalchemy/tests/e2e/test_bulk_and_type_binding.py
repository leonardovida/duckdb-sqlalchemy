"""Values written through bulk helpers and typed binds are stored as given."""

import datetime
from decimal import Decimal
from pathlib import Path

import pytest
from sqlalchemy import (
    ARRAY,
    REAL,
    BigInteger,
    Column,
    DateTime,
    Integer,
    MetaData,
    Numeric,
    String,
    Table,
    exc,
    select,
    text,
)

from duckdb_sqlalchemy import copy_from_rows, insert_from_arrow
from duckdb_sqlalchemy.datatypes import FixedArray, HugeInteger, Map, Struct, Union

from .conftest import EngineFactory

NOON = datetime.datetime(2024, 1, 1, 12, 30)


def test_bulk_fast_path_keeps_time_of_datetimes_mixed_with_dates(
    db_path: Path, make_engine: EngineFactory
) -> None:
    pytest.importorskip("pyarrow")
    metadata = MetaData()
    events = Table(
        "events",
        metadata,
        Column("at", DateTime),
        Column("ats", ARRAY(DateTime)),
        Column("info", Struct({"at": DateTime})),
    )
    engine = make_engine(db_path)
    # A date first makes Arrow infer date32 for the whole column.
    rows = [
        {"at": value, "ats": [value], "info": {"at": value}}
        for value in (datetime.date(2024, 1, 1), NOON, NOON)
    ]
    with engine.begin() as conn:
        metadata.create_all(conn)
        conn.execution_options(duckdb_copy_threshold=2).execute(events.insert(), rows)
        stored = conn.execute(select(events)).all()

    for at, ats, info in stored[1:]:
        assert at == NOON
        assert ats == [NOON]
        assert info == {"at": NOON}


@pytest.mark.parametrize(
    "escape, quote",
    [("\\", '"'), ("'", '"'), ("\\", "'")],
    ids=["backslash", "single-quote", "custom-quote"],
)
def test_copy_from_rows_round_trips_escape_and_quote_characters(
    escape: str, quote: str, db_path: Path, make_engine: EngineFactory
) -> None:
    values = ["C:\\temp", 'say "hi"', "it's", "trailing\\", "", None]
    engine = make_engine(db_path)
    with engine.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE t (id INTEGER, v VARCHAR)")
        copy_from_rows(
            conn,
            "t",
            list(enumerate(values)),
            columns=["id", "v"],
            escape=escape,
            quote=quote,
        )
        stored = [v for (v,) in conn.exec_driver_sql("SELECT v FROM t ORDER BY id")]

    assert stored == values


def test_copy_from_rows_stores_aware_datetimes_like_insert(
    db_path: Path, make_engine: EngineFactory
) -> None:
    aware = datetime.datetime(
        2024, 1, 1, 12, 0, tzinfo=datetime.timezone(datetime.timedelta(hours=5))
    )
    engine = make_engine(db_path)
    with engine.begin() as conn:
        conn.exec_driver_sql("SET TimeZone = 'America/New_York'")
        conn.exec_driver_sql("CREATE TABLE t (id INTEGER, a TIMESTAMP, b TIMESTAMPTZ)")
        conn.exec_driver_sql("INSERT INTO t VALUES (1, $1, $1)", (aware,))
        copy_from_rows(conn, "t", [(2, aware, aware)], columns=["id", "a", "b"])
        inserted, copied = conn.exec_driver_sql("SELECT a, b FROM t ORDER BY id").all()

    assert copied == inserted
    assert inserted[0] == datetime.datetime(2024, 1, 1, 2, 0)


def test_copy_from_rows_writes_pandas_missing_values_as_null(
    db_path: Path, make_engine: EngineFactory
) -> None:
    pd = pytest.importorskip("pandas")
    frame = pd.DataFrame(
        {
            "id": [1, 2],
            "name": pd.array(["a", pd.NA], dtype="string"),
            "seen": [pd.Timestamp("2024-01-01"), pd.NaT],
        }
    )
    engine = make_engine(db_path)
    with engine.begin() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE t (id INTEGER, name VARCHAR, seen TIMESTAMP)"
        )
        copy_from_rows(conn, "t", frame.to_dict("records"))
        stored = conn.exec_driver_sql("SELECT * FROM t ORDER BY id").all()

    assert stored == [(1, "a", datetime.datetime(2024, 1, 1)), (2, None, None)]


def test_insert_from_arrow_maps_case_colliding_names_by_position(
    db_path: Path, make_engine: EngineFactory
) -> None:
    pa = pytest.importorskip("pyarrow")
    data = pa.table({"id": [1, 10], "ID": [2, 20]})
    engine = make_engine(db_path)
    with engine.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE t (a INTEGER, b INTEGER)")
        insert_from_arrow(conn, "t", data, columns=["a", "b"])
        stored = conn.exec_driver_sql("SELECT a, b FROM t ORDER BY a").all()

    assert stored == [(1, 2), (10, 20)]


def test_decimal_with_positive_exponent_binds_its_full_value(
    db_path: Path, make_engine: EngineFactory
) -> None:
    hundred = Decimal("100.00").normalize()
    assert hundred.as_tuple().exponent == 2
    metadata = MetaData()
    t = Table(
        "t",
        metadata,
        Column("i", Integer),
        Column("b", BigInteger),
        Column("h", HugeInteger),
        Column("u", Union({"n": Numeric(10, 2), "label": String})),
        Column("ids", ARRAY(Integer)),
    )
    engine = make_engine(db_path)
    with engine.begin() as conn:
        metadata.create_all(conn)
        conn.execute(
            t.insert(),
            {"i": hundred, "b": hundred, "h": hundred, "u": hundred, "ids": [hundred]},
        )
        row = conn.execute(select(t)).one()

    assert (row.i, row.b, row.h, row.u, row.ids) == (100, 100, 100, 100, [100])


@pytest.mark.parametrize("value", ["1E+3", "-1.5E+4", "1E+20", "0E+2", "1E-3"])
def test_untyped_decimal_parameters_keep_their_value(
    make_engine: EngineFactory, value: str
) -> None:
    number = Decimal(value)
    with make_engine("duckdb://").connect() as conn:
        assert conn.exec_driver_sql("SELECT $1", (number,)).scalar() == number
        # No column types, so the list and the mapping are bound as they are.
        for parameter in ([number, None], {"n": number, "nested": [number]}):
            stored = conn.execute(text("SELECT :value"), {"value": parameter}).scalar()
            assert stored == parameter
        conn.exec_driver_sql("CREATE TABLE t (n DECIMAL(38, 4))")
        conn.exec_driver_sql("INSERT INTO t VALUES ($1)", [(number,), (number,)])
        assert conn.exec_driver_sql("SELECT n FROM t").scalars().all() == [number] * 2


def test_numpy_arrays_bind_to_fixed_and_variable_arrays(
    db_path: Path, make_engine: EngineFactory
) -> None:
    np = pytest.importorskip("numpy")
    metadata = MetaData()
    t = Table(
        "t",
        metadata,
        Column("embedding", FixedArray(REAL, 3)),
        Column("scores", ARRAY(REAL)),
        Column("ids", ARRAY(BigInteger)),
    )
    engine = make_engine(db_path)
    with engine.begin() as conn:
        metadata.create_all(conn)
        conn.execute(
            t.insert(),
            {
                "embedding": np.array([0.25, 0.5, 0.75], dtype=np.float32),
                "scores": np.array([1.5, 2.5], dtype=np.float32),
                "ids": np.array([1, 2], dtype=np.int64),
            },
        )
        row = conn.execute(select(t)).one()

    assert list(row.embedding) == [0.25, 0.5, 0.75]
    assert row.scores == [1.5, 2.5]
    assert row.ids == [1, 2]


def test_map_with_list_keys_round_trips_its_fetched_shape(
    db_path: Path, make_engine: EngineFactory
) -> None:
    metadata = MetaData()
    t = Table("t", metadata, Column("m", Map(ARRAY(Integer), String)))
    engine = make_engine(db_path)
    with engine.begin() as conn:
        metadata.create_all(conn)
        conn.execute(text("INSERT INTO t VALUES (MAP {[1, 2]: 'a', [3]: 'b'})"))
        fetched = conn.execute(select(t.c.m)).scalar_one()
        conn.execute(t.insert(), {"m": fetched})
        stored = conn.execute(select(t.c.m)).scalars().all()

    assert fetched == {"key": [[1, 2], [3]], "value": ["a", "b"]}
    assert stored == [fetched, fetched]


@pytest.mark.parametrize("arrow", [False, True])
def test_copy_from_rows_stores_ambiguous_wall_times_like_insert(
    db_path: Path, make_engine: EngineFactory, arrow: bool
) -> None:
    # 2024-11-03 01:30 happens twice in New York. Both instants must keep
    # the wall time in TIMESTAMP and the instant in TIMESTAMPTZ.
    utc = datetime.timezone.utc
    values = [
        datetime.datetime(2024, 11, 3, 5, 30, tzinfo=utc),
        datetime.datetime(2024, 11, 3, 6, 30, tzinfo=utc),
    ]
    engine = make_engine(db_path, execution_options={"duckdb_arrow": arrow})
    with engine.begin() as conn:
        conn.exec_driver_sql("SET TimeZone = 'America/New_York'")
        conn.exec_driver_sql("CREATE TABLE t (id INTEGER, a TIMESTAMP, b TIMESTAMPTZ)")
        for index, value in enumerate(values):
            conn.exec_driver_sql("INSERT INTO t VALUES ($1, $2, $2)", (index, value))
        copy_from_rows(
            conn,
            "t",
            [(10 + index, value, value) for index, value in enumerate(values)],
            columns=["id", "a", "b"],
        )
        conn.exec_driver_sql("SET TimeZone = 'UTC'")
        rows = list(conn.exec_driver_sql("SELECT a, b FROM t ORDER BY id"))

    inserted, copied = rows[:2], rows[2:]
    assert copied == inserted
    assert [a for a, _ in inserted] == [datetime.datetime(2024, 11, 3, 1, 30)] * 2
    assert [b for _, b in copied] == values


def test_copy_from_rows_keeps_both_instants_in_timestamptz_ns(
    db_path: Path, make_engine: EngineFactory
) -> None:
    from duckdb_sqlalchemy._supports import duckdb_version

    if duckdb_version.major < 2:
        pytest.skip("TIMESTAMPTZ_NS needs DuckDB 2.0")
    values = [
        datetime.datetime(2024, 11, 3, hour, 30, tzinfo=datetime.timezone.utc)
        for hour in (5, 6)
    ]
    with make_engine(db_path).begin() as conn:
        conn.exec_driver_sql("SET TimeZone = 'America/New_York'")
        conn.exec_driver_sql("CREATE TABLE t (instant TIMESTAMPTZ_NS, id INTEGER)")
        copy_from_rows(conn, "t", list(enumerate(values)), columns=["id", "instant"])
        stored = (
            conn.exec_driver_sql("SELECT epoch(instant) FROM t ORDER BY id")
            .scalars()
            .all()
        )
        assert stored == [v.timestamp() for v in values]


@pytest.mark.parametrize("header", ["false", "0", "no", "true"])
def test_copy_from_rows_agrees_with_duckdb_on_header_strings(
    db_path: Path, make_engine: EngineFactory, header: str
) -> None:
    with make_engine(db_path).begin() as conn:
        conn.exec_driver_sql("CREATE TABLE t (label VARCHAR)")
        copy_from_rows(
            conn,
            "t",
            [{"label": "first"}, {"label": "second"}],
            chunk_size=1,
            header=header,
        )
        assert conn.exec_driver_sql("SELECT * FROM t ORDER BY label").all() == [
            ("first",),
            ("second",),
        ]


@pytest.mark.parametrize("newline", ["\n", "\r", "\r\n"])
def test_copy_from_rows_preserves_embedded_line_breaks_and_nulls(
    db_path: Path, make_engine: EngineFactory, newline: str
) -> None:
    with make_engine(db_path).begin() as conn:
        conn.exec_driver_sql("CREATE TABLE t (id INT, label VARCHAR)")
        rows = list(enumerate(["\r", "x\ry", "x\ny", "a\r\nb", None, ""]))
        copy_from_rows(conn, "t", rows, new_line=newline)
        assert conn.exec_driver_sql("SELECT * FROM t ORDER BY id").all() == rows


def test_copy_from_rows_custom_escape_does_not_store_the_null_marker(
    db_path: Path, make_engine: EngineFactory
) -> None:
    with make_engine(db_path).begin() as conn:
        conn.exec_driver_sql("CREATE TABLE t (id INT, label VARCHAR)")
        rows = [(0, None), (1, ""), (2, "path\\file")]
        copy_from_rows(conn, "t", rows, escape="\\", allow_quoted_nulls=False)
        assert conn.exec_driver_sql("SELECT * FROM t ORDER BY id").all() == rows


def test_copy_from_rows_dialect_characters_stay_out_of_generated_null_marker(
    db_path: Path, make_engine: EngineFactory
) -> None:
    with make_engine(db_path).begin() as conn:
        conn.exec_driver_sql("CREATE TABLE t (id INT, label VARCHAR)")
        rows = [(0, None), (1, "a_b"), (2, "duckdb")]
        copy_from_rows(conn, "t", rows, delim="_", quote="d", escape="b")
        assert conn.exec_driver_sql("SELECT * FROM t ORDER BY id").all() == rows


def test_copy_from_rows_unquoted_null_marker_keeps_empty_text(
    db_path: Path, make_engine: EngineFactory
) -> None:
    with make_engine(db_path).begin() as conn:
        conn.exec_driver_sql("CREATE TABLE t (label VARCHAR)")
        copy_from_rows(
            conn,
            "t",
            [("",), (None,), ("NA",)],
            nullstr=["", "NA"],
            allow_quoted_nulls=False,
        )
        assert conn.exec_driver_sql(
            "SELECT * FROM t ORDER BY label NULLS LAST"
        ).all() == [("",), (None,), (None,)]


@pytest.mark.parametrize(
    ("bad_rows", "index"),
    [
        ([None, ("a", "b")], 0),
        (["xy"], 0),
        ([b"xy"], 0),
        ([("a", "b"), {"x": "1", "y": "2"}], 1),
        ([{"x": "a", "y": "b"}, ("c", "d")], 1),
        ([{1: "a", 2: "b"}], 0),
    ],
)
def test_copy_from_rows_rejects_malformed_rows_instead_of_writing_keys(
    db_path: Path, make_engine: EngineFactory, bad_rows: list, index: int
) -> None:
    with make_engine(db_path).begin() as conn:
        conn.exec_driver_sql("CREATE TABLE t (x VARCHAR, y VARCHAR)")
        with pytest.raises(TypeError, match=f"row {index}"):
            copy_from_rows(conn, "t", iter(bad_rows))
        assert conn.exec_driver_sql("SELECT count(*) FROM t").scalar_one() == 0


@pytest.mark.parametrize("header", [False, True])
@pytest.mark.parametrize("chunk_size", [0, 1, 2])
def test_copy_from_rows_keeps_leading_unicode_at_chunk_boundaries(
    db_path: Path, make_engine: EngineFactory, header: bool, chunk_size: int
) -> None:
    rows = [
        ("\ufeffstart", 1),
        ("\ufeff\ufeffsecond", 2),
        ("\ufeff", 3),
        ("mid\ufeffdle", 4),
        ("\ufeffquoted,field", 5),
        (None, 6),
        ("", 7),
    ]
    engine = make_engine(db_path)
    with engine.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE t (label VARCHAR, id INT)")
        copy_from_rows(
            conn,
            "t",
            iter(rows),
            columns=["label", "id"],
            chunk_size=chunk_size,
            include_header=header,
        )
    with engine.connect() as conn:
        assert conn.exec_driver_sql("SELECT label, id FROM t ORDER BY id").all() == rows


@pytest.mark.parametrize(
    ("rows", "columns", "header", "message"),
    [
        ([(), ("later",)], None, False, "row 0"),
        ([("first",), (), ("last",)], None, False, "row 1"),
        ([{}, {"label": "later"}], None, False, "row 0"),
        ([{"label": "first"}], [], False, "columns"),
        ([("first",), ("second",)], [], True, "header mode requires columns"),
        ([("first",), ("second", "")], ["label"], False, "row 1"),
        ([("first",), ("second", "")], None, False, "row 1"),
    ],
)
def test_copy_from_rows_rejects_lost_rows_and_values(
    db_path: Path,
    make_engine: EngineFactory,
    rows: list,
    columns: list[str] | None,
    header: bool,
    message: str,
) -> None:
    engine = make_engine(db_path)
    with engine.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE t (label VARCHAR)")
    with pytest.raises(ValueError, match=message):
        with engine.begin() as conn:
            copy_from_rows(
                conn,
                "t",
                iter(rows),
                columns=columns,
                include_header=header,
                chunk_size=1,
            )
    with engine.connect() as conn:
        assert conn.exec_driver_sql("SELECT count(*) FROM t").scalar_one() == 0


def test_copy_from_rows_allows_explicit_sparse_rows_and_padding(
    db_path: Path, make_engine: EngineFactory
) -> None:
    with make_engine(db_path).begin() as conn:
        conn.exec_driver_sql("CREATE TABLE t (id INT, label VARCHAR)")
        copy_from_rows(conn, "t", [{}, {"id": 1}], columns=["id", "label"])
        copy_from_rows(conn, "t", [(2, "text"), (3,)], null_padding=True)
        assert conn.exec_driver_sql("SELECT * FROM t ORDER BY id NULLS LAST").all() == [
            (1, None),
            (2, "text"),
            (3, None),
            (None, None),
        ]
        copy_from_rows(
            conn, "t", [(4, "keep"), (5, "extra", "field")], ignore_errors=True
        )
        assert conn.exec_driver_sql("SELECT * FROM t WHERE id >= 4").all() == [
            (4, "keep")
        ]


def test_copy_from_rows_does_not_discard_extra_empty_last_field(
    db_path: Path, make_engine: EngineFactory
) -> None:
    engine = make_engine(db_path)
    with engine.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE t (label VARCHAR)")
    with pytest.raises(exc.DBAPIError):
        with engine.begin() as conn:
            copy_from_rows(conn, "t", [("only", "")])
    with engine.connect() as conn:
        assert conn.exec_driver_sql("SELECT count(*) FROM t").scalar_one() == 0


def test_copy_from_rows_empty_last_field_with_generated_column(
    db_path: Path, make_engine: EngineFactory
) -> None:
    with make_engine(db_path).begin() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE t (label VARCHAR, n INT GENERATED ALWAYS AS (length(label)), tail VARCHAR)"
        )
        copy_from_rows(conn, "t", [("ok", ""), ("more", "")], chunk_size=1)
        assert conn.exec_driver_sql("SELECT * FROM t ORDER BY n").all() == [
            ("ok", 2, ""),
            ("more", 4, ""),
        ]


@pytest.mark.parametrize("arrow", [False, True])
@pytest.mark.parametrize("table_object", [False, True])
def test_copy_from_rows_skips_generated_columns_when_matching_folded_times(
    db_path: Path, make_engine: EngineFactory, arrow: bool, table_object: bool
) -> None:
    engine = make_engine(db_path, execution_options={"duckdb_arrow": arrow})
    instants = [
        datetime.datetime(2024, 11, 3, hour, 30, tzinfo=datetime.timezone.utc)
        for hour in (5, 6)
    ]
    with engine.begin() as conn:
        conn.exec_driver_sql("SET TimeZone = 'America/New_York'")
        conn.exec_driver_sql("CREATE SCHEMA physical")
        conn.exec_driver_sql(
            "CREATE TABLE physical.events (id INT, generated_id INT GENERATED ALWAYS AS (id + 1), "
            "instant TIMESTAMPTZ, wall_time TIMESTAMP)"
        )
        for i, instant in enumerate(instants):
            conn.exec_driver_sql(
                "INSERT INTO physical.events VALUES ($1, $2, $2)", (i, instant)
            )
        target = "physical.events"
        if table_object:
            conn.execution_options(schema_translate_map={"logical": "physical"})
            target = Table("events", MetaData(), schema="logical")
        copy_from_rows(
            conn,
            target,
            [(i + 10, value, value) for i, value in enumerate(instants)],
            chunk_size=1,
        )
        conn.exec_driver_sql("SET TimeZone = 'UTC'")
        rows = list(
            conn.exec_driver_sql(
                "SELECT instant, wall_time FROM physical.events ORDER BY id"
            )
        )
        assert rows[2:] == rows[:2]
        assert [row[0] for row in rows[2:]] == instants


def test_copy_from_rows_raw_connection_requires_unambiguous_time_columns(
    db_path: Path,
) -> None:
    import duckdb

    instant = datetime.datetime(2024, 11, 3, 5, 30, tzinfo=datetime.timezone.utc)
    with duckdb.connect(str(db_path)) as conn:
        conn.execute("SET TimeZone = 'America/New_York'")
        conn.execute(
            "CREATE TABLE t (id INT, g INT GENERATED ALWAYS AS (id + 1), ts TIMESTAMPTZ)"
        )
        with pytest.raises(ValueError, match="Pass columns explicitly"):
            copy_from_rows(conn, "t", [(1, instant)])
        copy_from_rows(conn, "t", [(2, instant)], columns=["id", "ts"])
        conn.execute("SET TimeZone = 'UTC'")
        assert conn.execute("SELECT id, ts FROM t").fetchall() == [(2, instant)]
