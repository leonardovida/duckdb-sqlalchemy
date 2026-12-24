"""Search for bugs with generated schemas, values and expressions.

Each test compares two ways to reach the same result. The default run is short.
Set ``DUCKDB_SQLA_FUZZ_EXAMPLES`` for a long search, for example::

    DUCKDB_SQLA_FUZZ_EXAMPLES=5000 pytest duckdb_sqlalchemy/tests/e2e/test_generated_cases.py

Hypothesis prints the smallest failing case. Fix the bug and add that case to
the tests of the feature.
"""

import datetime as dt
import os
from typing import Any, Dict, List, Tuple

import pytest
import sqlalchemy as sa
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from sqlalchemy import Column, MetaData, Table, inspect, select

from duckdb_sqlalchemy import copy_from_rows
from duckdb_sqlalchemy._supports import SQLALCHEMY_2
from duckdb_sqlalchemy.datatypes import HugeInteger, Map, Struct

EXAMPLES = int(os.environ.get("DUCKDB_SQLA_FUZZ_EXAMPLES", "40"))
search = settings(
    max_examples=EXAMPLES,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large],
)

NAMES = [
    "id", "Id2", "select", "my col", 'q"t', "p%c", "a:b", "größe", "É", "é", "x.y",
    "it's", "1st", "a,b", "a(b)", "b]", "na\\me", "{x}", "tab\tb", "AS", "İx", "ΑΣ",
    "GENERATED", "comment--x",
]  # fmt: skip


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _other_case(name: str) -> str:
    # DuckDB resolves names ignoring the case of ASCII letters only.
    return "".join(c.swapcase() if c.isascii() else c for c in name)


def _names(count: int) -> st.SearchStrategy[List[str]]:
    return st.lists(st.sampled_from(NAMES), min_size=count, max_size=5, unique=True)


# --- Reflection -----------------------------------------------------------------

SCALARS = st.sampled_from(
    [
        "INTEGER", "BIGINT", "HUGEINT", "UTINYINT", "UBIGINT", "VARCHAR", "DOUBLE",
        "FLOAT", "BOOLEAN", "DATE", "TIME", "TIMETZ", "TIMESTAMP", "TIMESTAMPTZ",
        "TIMESTAMP_S", "TIMESTAMP_NS", "INTERVAL", "UUID", "BLOB", "BIT", "JSON",
        "DECIMAL(10,2)", "DECIMAL(38,0)", "ENUM('a', 'it''s', '(x', ']', '\"')",
    ]
)  # fmt: skip


def _nested(children: st.SearchStrategy[str]) -> st.SearchStrategy[str]:
    fields = st.tuples(_names(1), st.lists(children, min_size=5, max_size=5)).map(
        lambda drawn: ", ".join(f"{_quote(n)} {t}" for n, t in zip(*drawn))
    )
    return st.one_of(
        children.map(lambda item: f"{item}[]"),
        children.map(lambda item: f"{item}[3]"),
        fields.map(lambda members: f"STRUCT({members})"),
        fields.map(lambda members: f"UNION({members})"),
        st.tuples(children, children).map(lambda pair: f"MAP({pair[0]}, {pair[1]})"),
    )


TYPES = st.recursive(SCALARS, _nested, max_leaves=4)
DEFAULTS = {
    "INTEGER": ["5", "-3", "1 + 2", "abs(-5)"],
    "VARCHAR": ["'it''s'", "':a b'", "'100%'", "'%s'", r"'\:x'", "concat('(', ')')"],
    "DATE": ["current_date", "DATE '2020-01-01'"],
    "BOOLEAN": ["true", "(1 = 1)"],
    "JSON": ["""'{"a": 1, "b:c": [1, 2]}'"""],
}


@st.composite
def table_ddl(draw: Any, name: str, parent: str = "") -> str:
    """CREATE TABLE with a key, and often a default, index or foreign key."""
    other_case = draw(st.booleans())

    def key(column: str) -> str:
        return _quote(_other_case(column) if other_case else column)

    clauses, constraints = ['"Key" INTEGER'], [f"PRIMARY KEY ({key('Key')})"]
    for column in draw(_names(1)):
        type_ = draw(st.one_of(st.sampled_from(sorted(DEFAULTS)), TYPES))
        clause = f"{_quote(column)} {type_}"
        if type_ in DEFAULTS and draw(st.booleans()):
            clause += f" DEFAULT {draw(st.sampled_from(DEFAULTS[type_]))}"
        if draw(st.booleans()):
            clause += " NOT NULL"
        clauses.append(clause)
        if type_ == "INTEGER":
            extra = draw(st.sampled_from(["", "unique", "check", "generated"]))
            if extra == "unique":
                constraints.append(f"UNIQUE ({key(column)})")
            elif extra == "check":
                constraints.append(f"CHECK ({_quote(column)} > 0 OR '(:a' = ')')")
            elif extra == "generated":
                clauses.append(
                    f'"next" INTEGER GENERATED ALWAYS AS ({_quote(column)} + 1)'
                )
                break
    if parent:
        clauses.append('"ParentKey" INTEGER')
        constraints.append(
            f"FOREIGN KEY ({key('ParentKey')}) "
            f"REFERENCES {_quote(_other_case(parent))} ({key('Key')})"
        )
    return f"CREATE TABLE {_quote(name)} ({', '.join(clauses + constraints)})"


@st.composite
def schemas(draw: Any) -> List[str]:
    first, second = draw(_names(2))[:2]
    return [draw(table_ddl(first)), draw(table_ddl(second, parent=first))]


def _catalog(connection: Any) -> Dict[str, Any]:
    def rows(sql: str) -> List[Tuple[Any, ...]]:
        return sorted(tuple(map(str, row)) for row in connection.exec_driver_sql(sql))

    return {
        "columns": rows(
            "SELECT table_name, column_index, column_name, data_type, is_nullable, "
            "column_default FROM duckdb_columns() WHERE NOT internal"
        ),
        "generated": rows(
            "SELECT table_name FROM duckdb_tables() "
            "WHERE contains(sql, 'GENERATED ALWAYS AS(')"
        ),
        "constraints": rows(
            "SELECT table_name, constraint_type, "
            "list_transform(constraint_column_names, lambda n: n.lower()), "
            "lower(referenced_table), lower(referenced_column_names::VARCHAR), "
            "expression FROM duckdb_constraints() WHERE constraint_type <> 'NOT NULL'"
        ),
    }


@search
@given(schemas())
def test_reflected_tables_recreate_the_schema(statements: List[str]) -> None:
    source, target = (sa.create_engine("duckdb:///:memory:") for _ in range(2))
    with source.connect() as original, target.connect() as copy:
        for statement in statements:
            original.exec_driver_sql(statement)
        metadata = MetaData()
        metadata.reflect(original)
        for table in metadata.tables.values():
            assert table.primary_key.columns.keys() == ["Key"]
        metadata.create_all(copy)
        assert _catalog(copy) == _catalog(original)
        names = inspect(original).get_table_names()
        assert sorted(names) == sorted(metadata.tables)
    source.dispose()
    target.dispose()


# --- Values ---------------------------------------------------------------------

OFFSETS = st.sampled_from(
    [dt.timezone(dt.timedelta(minutes=m)) for m in (0, -180, -210, 345, 840)]
)
TEXT = st.text(
    st.sampled_from("ab,\"'\n\r\t |\\#;%:$1é\U0001f600\ufeff{}[]()"), max_size=8
)
INTEGERS = st.integers(-(2**63), 2**63 - 1)
VALUES: List[Tuple[Any, st.SearchStrategy[Any]]] = [
    (sa.BigInteger(), INTEGERS),
    (HugeInteger(), st.integers(-(2**127) + 1, 2**127 - 1)),
    (sa.String(), TEXT),
    (sa.Boolean(), st.booleans()),
    (sa.Float(), st.floats(allow_nan=False)),
    (sa.Numeric(18, 4), st.decimals(-(10**13), 10**13, places=4)),
    (sa.Date(), st.dates()),
    (sa.DateTime(), st.datetimes()),
    (sa.Time(), st.times()),
    (sa.Time(timezone=True), st.times(timezones=OFFSETS)),
    (sa.Interval(), st.timedeltas(dt.timedelta(-9999), dt.timedelta(9999))),
    (sa.LargeBinary(), st.binary(max_size=8)),
    (
        sa.UUID() if SQLALCHEMY_2 else sa.dialects.postgresql.UUID(as_uuid=True),
        st.uuids(),
    ),
    (sa.JSON(), st.dictionaries(TEXT, st.lists(st.integers(-9, 9)), max_size=3)),
    (sa.ARRAY(sa.String()), st.lists(st.none() | TEXT, max_size=4)),
    (
        Struct({"a": sa.Integer(), "b": sa.String()}),
        st.fixed_dictionaries({"a": st.integers(-9, 9), "b": st.none() | TEXT}),
    ),
    (
        Map(sa.String(), sa.Integer()),
        st.dictionaries(TEXT, st.integers(-9, 9), max_size=3),
    ),
]
TEXT_FILE_TYPES = (
    sa.BigInteger, sa.String, sa.Boolean, sa.Float, sa.Numeric, sa.Date, sa.DateTime,
)  # fmt: skip


@st.composite
def rows_of_a_table(draw: Any, only: Any = object) -> Tuple[List[Any], List[Any]]:
    allowed = [(t, values) for t, values in VALUES if isinstance(t, only)]
    columns = draw(st.lists(st.sampled_from(allowed), min_size=1, max_size=4))
    row = st.tuples(*(st.none() | values for _, values in columns))
    return [type_ for type_, _ in columns], draw(st.lists(row, min_size=2, max_size=6))


def _table(name: str, types: List[Any]) -> Table:
    columns = [Column(f"c{i}", type_) for i, type_ in enumerate(types)]
    return Table(name, MetaData(), *columns)


def _comparable(value: Any) -> Any:
    # Equal times can have different offsets, and 1 == True == 1.0.
    offset = value.utcoffset() if isinstance(value, dt.time) else None
    return type(value), repr(value) if isinstance(value, float) else value, offset


def _stored(connection: Any, table: Table) -> List[Any]:
    rows = connection.execute(select(table).order_by(sa.text("rowid")))
    return [[_comparable(value) for value in row] for row in rows]


@search
@given(rows_of_a_table())
def test_every_insert_path_stores_the_same_values(case: Tuple[Any, Any]) -> None:
    types, rows = case
    single, bulk = _table("single", types), _table("bulk", types)
    records = [{f"c{i}": value for i, value in enumerate(row)} for row in rows]
    engine = sa.create_engine(
        "duckdb:///:memory:", execution_options={"duckdb_copy_threshold": 2}
    )
    with engine.connect() as connection:
        single.create(connection)
        bulk.create(connection)
        for record in records:
            connection.execute(single.insert(), record)
        connection.execute(bulk.insert(), records)
        stored = _stored(connection, single)
        assert _stored(connection, bulk) == stored
        assert stored == [[_comparable(value) for value in row] for row in rows]
    engine.dispose()


@search
@given(rows_of_a_table(only=TEXT_FILE_TYPES), st.sampled_from([1, 2, 100]))
def test_copy_from_rows_stores_the_same_values(case: Any, chunk_size: int) -> None:
    types, rows = case
    single, copied = _table("single", types), _table("copied", types)
    engine = sa.create_engine("duckdb:///:memory:")
    with engine.connect() as connection:
        single.create(connection)
        copied.create(connection)
        for row in rows:
            record = {f"c{i}": value for i, value in enumerate(row)}
            connection.execute(single.insert(), record)
        copy_from_rows(connection, copied, rows, chunk_size=chunk_size)
        assert _stored(connection, copied) == _stored(connection, single)
    engine.dispose()


@search
@given(
    st.sampled_from(
        [
            pair
            for pair in VALUES
            if not isinstance(pair[0], (sa.JSON, Struct, Map, sa.ARRAY))
        ]
    ).flatmap(lambda pair: st.tuples(st.just(pair[0]), pair[1]))
)
def test_inlined_values_equal_bound_values(case: Tuple[Any, Any]) -> None:
    type_, value = case
    engine = sa.create_engine("duckdb:///:memory:")
    statement = select(sa.cast(sa.literal(value, type_), type_).label("v"))
    inlined = str(statement.compile(engine, compile_kwargs={"literal_binds": True}))
    with engine.connect() as connection:
        same = f"SELECT v IS NOT DISTINCT FROM $1 FROM ({inlined})"
        assert connection.scalar(statement) == value
        assert connection.exec_driver_sql(same, (value,)).scalar() is True
    engine.dispose()


# --- Expressions ----------------------------------------------------------------


@pytest.mark.skipif(not SQLALCHEMY_2, reason="SQLAlchemy 1.4 has no // operator")
@search
@given(INTEGERS, (st.integers(-9, 9) | INTEGERS).filter(bool))
def test_floor_division_matches_python(a: int, b: int) -> None:
    engine = sa.create_engine("duckdb:///:memory:")
    left, right = (sa.cast(sa.literal(v), HugeInteger()) for v in (a, b))
    with engine.connect() as connection:
        assert connection.scalar(select(left // right)) == a // b
    engine.dispose()


@search
@given(TEXT, TEXT, TEXT)
def test_text_operators_match_python(before: str, text: str, after: str) -> None:
    engine = sa.create_engine("duckdb:///:memory:")
    value = sa.literal(before + text + after)
    checks = select(
        value.contains(text, autoescape=True),
        value.startswith(before, autoescape=True),
        value.endswith(after, autoescape=True),
        value.contains(after + "z" + before, autoescape=True),
    )
    with engine.connect() as connection:
        assert tuple(connection.execute(checks).one()) == (True, True, True, False)
        inlined = str(checks.compile(engine, compile_kwargs={"literal_binds": True}))
        row = connection.exec_driver_sql(inlined).one()
        assert tuple(row) == (True, True, True, False)
    engine.dispose()
