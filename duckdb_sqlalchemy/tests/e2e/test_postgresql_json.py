"""Operators of postgresql.JSON and JSONB give PostgreSQL's results on DuckDB."""

import sys
from typing import Any, List

import pytest
from sqlalchemy import Column, Integer, MetaData, String, Table, cast, select
from sqlalchemy.dialects.postgresql import ARRAY, JSON, JSONB, array
from sqlalchemy.engine import Connection
from sqlalchemy.exc import DBAPIError

from .conftest import EngineFactory

documents = Table(
    "documents",
    MetaData(),
    Column("id", Integer, primary_key=True, autoincrement=False),
    Column("data", JSONB),
    Column("plain", JSON),
    Column("wanted", String),
    Column("several", ARRAY(String)),
)
VALUES: List[Any] = [
    {"a": {"b": [1, "x"]}, "n": None, "it's": 1},
    ["a", "b", 3, ["c"]],
    "a",
    [],
    {},
]


@pytest.fixture
def connection(make_engine: EngineFactory) -> Any:
    with make_engine("duckdb://").connect() as connection:
        documents.create(connection)
        connection.execute(
            documents.insert(),
            [
                {
                    "id": index,
                    "data": value,
                    "plain": value,
                    "wanted": "a",
                    "several": ["a", "b"],
                }
                for index, value in enumerate(VALUES)
            ],
        )
        yield connection


def _matches(connection: Connection, condition: Any) -> List[int]:
    query = select(documents.c.id).where(condition).order_by(documents.c.id)
    return list(connection.execute(query).scalars())


@pytest.mark.parametrize("column", ["data", "plain"])
def test_path_astext(column: str, connection: Connection) -> None:
    member = documents.c[column]
    first = select(
        member[("a", "b", 1)].astext,
        member[("a", "b", 0)].astext.cast(Integer),
        member[("a", "b")].astext,
        member[("a", "missing")].astext,
    ).where(documents.c.id == 0)
    assert tuple(connection.execute(first).one()) == ("x", 1, '[1,"x"]', None)
    assert _matches(connection, member[("a", "b", 1)].astext == "x") == [0]


def test_key_tests(connection: Connection) -> None:
    data = documents.c.data
    # Object keys, strings in an array and a string itself count, as in
    # PostgreSQL. Members of nested values, such as "c", do not.
    assert _matches(connection, data.has_key("a")) == [0, 1, 2]
    assert _matches(connection, ~data.has_key("a")) == [3, 4]
    assert _matches(connection, data.has_key("n")) == [0]
    assert _matches(connection, data.has_key("it's")) == [0]
    assert _matches(connection, data.has_key("c")) == []
    assert _matches(connection, data.has_key("3")) == []
    assert _matches(connection, data["a"].has_key("b")) == [0]
    assert _matches(connection, data.has_key(documents.c.wanted)) == [0, 1, 2]


def test_key_tests_with_several_keys(connection: Connection) -> None:
    data = documents.c.data
    assert _matches(connection, data.has_any(array(["b", "n"]))) == [0, 1]
    assert _matches(connection, data.has_all(array(["a", "n"]))) == [0]
    assert _matches(connection, data.has_all(array(["a", "b"]))) == [1]
    assert _matches(connection, data.has_any(documents.c.several)) == [0, 1, 2]
    assert _matches(connection, data.has_all(cast(["a"], ARRAY(String)))) == [0, 1, 2]
    combined = data.has_key("a") & data.has_any(array(["b"])) & (documents.c.id < 9)
    assert _matches(connection, combined) == [1]


@pytest.mark.skipif(sys.version_info < (3, 11), reason="needs exception notes")
def test_containment_fails_with_a_hint(connection: Connection) -> None:
    with pytest.raises(DBAPIError) as error:
        _matches(connection, documents.c.data.contains({"a": 1}))
    assert "json_contains" in error.value.orig.__notes__[0]  # type: ignore[union-attr]
