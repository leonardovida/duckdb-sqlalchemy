"""SQL rendered without an engine runs unchanged, also with ``%`` in it."""

import io
import subprocess
import sys
from typing import Any, List

import duckdb
import pytest
from sqlalchemy import (
    Column,
    Integer,
    MetaData,
    String,
    Table,
    create_mock_engine,
    func,
    select,
    text,
)

from duckdb_sqlalchemy import Dialect


def test_offline_migration_keeps_percent_signs() -> None:
    pytest.importorskip("alembic")
    from alembic.migration import MigrationContext
    from alembic.operations import Operations

    script = io.StringIO()
    context = MigrationContext.configure(
        url="duckdb://", opts={"as_sql": True, "output_buffer": script}
    )
    op = Operations(context)
    op.create_table(
        "sale%",
        Column("id", Integer, primary_key=True),
        Column("rate", String, server_default="10%"),
        Column(
            "year", String, server_default=text("strftime(DATE '2026-05-04', '%Y')")
        ),
    )
    op.execute("INSERT INTO \"sale%\" (rate) VALUES ('5%')")
    op.execute(text('INSERT INTO "sale%" DEFAULT VALUES'))

    conn = duckdb.connect()
    conn.execute(script.getvalue())
    rows = conn.execute('SELECT * FROM "sale%" ORDER BY id').fetchall()
    assert rows == [(1, "5%", "2026"), (2, "10%", "2026")]


def test_offline_migration_when_alembic_is_imported_last() -> None:
    pytest.importorskip("alembic")
    code = (
        "import duckdb_sqlalchemy\n"
        "from alembic.migration import MigrationContext\n"
        "context = MigrationContext.configure(url='duckdb://', opts={'as_sql': True})\n"
        "print(type(context.impl).__name__)"
    )
    output = subprocess.check_output([sys.executable, "-c", code], text=True)
    assert output.strip() == "DuckDBImpl"


def test_mock_engine_ddl_keeps_percent_signs() -> None:
    conn = duckdb.connect()

    def run(statement: Any, *args: Any, **kwargs: Any) -> None:
        conn.execute(str(statement.compile(dialect=engine.dialect)))

    engine = create_mock_engine("duckdb://", run)
    metadata = MetaData()
    Table(
        "sale%",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("rate", String, server_default="10%"),
    )
    metadata.create_all(engine, checkfirst=False)
    conn.execute('INSERT INTO "sale%" DEFAULT VALUES')
    assert conn.execute('SELECT * FROM "sale%"').fetchall() == [(1, "10%")]


def test_compiled_query_runs_on_a_duckdb_connection() -> None:
    day = func.make_date(2026, 5, 4)
    query = select(func.strftime(day, "%d%%"), text("'5%'"), func.length("abc") % 2)
    compiled = query.compile(dialect=Dialect())
    names: List[str] = list(compiled.positiontup or [])
    values = [compiled.params[name] for name in names]
    assert duckdb.connect().execute(str(compiled), values).fetchall() == [
        ("04%", "5%", 1)
    ]
