"""DuckDB 2.0 trigger inspection and Alembic table replacement."""

from pathlib import Path

import duckdb
import pytest
from packaging.version import Version
from sqlalchemy import Column, Integer, MetaData, Table, inspect
from sqlalchemy.exc import NoSuchTableError

from .conftest import EngineFactory

requires_triggers = pytest.mark.skipif(
    Version(duckdb.__version__) < Version("2.0.0.dev0"), reason="DuckDB 2.0 triggers"
)


@requires_triggers
def test_trigger_reflection_resolves_the_table_first(
    make_engine: EngineFactory, db_path: Path
) -> None:
    with make_engine(db_path).begin() as conn:
        conn.exec_driver_sql("CREATE TABLE items (id INT)")
        conn.exec_driver_sql("CREATE TABLE audit (item_id INT)")
        conn.exec_driver_sql(
            'CREATE TRIGGER "Log insert" AFTER INSERT ON items '
            "FOR EACH ROW INSERT INTO audit VALUES (new.id)"
        )
        conn.exec_driver_sql("CREATE TEMP TABLE items (other INT)")
        inspector = inspect(conn)
        assert inspector.get_triggers("items") == []
        with pytest.raises(NoSuchTableError):
            inspector.get_triggers("absent")
        (trigger,) = inspector.get_triggers("ITEMS", schema="app.main")
        assert trigger["name"] == "Log insert"
        assert trigger["timing"] == "AFTER"
        assert trigger["event"] == "INSERT"
        assert trigger["for_each"] == "ROW"
        assert "INSERT INTO audit" in trigger["sql"]
        conn.exec_driver_sql("INSERT INTO app.main.items VALUES (7)")
        assert conn.exec_driver_sql("SELECT * FROM audit").all() == [(7,)]
        conn.exec_driver_sql('DROP TRIGGER "Log insert" ON app.main.items')
        inspector.clear_cache()
        assert inspector.get_triggers("ITEMS", schema="app.main") == []


@requires_triggers
@pytest.mark.parametrize("explicit_batch", [False, True])
def test_alembic_refuses_to_lose_a_trigger(
    make_engine: EngineFactory, db_path: Path, explicit_batch: bool
) -> None:
    pytest.importorskip("alembic")
    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    from alembic.util import CommandError

    with make_engine(db_path).begin() as conn:
        items = Table(
            "items",
            MetaData(),
            Column("id", Integer, primary_key=True),
            Column("old", Integer),
            implicit_returning=False,
        )
        items.create(conn)
        conn.exec_driver_sql("CREATE INDEX item_ids ON items(id)")
        conn.exec_driver_sql("CREATE TABLE audit (item_id INT)")
        conn.exec_driver_sql(
            "CREATE TRIGGER log_insert AFTER INSERT ON items "
            "FOR EACH ROW INSERT INTO audit VALUES (new.id)"
        )
        op = Operations(MigrationContext.configure(conn))
        with pytest.raises(CommandError, match="would drop triggers: log_insert"):
            if explicit_batch:
                with op.batch_alter_table(
                    "items", recreate="always", copy_from=items
                ) as batch:
                    batch.drop_column("old")
            else:
                op.drop_column("items", "old")
        assert conn.execute(items.insert().values(old=42)).inserted_primary_key == (1,)
        assert conn.exec_driver_sql("SELECT * FROM audit").all() == [(1,)]
        assert conn.exec_driver_sql("SELECT * FROM items").all() == [(1, 42)]
        conn.exec_driver_sql("DROP TRIGGER log_insert ON items")
        op.drop_column("items", "old")
        assert conn.exec_driver_sql("SELECT * FROM items").all() == [(1,)]


@requires_triggers
def test_batch_checks_the_translated_table_for_triggers(
    make_engine: EngineFactory, db_path: Path
) -> None:
    pytest.importorskip("alembic")
    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    from alembic.util import CommandError

    with make_engine(db_path).begin() as conn:
        conn.exec_driver_sql("CREATE SCHEMA tenant")
        conn.exec_driver_sql("CREATE TABLE main.items (id INT, old INT)")
        conn.exec_driver_sql("CREATE TABLE tenant.items (id INT, old INT)")
        conn.exec_driver_sql("CREATE TABLE audit (id INT)")
        conn.exec_driver_sql(
            "CREATE TRIGGER log_insert AFTER INSERT ON tenant.items "
            "INSERT INTO audit VALUES (1)"
        )
        items = Table(
            "items", MetaData(), Column("id", Integer), Column("old", Integer)
        )
        conn.execution_options(schema_translate_map={None: "tenant"})
        op = Operations(MigrationContext.configure(conn))
        with pytest.raises(CommandError, match="would drop triggers: log_insert"):
            with op.batch_alter_table(
                "items", recreate="always", copy_from=items
            ) as batch:
                batch.drop_column("old")
        conn.execute(items.insert().values(id=1, old=42))
        assert conn.exec_driver_sql("SELECT * FROM audit").all() == [(1,)]
        assert conn.exec_driver_sql("SELECT * FROM main.items").all() == []
