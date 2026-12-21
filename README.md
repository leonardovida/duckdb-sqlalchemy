<div align="center">

# DuckDB SQLAlchemy

**SQLAlchemy for DuckDB and MotherDuck**

[![PyPI version](https://img.shields.io/pypi/v/duckdb-sqlalchemy)](https://pypi.org/project/duckdb-sqlalchemy/)
[![Test matrix](https://img.shields.io/github/actions/workflow/status/leonardovida/duckdb-sqlalchemy/pythonapp.yaml?branch=main&label=tests)](https://github.com/leonardovida/duckdb-sqlalchemy/actions/workflows/pythonapp.yaml)
[![MIT license](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/LICENSE.txt)
[![Python versions](https://img.shields.io/pypi/pyversions/duckdb-sqlalchemy)](https://pypi.org/project/duckdb-sqlalchemy/)

[Docs](https://leonardovida.github.io/duckdb-sqlalchemy/) ·
[Examples](https://github.com/leonardovida/duckdb-sqlalchemy/tree/main/examples) ·
[Migration guide](https://leonardovida.github.io/duckdb-sqlalchemy/migration-from-duckdb-engine.html) ·
[Releases](https://github.com/leonardovida/duckdb-sqlalchemy/releases)

</div>

The `duckdb-sqlalchemy` dialect adds `duckdb://` support to `create_engine()`.
Query Parquet files with SQLAlchemy Core, map tables to Python classes with
the ORM, and manage schema changes with Alembic.

## Installation

DuckDB and SQLAlchemy are installed automatically.

```sh
python -m pip install duckdb-sqlalchemy
```

## Create a DuckDB engine

Use an in-memory database to run a query without a server, credentials, or input files.

```python
from sqlalchemy import create_engine, text

engine = create_engine("duckdb:///:memory:")

with engine.connect() as conn:
    total = conn.execute(
        text("SELECT sum(i) FROM range(1, :stop) AS t(i)"), {"stop": 6}
    ).scalar_one()
    print(total)  # 15
```

Use `engine.begin()` for writes. Leaving the block commits on success and rolls
back on error. [Create a table and query it from a new connection](https://leonardovida.github.io/duckdb-sqlalchemy/getting-started.html).

**Already using `duckdb-engine`?** Both packages register `duckdb://`. Install one
per environment. This project is a fork of [Mause/duckdb_engine](https://github.com/Mause/duckdb_engine).
[Compare the dialects](https://leonardovida.github.io/duckdb-sqlalchemy/overview.html)
or [migrate an existing application](https://leonardovida.github.io/duckdb-sqlalchemy/migration-from-duckdb-engine.html).

## Choose a connection URL

| Target | Pass to `create_engine()` | Default pool |
| --- | --- | --- |
| In memory, private to a thread | `duckdb:///:memory:` | `SingletonThreadPool` |
| Local file, relative to the working directory | `duckdb:///analytics.duckdb` | `QueuePool` |
| Absolute file path on Linux or macOS | `duckdb:////data/analytics.duckdb` | `QueuePool` |
| MotherDuck workspace or database | `duckdb:///md:` or `duckdb:///md:my_db` | `NullPool` |
| [Proxied Quack session](https://leonardovida.github.io/duckdb-sqlalchemy/connection-urls.html#quack-remotes) | `duckdb+quack://:token@host:port/catalog` | `NullPool` |

For **MotherDuck**, install `python -m pip install "duckdb-sqlalchemy[motherduck]"`.
Supply `MOTHERDUCK_TOKEN` through your environment and keep it out of connection
strings. See [authentication and read scaling](https://leonardovida.github.io/duckdb-sqlalchemy/motherduck.html).
For **non-proxied Quack access**, keep `duckdb://` and [attach a remote catalog](https://leonardovida.github.io/duckdb-sqlalchemy/olap.html#attach-for-multi-database-analytics) to join local and remote tables.
For a **proxied session**, build the URL with `URL.create` and check
[TLS and server-side parameter logging](https://leonardovida.github.io/duckdb-sqlalchemy/connection-urls.html#quack-limitations-and-workarounds).

## Map a table and generate primary keys

The dialect creates a DuckDB sequence for an autoincrement integer primary key.
This example inserts two orders without assigning IDs, then uses a new session to
read the committed total.

```python
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column


class Base(DeclarativeBase):
    pass


class Order(Base):
    __tablename__ = "orders"
    id: Mapped[int] = mapped_column(primary_key=True)
    amount: Mapped[int]


engine = create_engine("duckdb:///:memory:")
Base.metadata.create_all(engine)

with Session(engine) as session, session.begin():
    session.add_all([Order(amount=12), Order(amount=18)])

with Session(engine) as session:
    print(session.scalar(select(func.sum(Order.amount))))  # 30
```

[ORM, sequences, and reflection](https://leonardovida.github.io/duckdb-sqlalchemy/orm.html) ·
[Alembic migrations](https://leonardovida.github.io/duckdb-sqlalchemy/alembic.html)

## Read Parquet with SQLAlchemy

For an existing `orders.parquet` with `region` and `amount` columns, let DuckDB
group rows directly in the file. Only the totals come back to Python.

```python
from sqlalchemy import create_engine, func, select
from duckdb_sqlalchemy import read_parquet

orders = read_parquet("orders.parquet", columns=["region", "amount"])
query = select(orders.c.region, func.sum(orders.c.amount)).group_by(orders.c.region)
with create_engine("duckdb:///:memory:").connect() as conn:
    print(conn.execute(query).all())
```

[Try a self-contained Parquet round trip](https://leonardovida.github.io/duckdb-sqlalchemy/parquet.html)
or [join a snapshot to a live table](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/examples/snapshot_live_join.py).
Install `"duckdb-sqlalchemy[arrow,pandas]"` for the optional Arrow and pandas integrations.

## Work with a coding agent

The package describes itself, so an agent can start from the installed copy.

```sh
python -m duckdb_sqlalchemy --json
python -c "import duckdb_sqlalchemy; help(duckdb_sqlalchemy.read_parquet)"
```

The first command reports versions, checks the `duckdb://` engine and flags a
conflicting `duckdb-engine` install. It says whether a MotherDuck token is set,
never its value. On Python 3.11+, common DuckDB errors carry a hint with the fix
and a link to the matching guide.

To give an agent the documentation, paste this into its instructions.

```text
Use duckdb-sqlalchemy for DuckDB. Before writing code, read
https://leonardovida.github.io/duckdb-sqlalchemy/llms.txt
```

The [guide index](https://leonardovida.github.io/duckdb-sqlalchemy/llms.txt) is short and links to each page.
The [full guide text](https://leonardovida.github.io/duckdb-sqlalchemy/llms-full.txt) combines them in one file. Replace `.html`
with `.md` in any guide URL to get that page as Markdown.

## Find the right guide

| Task | Start here |
| --- | --- |
| Connect SQL Lab and charts to a DuckDB server | [Apache Superset 6 and 7.0.0rc3](https://leonardovida.github.io/duckdb-sqlalchemy/superset.html) |
| Set memory, threads, read-only mode or pool size | [Connection URLs](https://leonardovida.github.io/duckdb-sqlalchemy/connection-urls.html) · [Configuration](https://leonardovida.github.io/duckdb-sqlalchemy/configuration.html) |
| Use DataFrames, Jupyter or Arrow batches | [pandas](https://leonardovida.github.io/duckdb-sqlalchemy/pandas-jupyter.html) · [Arrow](https://leonardovida.github.io/duckdb-sqlalchemy/performance.html#bounded-arrow-reads) |
| Import CSV, export partitions or attach databases | [Table functions and COPY](https://leonardovida.github.io/duckdb-sqlalchemy/olap.html) |
| Choose an insert path or benchmark a workload | [Performance and exact values](https://leonardovida.github.io/duckdb-sqlalchemy/performance.html) |
| Configure a MotherDuck app | [Reader pools and writers](https://leonardovida.github.io/duckdb-sqlalchemy/motherduck.html#choose-a-connection-pattern) · [Dives](https://leonardovida.github.io/duckdb-sqlalchemy/dives.html) |
| Diagnose an error or upgrade safely | [Troubleshooting](https://leonardovida.github.io/duckdb-sqlalchemy/troubleshooting.html) · [Behavior changes](https://leonardovida.github.io/duckdb-sqlalchemy/breaking-changes.html) |

## Compatibility and limits

- **Python** 3.10 through 3.15. **SQLAlchemy** 2.0 or 2.1. Use 2.0.45 or newer on Python 3.14+, and Python 3.11+ for SQLAlchemy 2.1.
- **Superset 6** can use SQLAlchemy 1.4.54 on Python 3.11 or 3.12 with [duckdb-sqlalchemy 2.0.1.4 or newer](https://leonardovida.github.io/duckdb-sqlalchemy/superset.html#choose-a-compatible-installation). Use SQLAlchemy 2.x for the full application API.
- **DuckDB** 1.3 through 2.0.x. DuckDB 2.x requires Python 3.11+. Python 3.15 requires DuckDB 2.x. [MotherDuck has its own client window](https://leonardovida.github.io/duckdb-sqlalchemy/motherduck.html#duckdb-versions). The proxied Quack dialect requires DuckDB 2.0+.
- DuckDB has **no savepoints or row locks**. `begin_nested()` raises and `with_for_update()` is ignored. Check the [type and SQL reference](https://leonardovida.github.io/duckdb-sqlalchemy/types-and-caveats.html) before porting an application.
- **Foreign keys** are checked on every statement and have no `ON DELETE` actions. Read [how to delete parents and children](https://leonardovida.github.io/duckdb-sqlalchemy/orm.html#foreign-keys) before porting ORM cascades.

See [tested configurations and integration checks](https://leonardovida.github.io/duckdb-sqlalchemy/adoption.html).

## Contribute

From a checkout with [uv](https://docs.astral.sh/uv/) installed, run the following.

```sh
uv sync --extra dev --extra devtools
uv run python -m pytest -q
uv run pre-commit run --all-files
```

Use `uv run nox -s tests` for the full local compatibility matrix.
[Contributor guidelines](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/AGENTS.md) ·
[Report a bug](https://github.com/leonardovida/duckdb-sqlalchemy/issues) ·
[MIT license](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/LICENSE.txt)
