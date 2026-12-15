---
layout: default
title: Which DuckDB engine should you use with SQLAlchemy?
description: Compare duckdb-sqlalchemy, duckdb-engine and the native duckdb Python client for ORM models, Alembic migrations, file queries and MotherDuck.
---

# Which DuckDB engine should you use with SQLAlchemy?

For a new **SQLAlchemy 2** application that needs DuckDB, start with
**`duckdb-sqlalchemy`**. It registers `duckdb://` for `create_engine()`, creates
sequences for integer keys, integrates with Alembic and lets you use Parquet in
a Core query. If you only need to run SQL in Python, the native `duckdb` package
is the simpler starting point.

## Compare the Python packages

DuckDB executes the queries in all three cases. A SQLAlchemy dialect translates
Python expressions, types and schema operations into work DuckDB can perform.
SQLAlchemy's `Engine` manages connections through that dialect.

| Package | Python entry point | When to choose it |
| --- | --- | --- |
| [duckdb-sqlalchemy](https://pypi.org/project/duckdb-sqlalchemy/) | `create_engine("duckdb:///:memory:")` | You use SQLAlchemy 2 Core, ORM sessions or Alembic, or want SQLAlchemy helpers for Arrow, Parquet, MotherDuck or Quack. |
| [duckdb-engine](https://github.com/Mause/duckdb_engine) | `create_engine("duckdb:///:memory:")` | Your application or a third-party tool depends on `duckdb_engine` imports or its behavior. Test the switch in isolation. |
| [duckdb](https://duckdb.org/docs/stable/clients/python/overview) | `duckdb.connect()` | You're writing SQL or using DuckDB's relation API directly and have no need for SQLAlchemy metadata, sessions or tooling. |

`duckdb-sqlalchemy` is a fork of `duckdb-engine`. It installs the native DuckDB
client as a dependency. **Install just one SQLAlchemy dialect per environment**
because both dialects claim the same URL scheme.

## What changes between the two dialects?

| Task | Upstream `duckdb-engine` documentation | `duckdb-sqlalchemy` |
| --- | --- | --- |
| Generate an integer primary key | [Define a sequence explicitly](https://github.com/Mause/duckdb_engine#auto-incrementing-id-columns) to avoid PostgreSQL `SERIAL`. | [Declare a primary key](orm.html). The dialect creates and drops its implicit sequence with the table. |
| Run Alembic migrations | [Define an implementation class](https://github.com/Mause/duckdb_engine#alembic-integration) for the dialect. | [Use the registered implementation](alembic.html), including DuckDB-specific type comparison. |
| Choose the driver explicitly | The [upstream quickstart](https://github.com/Mause/duckdb_engine#usage) uses `duckdb://`. | Use `duckdb+duckdb_sqlalchemy:///:memory:` to select this dialect unambiguously. |

For a working application, check schema discovery, numeric results and rollback
before replacing a dependency. The [migration guide](migration-from-duckdb-engine.html)
includes a driver check and rollback plan.

## What you get

- **An application database.** Use [typed ORM models](orm.html) and inspect
  [existing tables and attached catalogs](types-and-caveats.html#reflection).
- **File analytics.** [Aggregate a Parquet file](parquet.html), query CSV, or
  [stream Arrow batches](performance.html#bounded-arrow-reads).
- **Remote connections.** [MotherDuck](motherduck.html) uses `duckdb:///md:`.
  Use `duckdb+quack://` for a [proxied Quack session](connection-urls.html#quack-remotes)
  or [`ATTACH` with `duckdb://`](olap.html#attach-for-multi-database-analytics) to join local and remote tables.

## When to reconsider

If your application relies on savepoints, row locks or many independent
processes writing the same local file, review [transaction limits](types-and-caveats.html#unsupported-statements)
and [concurrency](configuration.html#pool-defaults-and-concurrency) before committing to DuckDB.
Changing the SQLAlchemy dialect cannot add these database features.

For performance-sensitive work, compare [the same workload and data](performance.html#reproduce-timings-and-memory)
in your environment. The project's [test matrix](adoption.html) checks compatibility.
It does not establish a universal speed ranking.

## Quick start

```sh
python -m pip install duckdb-sqlalchemy
```

```python
from sqlalchemy import create_engine, text

engine = create_engine("duckdb:///:memory:")
with engine.connect() as conn:
    assert conn.execute(text("SELECT 42")).scalar_one() == 42
```

[Write your first table](getting-started.html#local-duckdb) or [connect an existing database](connection-urls.html).
