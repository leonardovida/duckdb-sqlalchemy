---
layout: default
title: Get started with DuckDB and SQLAlchemy in Python
description: Install duckdb-sqlalchemy, run a parameterized query, commit rows to a DuckDB file and check them from a new connection.
---

# Get started with DuckDB and SQLAlchemy

Install `duckdb-sqlalchemy` and pass `duckdb:///:memory:` to `create_engine()`.
You'll run a query in memory, then save orders to a file and read them back.
All examples on this page run locally except the optional MotherDuck connection.

## Install

Use Python 3.10 or newer in a fresh virtual environment. The package installs
the DuckDB Python client and SQLAlchemy. If you already depend on `duckdb-engine`,
[check the migration steps](migration-from-duckdb-engine.html) first.

```sh
python -m pip install duckdb-sqlalchemy
```

## In-memory DuckDB

Use `text()` for SQL and pass values separately. DuckDB's `range` excludes its
upper bound, so the numbers below are 1 through 5.

```python
from sqlalchemy import create_engine, text

engine = create_engine("duckdb:///:memory:")
with engine.connect() as conn:
    total = conn.execute(
        text("SELECT sum(i) FROM range(1, :stop) AS t(i)"), {"stop": 6}
    ).scalar_one()
    assert total == 15
    print(total)
```

If the driver fails to load, [check the Python environment and dialect](troubleshooting.html#sqlalchemy-cannot-load-the-duckdb-plugin).
An anonymous in-memory database lasts as long as its connection. Another thread
gets its own database with the default pool.

## Local DuckDB

Run this in a writable directory. It creates `shop.duckdb` and a table called
`demo_orders`. The two fixed IDs make the example safe to repeat in the example
database. `engine.begin()` commits both inserts on success, or rolls back if
an exception escapes the block.

```python
from sqlalchemy import create_engine, text

engine = create_engine("duckdb:///shop.duckdb")
with engine.begin() as conn:
    conn.execute(text(
        "CREATE TABLE IF NOT EXISTS demo_orders (id INTEGER PRIMARY KEY, amount INTEGER)"
    ))
    conn.execute(
        text("INSERT INTO demo_orders VALUES (:id, :amount) ON CONFLICT DO NOTHING"),
        [{"id": 1, "amount": 12}, {"id": 2, "amount": 18}],
    )

engine.dispose()  # Close idle connections before reopening the file.
with engine.connect() as conn:
    print(conn.execute(text("SELECT sum(amount) FROM demo_orders")).scalar_one())  # 30
```

For an existing file, use `connect_args={"read_only": True}` to catch path
mistakes before accidentally creating a new database. See
[pooling and concurrency](configuration.html#pool-defaults-and-concurrency).

## Connection URLs

| Where the data lives | Engine URL |
| --- | --- |
| Temporary database | `duckdb:///:memory:` |
| Working directory | `duckdb:///shop.duckdb` |
| Absolute Unix path | `duckdb:////data/shop.duckdb` |
| MotherDuck | `duckdb:///md:my_db` |
| DuckDB server | [Quack URL and TLS setup](connection-urls.html#quack-remotes) |

A relative file path starts after three slashes. An absolute Unix path adds its
own leading slash. [Build a URL in Python](connection-urls.html#url-helper) to set
options such as `memory_limit`.

## MotherDuck

Install the extra to select a compatible DuckDB client. Set `MOTHERDUCK_TOKEN`
in the process environment using your secret manager. Replace `my_db` with a
database your token can read.

```sh
python -m pip install "duckdb-sqlalchemy[motherduck]"
```

```python
from sqlalchemy import create_engine, text

engine = create_engine("duckdb:///md:my_db")
with engine.connect() as conn:
    print(conn.execute(text("SELECT current_database()")).scalar_one())
```

[Choose a MotherDuck connection pattern](motherduck.html#choose-a-connection-pattern)
for multiple readers or writers.

## Next steps

- [Map a table to a Python class and generate IDs](orm.html).
- [Write a Parquet file and query it with Core](parquet.html).
- [Use a pandas DataFrame in a query](pandas-jupyter.html).
