---
layout: default
title: Troubleshoot DuckDB SQLAlchemy errors
description: Fix NoSuchModuleError, missing tables, SERIAL errors, connection URL mistakes, local file locks and failed MotherDuck connections in Python.
---

# Troubleshoot DuckDB SQLAlchemy errors

Start with the same interpreter, working directory and environment as the
failing application. Avoid printing connection strings or configuration
dictionaries that may contain tokens.

```sh
python -m duckdb_sqlalchemy
```

This prints the installed versions, checks the `duckdb://` engine and reports a
conflicting `duckdb-engine` install. Add `--json` for scripts and agents. The
output never contains a token. The exit code is 1 when it finds a problem.

On Python 3.11 and newer, common errors end with a `Hint:` line in the
traceback. In code, read it from `exc.orig.__notes__`.

## SQLAlchemy cannot load the DuckDB plugin

For `NoSuchModuleError: Can't load plugin: sqlalchemy.dialects:duckdb`,
check that the **dialect** is installed in the active interpreter. The
`duckdb` Python package alone does not register `duckdb://`.

```sh
python -m pip show duckdb-sqlalchemy duckdb-engine duckdb sqlalchemy
```

Install `duckdb-sqlalchemy` if it's missing. If both dialects are present,
[resolve the duplicate registration](migration-from-duckdb-engine.html).
Restart any running kernel or worker, then check the driver.

```python
import sys
from sqlalchemy import create_engine

engine = create_engine("duckdb:///:memory:")
print(sys.executable)
print(engine.dialect.driver)  # duckdb_sqlalchemy
```

## DuckDB reports that SERIAL does not exist

Check the active driver above and any hand-written migration SQL.
DuckDB uses sequences for generated keys. Use an
[autoincrement integer primary key](orm.html) for new models.
For an existing table, inspect its default before creating or replacing a sequence.

## The URL raises ArgumentError

Use `duckdb:///analytics.duckdb` for a relative path, or
`duckdb:////data/analytics.duckdb` for an absolute Unix path.
`duckdb://analytics.duckdb` puts the filename in the host field.
For remote access, use [MotherDuck](motherduck.html) or a
[Quack URL](connection-urls.html#quack-remotes) appropriate to the service.

## My table is missing

- **File**. A relative path resolves from the working directory. Opening a
  missing path can create an empty database. Use an absolute path and
  `?read_only=true` to check an existing file.
- **Memory**. `:memory:` has a private database per connection. The default pool
  reuses a connection within a thread, so a web server's worker threads each see
  an empty database. Use a file or a
  [named in-memory database](configuration.html#pool-defaults-and-concurrency)
  to share state within a process.
- **Transaction**. Use `engine.begin()` or commit explicitly. Closing an
  uncommitted connection can roll back the table creation or inserts.
- **Reflection**. After DDL, call `inspector.clear_cache()` or create a fresh
  inspector. Check the [database and schema](types-and-caveats.html#reflection)
  for attached tables.

## A second connection to an in-memory database fails

`duckdb://` and `:memory:` engines keep one DuckDB connection per thread. While
a `Connection` or `Session` has a transaction open, a second one in the same
thread fails with `cannot start a transaction within a transaction`, and
closing it rolls back the first one's changes. Libraries that take the engine
open a second connection too, and some hide the error. Pass them the open
connection, as in `pd.read_sql(query, conn)` or `inspect(conn)`, or use a file
or a [named in-memory database](configuration.html#pool-defaults-and-concurrency),
where every connection has its own transaction.

## Another process holds a file lock

Close active connections and sessions, then call `engine.dispose()` to close
idle pooled connections. Check notebook kernels and CLI sessions too. A second
writer process cannot take over an open local database. Use one writer process
or open the file read-only in every process for concurrent reads.
[Pool settings and concurrency](configuration.html#pool-defaults-and-concurrency)

## The file is open with a different configuration

`Can't open a connection to same database file with a different configuration`
means this process already has the file open with other settings, such as another
`read_only` value or `threads`. Reuse one engine per file. To change the
settings, call `engine.dispose()` on the first engine before connecting again.

A plain `duckdb.connect()` to the same file conflicts as well, because the
dialect identifies itself with the `custom_user_agent` setting. Take the driver
connection from the engine instead:

```python
raw = engine.raw_connection()
raw.driver_connection.execute("SELECT 42").fetchall()
raw.close()
```

## A foreign key blocks a delete or update

`Violates foreign key constraint because key ... is still referenced` can appear
even when the same transaction already deleted the children. `FOREIGN KEY
constraints cannot use CASCADE` comes from `ondelete=` or `onupdate=`.
[Foreign keys in the ORM](orm.html#foreign-keys) shows both ways around it.

## Two transactions changed the same rows

`Conflict on update!` means another open transaction changed those rows first.
Roll back and run the whole transaction again, not only the failed statement.
`duckdb_retry_on_transient` does not cover this case.

`Catalog write-write conflict` means that two open transactions created, altered
or dropped the same table, view or schema. Retry it the same way, and run schema
changes from one place, such as a migration step before the workers start.

## A table function is used as a scalar function

`select(read_parquet(path))` needs column names. Pass `columns=`, or select
everything from the function:

```python
from sqlalchemy import select, text
from duckdb_sqlalchemy import read_parquet

named = select(read_parquet("orders.parquet", columns=["id"]).c.id)
everything = select(text("*")).select_from(read_parquet("orders.parquet"))
```

## A nested transaction fails

DuckDB does not support savepoints. Replace `begin_nested()` with one outer
transaction, or split independent operations into separate transactions if
partial commits are acceptable. `with_for_update()` does not lock rows.
[Transaction limits](types-and-caveats.html#unsupported-statements)

## MotherDuck rejects the connection

Install `"duckdb-sqlalchemy[motherduck]"`, check the
[supported clients](motherduck.html#duckdb-versions), and verify that the application
process receives `MOTHERDUCK_TOKEN`. Check access to the named database.
A token in a URL can leak through logs. See [token configuration](motherduck.html#tokens).

If you still need help, [file an issue](https://github.com/leonardovida/duckdb-sqlalchemy/issues)
with the output of `python -m duckdb_sqlalchemy` and a minimal example using synthetic data.
Remove credentials and private paths from tracebacks.
