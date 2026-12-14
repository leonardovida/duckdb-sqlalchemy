---
layout: default
title: Troubleshoot DuckDB SQLAlchemy errors
description: Fix NoSuchModuleError, missing tables, SERIAL errors, connection URL mistakes, local file locks and failed MotherDuck connections in Python.
---

# Troubleshoot DuckDB SQLAlchemy errors

Start with the same interpreter, working directory and environment as the
failing application. Avoid printing connection strings or configuration
dictionaries that may contain tokens.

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
  `connect_args={"read_only": True}` to check an existing file.
- **Memory**. `:memory:` has a private database per connection. The default pool
  reuses a connection within a thread. Use a file or a
  [named in-memory database](configuration.html#pool-defaults-and-concurrency)
  to share state within a process.
- **Transaction**. Use `engine.begin()` or commit explicitly. Closing an
  uncommitted connection can roll back the table creation or inserts.
- **Reflection**. After DDL, call `inspector.clear_cache()` or create a fresh
  inspector. Check the [database and schema](types-and-caveats.html#reflection)
  for attached tables.

## Another process holds a file lock

Close active connections and sessions, then call `engine.dispose()` to close
idle pooled connections. Check notebook kernels and CLI sessions too. A second
writer process cannot take over an open local database. Use one writer process
or open the file read-only in every process for concurrent reads.
[Pool settings and concurrency](configuration.html#pool-defaults-and-concurrency)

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
with the versions, operating system and a minimal example using synthetic data.
Remove credentials and private paths from tracebacks.
