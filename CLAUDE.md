# CLAUDE.md

Guidance for Claude Code in this repository. `AGENTS.md` is the canonical source
for commands, style, testing, and PR rules; read it first. This file only adds
architecture notes that are useful when changing the dialect.

## Project Overview

SQLAlchemy dialect for DuckDB and MotherDuck. Provides SQLAlchemy Core + ORM
support with MotherDuck-specific helpers for connection URLs, pooling, and read
scaling.

## Architecture

The dialect extends PostgreSQL's dialect (`PGDialect_psycopg2`) since DuckDB's
SQL is PostgreSQL-compatible. `duckdb_sqlalchemy/__init__.py` only exports the
public API. See `ARCHITECTURE.md` for the module map and invariants.

- **Dialect** (`_dialect.py`): connecting, transactions, retries and bulk inserts. It inherits reflection from `_reflection.py`
- **ConnectionWrapper/CursorWrapper** (`_dbapi.py`): DBAPI wrappers around `duckdb.DuckDBPyConnection` with special handling for `register`, `commit`, and transaction isolation queries
- **_compiler.py / _ddl.py / _execution.py**: SELECT and DML compilation, DDL with implicit sequences, and RETURNING/Arrow results
- **_hints.py**: notes attached to common DuckDB errors
- **url.py / motherduck.py**: URL builders (`URL`, `MotherDuckURL`) and helpers for token handling, attach modes, and read scaling
- **_pool.py**: default pool selection and `pool=` overrides
- **datatypes.py**: DuckDB type mappings (`ISCHEMA_NAMES`)
- **olap.py**: table functions (`read_parquet`, `read_csv`, ...) and MotherDuck `md_*` helpers
- **config.py**: DuckDB configuration handling and extension loading
- **bulk.py**: COPY helpers (`copy_from_parquet`, `copy_from_csv`, `copy_from_rows`, `copy_to_parquet`)

## Key Implementation Details

- The DBAPI paramstyle is `numeric_dollar`.
- Pool defaults: `SingletonThreadPool` for `:memory:` and `duckdb://`,
  `QueuePool` for files and named `:memory:name` databases, `NullPool` for
  MotherDuck (`md:`/`motherduck:`).
- A plain `:memory:` database is private to its thread: `SingletonThreadPool`
  opens one connection per thread and each gets its own database.
- Bulk inserts from `duckdb_copy_threshold` rows (default 1000) register an Arrow table (pandas fallback) and run `INSERT ... SELECT`. `_bulk_insert.py` declines batches whose values Arrow or pandas would change. `docs/performance.md` lists the cases; update that list when the checks change.
- Reflection methods share one relation lookup per Inspector through `info_cache` (`_duckdb_relation_rows`).
- MotherDuck tokens are read from `MOTHERDUCK_TOKEN` (or `motherduck_token`) for MotherDuck databases.

## Release Notes and Breaking Changes

Release notes are in `CHANGELOG.md` (and the GitHub releases). Every breaking
or behavior change is indexed by version in `docs/breaking-changes.md`. Read its
"Unreleased" section before changing dialect behavior, and add an entry there in
the same PR when users could notice the change. Testing rules, including the
preference for end-to-end tests in `duckdb_sqlalchemy/tests/e2e/`, are in
`AGENTS.md`.

## Supported Versions

`noxfile.py` is the source of truth. It tests Python 3.10-3.15, SQLAlchemy
2.0.0 / 2.0.59 / 2.1.10, and DuckDB 1.3.0-2.0.x. DuckDB 2.x needs Python 3.11 or
newer, and DuckDB 1.x has no Python 3.15 wheels. Hosted CI runs the latest
SQLAlchemy with the latest DuckDB 1.x and 2.x on each Python version that has
wheels, SQLAlchemy 2.0 on Python 3.13 and 3.14, the minimum versions, and
informational prerelease jobs. MotherDuck accepts DuckDB 1.4.1 to 1.5.x and 2.0.1 (not
2.0.0), which the `motherduck` extra pins; the weekly MotherDuck workflow runs
both client lines.
