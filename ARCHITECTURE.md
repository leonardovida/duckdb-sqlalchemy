# Architecture

## Overview

`duckdb_sqlalchemy` is a small SQLAlchemy dialect package with a few clear
boundaries:

- `duckdb_sqlalchemy/__init__.py` exports the public API and holds no logic.
  Names outside `__all__` stay importable for older code.
- `duckdb_sqlalchemy/_dialect.py` holds `Dialect` and `QuackDialect`:
  connecting, transactions, disconnect detection, retries, and the bulk-insert
  path.
- `duckdb_sqlalchemy/_reflection.py` holds `ReflectionDialect`, the base class
  of `Dialect` with every `get_*` reflection method, and the inspector.
- `duckdb_sqlalchemy/_dbapi.py` is the DBAPI shim: the connection and cursor
  wrappers (shared-result buffering, DML row counts, raw transaction statements).
- `duckdb_sqlalchemy/_execution.py` is the execution context: execution
  options, RETURNING rows and Arrow results.
- `duckdb_sqlalchemy/_compiler.py` compiles statements and holds the types whose
  SQL or values differ from PostgreSQL. `_ddl.py` quotes identifiers, creates
  implicit sequences, and compiles DDL and type names.
- `duckdb_sqlalchemy/_connect.py` turns URL and `connect_args` settings into
  `duckdb.connect()` arguments.
- `duckdb_sqlalchemy/_hints.py` attaches notes to common DuckDB errors, and
  `__main__.py` is the `python -m duckdb_sqlalchemy` diagnostic.
- `duckdb_sqlalchemy/_quack.py` validates the Quack URL, attaches the server
  and establishes the proxy before the first transaction. `_prepared.py`
  adapts parameter binding for clients that cannot forward it natively.
  Keep the original statement in the cursor for row counts and retries.
- `duckdb_sqlalchemy/motherduck.py` handles MotherDuck URL shaping, engine
  construction, token detection, and path-vs-config query partitioning.
- `duckdb_sqlalchemy/url.py` builds plain DuckDB URLs (`URL`, deprecated
  `make_url`).
- `duckdb_sqlalchemy/_pool.py` picks the default pool class and applies `pool=`
  overrides.
- `duckdb_sqlalchemy/config.py` validates and renders DuckDB config settings.
- `duckdb_sqlalchemy/datatypes.py` implements custom DuckDB type support and
  SQL compilation helpers.
- `duckdb_sqlalchemy/bulk.py` provides COPY helpers for files and row streams,
  and direct typed Arrow ingestion with temporary registration cleanup.
- `duckdb_sqlalchemy/alembic_impl.py` is the Alembic implementation
  (`DuckDBImpl`): server default and nested type comparison, unique
  constraint matching, nested type rendering, and `COMMENT ON COLUMN`. The
  dialect imports it when Alembic is loaded, and an implementation registered
  earlier keeps precedence.
- `duckdb_sqlalchemy/olap.py` wraps DuckDB table functions (`read_parquet`,
  `read_csv`, `pragma_storage_info`, `quack_query`) and the MotherDuck `md_*`
  and `prompt_jev` SQL functions.
- Private helpers: `_statements.py` (idempotent-statement, transient-error, and
  disconnect detection for retries), `_bulk_insert.py` and `_row_shape.py`
  (Arrow/pandas data for the register bulk-insert path), `_arrow.py`
  (`duckdb_arrow` results and owned batch readers), `_parameters.py` (values
  DuckDB cannot bind), `_checkpoint.py` (`checkpoint()`), `_query.py` (URL
  query coercion), `_validation.py` (identifier checks), and `capabilities.py`
  / `_supports.py` (DuckDB version feature flags).

Imports go one way: `__init__` imports `_dialect`, which imports `_reflection`,
`_execution`, `_compiler`, `_ddl`, `_dbapi` and `_connect`. Those modules never
import the package root.

## Invariants

- Keep URL query handling explicit: MotherDuck routing parameters stay in
  `URL.query` so URLs round-trip, and the dialect moves them into the `md:`
  database string at connect time; DuckDB config parameters are applied as
  settings. Local files and `:memory:` never get routing parameters.
- Reflect from DuckDB's catalog functions (`duckdb_tables()`,
  `duckdb_constraints()`, ...), not the `pg_catalog` emulation, and resolve
  each unqualified name to one database and schema the way DuckDB binds it.
- Every cursor shares one DuckDB connection and its single open result, so
  buffer an unread tuple result before another statement replaces it. A rollback
  or close keeps a bounded number of unread rows, and a longer result raises on
  later fetches instead of looking empty. Fetch
  failures propagate. An active public Arrow batch reader owns its result until
  exhausted or closed; replacement queries fail before executing.
- On DuckDB 2.0 a statement executed with `duckdb_arrow=True` runs as a
  relation, because Arrow output from a DB-API result is copied. DuckDB runs a
  read-only relation again on every read, so read it exactly once and drop it.
- With `duckdb_arrow=True`, implicit `RETURNING` for generated defaults and
  pages of a multi-row `INSERT ... RETURNING` run as relations on every DuckDB
  version. DuckDB runs a writing statement once,
  when the relation is created, so its rows and its Arrow table are both read
  from it, and the Arrow result keeps DuckDB's column types.
- Filter reflection object scope/kind before name resolution; never combine
  metadata from relations that shadow one another.
- Preserve exact values before selecting a bulk data path; decline lossy inference.
- Resolve the relations of a reflection call through `_duckdb_relation_rows`,
  which keeps them in the Inspector's `info_cache`. Treat the cached rows as
  read-only, and never cache a name that did not resolve. The same Inspector
  retains table and column spellings by catalog, schema and lowercased table
  name so index and foreign-key reflection can reuse the column scan.
- Validate or quote identifiers before rendering SQL fragments.
- Preserve compatibility with the supported SQLAlchemy 2.0 and 2.1 lines
  without breaking the DuckDB releases tested in `noxfile.py`.
- Prefer small wrappers and targeted helpers over broad abstractions.

## Operational Notes

- The test suite is the source of truth for compatibility behavior.
- Changes that affect version support, pooling defaults, or type rendering
  should update both tests and release notes.
