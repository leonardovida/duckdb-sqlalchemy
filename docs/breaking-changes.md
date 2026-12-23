---
layout: default
title: DuckDB SQLAlchemy breaking changes by release
description: Check upgrade steps, deprecated options and behavior changes in duckdb-sqlalchemy by release, from connection URLs to reflection and result handling.
---

# Breaking and behavior changes

This file lists every breaking or behavior-changing change shipped in `duckdb-sqlalchemy`, newest first, with who is affected and what to do. It is a focused index, not the full release notes. See [CHANGELOG.md](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/CHANGELOG.md) and the [GitHub releases](https://github.com/leonardovida/duckdb-sqlalchemy/releases) for everything else. Any pull request that changes behavior users can notice must add an entry under "Unreleased" in this file in the same pull request.

## How to use this file

- Search by version (for example `1.5.5.11`) or by API, option or URL key (for example `regexp_match`, `rowcount`, `session_name`, `QueuePool`) to find when and how it changed.
- Before changing code in an area listed here, read the "Unreleased" section and the newest entries for that area so you do not undo or contradict a recent change.
- Each entry says what changed, who is affected and what to do, and links to the pull request, commit or compare view that made the change.
- When upgrading across several versions, read every section between your current version and the target version, oldest first.
- Deprecated APIs that still work are summarized in the table at the end, with their replacements.

## Unreleased

- **Renaming a table with foreign keys**. `op.rename_table()` raises `CommandError` for a table that references another one, because DuckDB leaves a broken reference in the parent. Create the new table, copy the rows and drop the old one. Batch rebuilds do this automatically and copy the rows twice for such tables. Rebuilding a table that references itself raises `CommandError` as well. It failed before with a DuckDB error. [#267](https://github.com/leonardovida/duckdb-sqlalchemy/pull/267)
- **Reflected types**. `TIMESTAMP_S` and `TIMESTAMP_MS` columns reflect as `TimestampS` and `TimestampMs` instead of `TIMESTAMP`, and columns with a collation reflect with `collation` set. Autogenerate can report a type change for models that declare `DateTime` on such columns. Use the new types from `duckdb_sqlalchemy.datatypes`. [#267](https://github.com/leonardovida/duckdb-sqlalchemy/pull/267)
- **Autogenerate finds more type changes**. Changes between scalar and array types, between array dimensions and between `NUMERIC(18)` and `NUMERIC(18, 3)` are reported. Review the first migration after upgrading. [#267](https://github.com/leonardovida/duckdb-sqlalchemy/pull/267)
- **Colons in reflected SQL**. The `text()` elements in the defaults, constraints and indexes of a reflected `Table` escape `:name` as `\:name`. Compile them to read the SQL. `Inspector` methods return it unchanged. [#267](https://github.com/leonardovida/duckdb-sqlalchemy/pull/267)
- **Inlined values**. Statements compiled with `literal_binds` now render `DATE '...'`, `TIMESTAMP '...'`, `TIME '...'`, `INTERVAL '...'`, `CAST('...' AS UUID)` and `CAST('...' AS BLOB)` instead of plain strings. The same applies to `CreateView` and `CreateTableAs`, whose columns now have those types instead of `VARCHAR`. Recreate views that were built from such literals, and update tests that compare the SQL text. [#266](https://github.com/leonardovida/duckdb-sqlalchemy/pull/266)
- **Preloaded extensions**. `preload_extensions` now runs `INSTALL` when an extension is missing, which downloads it. Set `autoinstall_known_extensions` to `False` in the config to keep the previous error. [#266](https://github.com/leonardovida/duckdb-sqlalchemy/pull/266)
- **Connection settings**. Settings that `duckdb.connect()` rejects, such as `search_path`, are now applied with `SET` on each new connection, and setting names match in any case. Code that caught the old error and ran `SET` itself can pass the setting directly. With `lock_configuration`, database-wide settings are applied before the lock. [#266](https://github.com/leonardovida/duckdb-sqlalchemy/pull/266)
- **`session_context` mappings in `URL()`**. A mapping is written as JSON. It was written as a Python dictionary, so remove any workaround that encoded it first. [#266](https://github.com/leonardovida/duckdb-sqlalchemy/pull/266)
- **`create_motherduck_engine(performance=True)`**. An explicit `pool=` is used as given. `pool="null"` previously became a `QueuePool`, so remove the argument to keep pooling. [#266](https://github.com/leonardovida/duckdb-sqlalchemy/pull/266)
- **Paths in `create_engine_from_paths()`**. A single string raises `TypeError`. MotherDuck strings that start with `md:` or `motherduck:` are read literally, so replace percent-encoded values in them with the plain text. `duckdb:///` URLs are still decoded. [#266](https://github.com/leonardovida/duckdb-sqlalchemy/pull/266)

## [2.0.1.8](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.7...v2.0.1.8) (2026-12-22)

- **Results read after their connection is released**. A result that is still referenced when its connection rolls back, closes or returns to the pool now keeps up to 10,000 unread rows. Reading more than that raises `InvalidRequestError`. Both cases previously returned no rows and no error, so review code that fetched rows after a `with engine.connect()` block for missing data. Read larger results inside the block. An unread `duckdb_arrow=True` statement that runs as a relation raises as well. [#264](https://github.com/leonardovida/duckdb-sqlalchemy/pull/264)

## [2.0.1.7](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.6...v2.0.1.7) (2026-12-22)

- **Bulk inserts from 1,000 rows**. The default `duckdb_copy_threshold` is now 1000 instead of 10000, so eligible inserts of 1,000 to 9,999 rows load through one registered Arrow table (pandas as a fallback) when either library is installed. They are several times faster and `rowcount` reports the whole batch instead of the last page. Batches whose values Arrow or pandas would change still use the ordinary path. To keep the old limit, pass `execution_options={"duckdb_copy_threshold": 10000}` to `create_engine()`. [#263](https://github.com/leonardovida/duckdb-sqlalchemy/pull/263)
- **`read_only` in URLs**. `duckdb:///file.duckdb?read_only=true` now opens the file read-only. It previously opened the file for writing, created a missing file and then failed with an unrecognized configuration parameter. The value must be a boolean word such as `true` or `false`, and `connect_args={"read_only": ...}` wins over the URL. [#263](https://github.com/leonardovida/duckdb-sqlalchemy/pull/263)
- **Schemas named `pg_...`**. Reflection now includes user schemas such as `pg_raw`. Only `pg_catalog` stays hidden. Tools that list every schema, including Alembic with `include_schemas=True`, can report tables they skipped before. [#263](https://github.com/leonardovida/duckdb-sqlalchemy/pull/263)
- **PostgreSQL `JSONB` columns**. `JSONB` now creates a DuckDB `JSON` column instead of failing with an unknown type. JSONB operators such as `contains()` and `has_key()` are not translated. [#263](https://github.com/leonardovida/duckdb-sqlalchemy/pull/263)
- **Internal modules moved**. The dialect code left `duckdb_sqlalchemy/__init__.py` for private modules. Every name in `__all__` and every public class still imports from `duckdb_sqlalchemy`. Code that imported underscore names or re-exported SQLAlchemy names from the package root must import them from their source. [#263](https://github.com/leonardovida/duckdb-sqlalchemy/pull/263)
- **Hints on errors**. On Python 3.11 and newer, common DuckDB errors carry an exception note with a fix and a documentation link. Exception types and `str(exc)` are unchanged. Tests that compare full tracebacks can see the extra lines. [#263](https://github.com/leonardovida/duckdb-sqlalchemy/pull/263)

## [2.0.1.6](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.5...v2.0.1.6) (2026-12-18)

- **CSV row integrity**. `copy_from_rows()` now raises `ValueError` for zero-value rows, empty mapping projections, empty header column lists and inconsistent widths in normal imports. Give sparse mappings an explicit non-empty `columns` list. Use `null_padding=True` for intentional short rows. Review earlier imports for missing rows or extra trailing empty values that DuckDB 1.x could discard. Leading U+FEFF characters now survive chunk boundaries. [#260](https://github.com/leonardovida/duckdb-sqlalchemy/pull/260)
- **Repeated local times**. When `copy_from_rows()` infers column order on a SQLAlchemy connection, it skips generated columns when matching timestamps. Review timezone-aware values written after a generated column during a repeated hour. Raw DuckDB callers should pass the writable `columns` explicitly for these loads. [#260](https://github.com/leonardovida/duckdb-sqlalchemy/pull/260)
- **Bulk inserts**. Check prior loads at or above `duckdb_copy_threshold` if an `Insert.from_select()` parameter shared a name with a target column or an execution listener changed the SQL or rows. The bulk optimization could bypass the source query or ignore those changes, writing incorrect rows or writing to the wrong table. The dialect now runs the original SELECT or replacement SQL and respects the final parameter sets. These cases may take longer. Set the threshold to zero as a workaround on older versions. [#259](https://github.com/leonardovida/duckdb-sqlalchemy/pull/259)
- **Cached percentages and seeds**. Repeated `fetch(..., percent=True)` and `tablesample()` queries can now return different rows. Previously they could silently reuse the first percentage, offset or seed for the same statement shape. Re-run affected reports or samples with their intended values. The compiler now defers constants to execution, so use `literal_binds=True` when inspecting SQL with fixed values. [#258](https://github.com/leonardovida/duckdb-sqlalchemy/pull/258)

## [2.0.1.5](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.4...v2.0.1.5) (2026-12-17)

- **Flight names**. Calls such as `md_create_flight(name="daily", source_code="print(1)")` previously raised `TypeError` before reaching DuckDB. They now bind `name` as a value, including names forwarded from legacy `job_name=` arguments. Review any fallback that caught that error. With `table_function`, pass the SQL function name positionally to bind a separate `name=` argument. [#256](https://github.com/leonardovida/duckdb-sqlalchemy/pull/256)
- **GitHub Flights and usage**. The [GitHub helpers](olap.html#flights-from-github) and [per-run usage](olap.html#flight-usage) need an updated MotherDuck extension for DuckDB 2.0.1. Existing Flight version projections stay unchanged. Set `include_origin=True` on `md_list_flight_versions` or `md_get_flight_version` to append `origin`, or include it in your explicit `columns=` list. [#256](https://github.com/leonardovida/duckdb-sqlalchemy/pull/256)

## [2.0.1.4](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.3...v2.0.1.4) (2026-12-15)

- **SQLAlchemy 1.4 for Apache Superset 6.** On Python 3.11 and 3.12 the base package now accepts SQLAlchemy 1.4.54. An environment already on 1.4.54 can keep that version when installing the dialect. Pin `SQLAlchemy>=2` for the full application API. The pandas and development extras require 2.x. [Superset installation and tested versions](superset.html) [#254](https://github.com/leonardovida/duckdb-sqlalchemy/pull/254)
- **Behavior on SQLAlchemy 1.4.** Compiled parameters use `?`. A cursor accepts the same description object after a fetch so Superset 6.1 can restore it. Multi-row Core `RETURNING` buffers each result in input order. For transactional writes use `engine.begin()` or the 1.4 `future=True` connection API. Existing SQLAlchemy 2.x engines keep their defaults. [#254](https://github.com/leonardovida/duckdb-sqlalchemy/pull/254)
- **Documentation navigation**. The guide URLs are unchanged. Use the [driver comparison](overview.html), [troubleshooting guide](troubleshooting.html) and section search to find setup and migration advice. No application changes are required. [#252](https://github.com/leonardovida/duckdb-sqlalchemy/pull/252)

## [2.0.1.3](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.2...v2.0.1.3) (2026-12-14)

- **Quack transactions, retries and TLS**. Explicit transactions in AUTOCOMMIT now commit remotely and end without opening another transaction. Check writes made with the development version of [#249](https://github.com/leonardovida/duckdb-sqlalchemy/pull/249) if they used manual transactions. Redacted transient read errors retain retry eligibility. A lost session requires a fresh checkout. A certificate fingerprint forces TLS, so remove conflicting `disable_ssl=true` options. [Workarounds and recovery](connection-urls.html#quack-limitations-and-workarounds) · [#250](https://github.com/leonardovida/duckdb-sqlalchemy/pull/250)

- **Proxied Quack sessions**. With DuckDB 2.0 or newer, use [`duckdb+quack://:token@host:port/catalog`](connection-urls.html#quack-remotes) for remote transactions and reflection. For non-proxied access, keep using [`ATTACH` with `duckdb://`](olap.html#attach-for-multi-database-analytics). The new dialect defaults to `NullPool` and accepts one statement at a time. Keep `duckdb_arrow` disabled in proxied sessions. On clients without native parameter forwarding, bound values appear in server-side SQL text. Review server logging before passing sensitive data. [#249](https://github.com/leonardovida/duckdb-sqlalchemy/pull/249)

## [2.0.1.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.1...v2.0.1.2) (2026-12-13)

- **Generated keys and defaults with Arrow**. Single inserts and updates that use implicit `RETURNING` now populate SQLAlchemy's generated keys and server defaults alongside the Arrow table. A single-object ORM flush previously failed to obtain the generated key. No model changes are needed. [#247](https://github.com/leonardovida/duckdb-sqlalchemy/pull/247)
- **Streaming options with Arrow**. Core SELECTs with `duckdb_arrow=True` no longer prefetch a Python row when `stream_results` or `yield_per` is set. Use `result.batches(size)` to control the Arrow batch size. [#247](https://github.com/leonardovida/duckdb-sqlalchemy/pull/247)
- **Affected row counts**. A single text INSERT, UPDATE, DELETE or MERGE with comments and extra statement separators now reports the affected count where it could report `-1`. The Count row stays available. [#247](https://github.com/leonardovida/duckdb-sqlalchemy/pull/247)
- **Mixed text and binary values**. Automatic bulk inserts now fall back to ordinary inserts when a column or nested field mixes strings with binary values. These batches can take longer. Check existing text for escaped Unicode or backslashes if a previous batch mixed those values. [#247](https://github.com/leonardovida/duckdb-sqlalchemy/pull/247)
- **CSV imports**. `copy_from_rows()` interprets false header strings consistently with DuckDB, preserves `None` with custom quoting, and keeps embedded line breaks on Python 3.10. Review previously imported rows for extra headers or literal null markers. During a repeated hour, `TIMESTAMPTZ_NS` and Arrow-enabled `TIMESTAMPTZ` imports now retain both instants. [#247](https://github.com/leonardovida/duckdb-sqlalchemy/pull/247)
- **Row input errors**. `copy_from_rows()` raises `TypeError` for mixed mapping and positional rows, a bare string or binary row, a `None` row, or non-string inferred column names. Previously these could discard data or write characters or keys. Use consistent row shapes and wrap single values in one-element tuples. [#247](https://github.com/leonardovida/duckdb-sqlalchemy/pull/247)

## [2.0.1.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1...v2.0.1.1) (2026-12-11)

- **MotherDuck session context**. The dialect passes `session_context`, `motherduck_session_context` and `session_context.<key>` at startup. Use an updated extension on DuckDB 1.5.6 or newer and one engine per context. Earlier clients, conflicting parameter forms and rotating paths with different contexts raise `ValueError`. Engine helpers omit context from their URL labels. See [session context](motherduck.html#session-context). [#245](https://github.com/leonardovida/duckdb-sqlalchemy/pull/245)
- **Trigger inspection and Alembic**. DuckDB 2.0 and newer expose [`get_triggers()`](types-and-caveats.html#triggers). Online Alembic operations that rebuild a table with triggers now raise `CommandError` before losing the triggers. Drop and recreate them explicitly around the batch. Offline migrations cannot perform this check. [#245](https://github.com/leonardovida/duckdb-sqlalchemy/pull/245)
- **Autoincrement in translated schemas**. On SQLAlchemy 2.0.59 and 2.1.10, implicit sequences work with `schema_translate_map` again. Inserts without `RETURNING` also use the full generated sequence name without PostgreSQL truncation. No model changes are needed. [#244](https://github.com/leonardovida/duckdb-sqlalchemy/issues/244) [#245](https://github.com/leonardovida/duckdb-sqlalchemy/pull/245)
- **Commented transaction commands**. Standalone raw transaction ends surrounded by comments or extra semicolons start a new DuckDB transaction inside a SQLAlchemy transaction. Later writes previously committed immediately. Call `commit()` to retain them. [#245](https://github.com/leonardovida/duckdb-sqlalchemy/pull/245)
- **Inspector cache**. Indexes and foreign keys reuse the column names read by the same Inspector. Call `clear_cache()` after schema changes. [#245](https://github.com/leonardovida/duckdb-sqlalchemy/pull/245)

## [2.0.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.0.2...v2.0.1) (2026-12-04)

- **The `motherduck` extra installs DuckDB 2.0.1 on Python 3.11 and newer** - MotherDuck now accepts DuckDB 2.0.1 clients and still rejects DuckDB 2.0.0, so the extra requires `duckdb>=1.4.1,!=2.0.0,<2.0.2` where it required `duckdb>=1.4.1,<2`. Upgrading `duckdb-sqlalchemy[motherduck]` on Python 3.11 or newer moves DuckDB from 1.5.x to 2.0.1. Python 3.10 keeps DuckDB 1.5.x. Pin `duckdb<2` next to the extra to stay on DuckDB 1.x. [#242](https://github.com/leonardovida/duckdb-sqlalchemy/pull/242)
- **`TIMESTAMPTZ_NS` columns reflect as `TimestampTzNs`** - On DuckDB 2.0, reflected `TIMESTAMPTZ_NS` columns use the new `duckdb_sqlalchemy.datatypes.TimestampTzNs` type instead of `TIMESTAMP(timezone=True)`, so re-creating a reflected table keeps nanosecond precision. Alembic autogenerate with `compare_type` now reports a type change for a `TIMESTAMPTZ_NS` column declared as `DateTime(timezone=True)`, as it does for `TIMESTAMP_NS`. Declare such columns as `TimestampTzNs` and update `isinstance` checks that expected `TIMESTAMP`. [#242](https://github.com/leonardovida/duckdb-sqlalchemy/pull/242)
- **Flight run and version helpers return new columns on DuckDB 2.0.1** - `md_list_flight_runs()`, `md_get_flight_run()` and `md_run_flight()` add `started_by_id` and `started_by_name`, and `md_get_flight_version()` adds `metadata`, matching the MotherDuck extension for DuckDB 2.0.1. Code that unpacks these rows by position should select columns by name or pass `columns=`. [#242](https://github.com/leonardovida/duckdb-sqlalchemy/pull/242)

## [2.0.0.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.0.1...v2.0.0.2) (2026-11-25)

- **MotherDuck parameter values are written literally** - The dialect writes `md:` parameter values such as `connection_timeout="2 minutes"` without percent-encoding, because MotherDuck reads them literally. `append_query_to_database()` changes the same way and writes Booleans as `true` and `false`. A key or value that contains `&` or `#`, or a key that contains `=`, raises `ValueError`. Write such values in plain form. Percent-escapes in a SQLAlchemy URL string are still decoded by SQLAlchemy before the dialect sees them. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
- **The pandas bulk fallback analyzes every row** - The bulk INSERT raises `pandas_analyze_sample` on its connection to the batch size and restores it afterwards. After a failed INSERT inside a transaction, the larger value stays on that connection. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
- **Large INSERTs fall back when numbers mix inside text LIST or STRUCT fields** - A batch whose LIST items or STRUCT fields mix integers or Booleans with floats uses the ordinary path unless all members of the column are numeric. Text fields previously stored `1` and `True` as `1.0`. Such batches insert more slowly. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
- **Raw ROLLBACK, ABORT, END and COMMIT TRANSACTION keep the transaction open** - These statements, with or without `WORK` or `TRANSACTION`, commit or roll back and begin the next DuckDB transaction inside a SQLAlchemy transaction. Later writes previously committed immediately. Under AUTOCOMMIT a raw `ROLLBACK` without an active transaction does nothing instead of raising. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
- **Multi-row RETURNING Arrow results use DuckDB's types** - With `duckdb_arrow=True`, the Arrow table of a multi-row `INSERT ... RETURNING` has DuckDB's column types for any row count and no sentinel column. Code that read the sentinel column from it should add the column to `returning()`. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
- **Only a plain OperationalError is checked for disconnect messages** - Subclasses such as `IOException`, `TransactionException` and DuckDB 2.0's `ResourceInUseException` never invalidate the connection. `ConnectionException` still does. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
- **Textual DML Count rows read as Arrow** - `result.arrow` of a `text()` INSERT, UPDATE, DELETE or MERGE with `duckdb_arrow=True` returns the BIGINT `Count` column instead of raising. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
- **Attribute lookups on the DBAPI connection leave open results alone** - Buffering happens when a method of `connection.driver_connection` is called, not when it is looked up. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
- **Constraint reflection is cached per Inspector** - One query reads every constraint type of the reflected tables and the `Inspector` keeps the rows. Call `Inspector.clear_cache()` after DDL. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
- **Alembic compares nested members, expression indexes and schemas once** - Autogenerate compares `Struct`, `Map`, `Union` and `FixedArray` members like columns, compares expression indexes by their SQL and compares the current schema once with `include_schemas=True`. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
- **Alembic recreates tables to add NOT NULL columns** - `op.add_column()` with `nullable=False` recreates the table on DuckDB 1.x, and on DuckDB 2.x for a table with an index. Batch recreation skips generated columns, and `op.drop_column()` drops expression indexes that use the column. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
## [2.0.0.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.0...v2.0.0.1) (2026-11-25)

- **`Inspector.get_view_names()` is cached** - `get_view_names()` now caches its result for the lifetime of the `Inspector`, as `get_table_names()` already did. Applications that create or drop views and then list them with the same `Inspector` should call `Inspector.clear_cache()` or create a new `Inspector`. [#237](https://github.com/leonardovida/duckdb-sqlalchemy/pull/237)
- **`Inspector.get_table_names()` skips internal tables** - `get_table_names()` no longer returns tables that DuckDB marks as internal, which matches `get_view_names()` and bulk reflection. Query `duckdb_tables()` directly to list them. [#237](https://github.com/leonardovida/duckdb-sqlalchemy/pull/237)
- **Alembic adds `import duckdb_sqlalchemy.datatypes` to migrations** - Autogenerate renders DuckDB integer types (`UInt8` to `UInt64`, `HugeInteger`, `VarInt` and others), `TimestampNs`, `TimeNs`, `Variant`, `Geometry` and `ARRAY` columns of them as `duckdb_sqlalchemy.datatypes.<Type>()` and adds the import. Earlier migrations that reference these types without the import need it added by hand. [#237](https://github.com/leonardovida/duckdb-sqlalchemy/pull/237)
- **`Map` columns accept SQL expressions as keys** - `map_col[expr]` accepts columns, `bindparam()` and SQL functions where it raised `ArgumentError`. An untyped `bindparam()` key uses the declared key type, and the extracted value uses the declared value type. [#237](https://github.com/leonardovida/duckdb-sqlalchemy/pull/237)
- **`DuckDBArrowResult` supports `with`** - Results executed with `duckdb_arrow=True` implement `close()`, `__enter__()` and `__exit__()`, and a `with` block closes the result on exit. [#237](https://github.com/leonardovida/duckdb-sqlalchemy/pull/237)

## [2.0.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.11...v2.0.0) (2026-11-17)

- **The version number moves to 2.0.0** - The package version follows the supported DuckDB line. Constraints that stay below 2, such as `duckdb-sqlalchemy<2` or `duckdb-sqlalchemy~=1.5.6`, do not select this release. Change the constraint to allow 2.0.0. The dialect API has no removals. [2.0.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.11...v2.0.0)
- **DuckDB 2.x is installed by default on Python 3.11 and newer** - The package now requires `duckdb>=1.3.0,<3` where it required `duckdb<2`, so a plain installation on Python 3.11 or newer resolves DuckDB 2.x. MotherDuck rejects DuckDB 2.x clients with an error that asks for a downgrade. Install `duckdb-sqlalchemy[motherduck]`, which requires `duckdb>=1.4.1,<2`, or keep a `duckdb<2` pin for MotherDuck. Python 3.10 environments keep DuckDB 1.x because DuckDB 2.x requires Python 3.11. [#235](https://github.com/leonardovida/duckdb-sqlalchemy/pull/235)
- **DuckDB 2.0 warns about Arrow output from a DBAPI cursor** - On DuckDB 2.0, `result.cursor.to_arrow_table()` and similar calls on a result executed without `duckdb_arrow=True` emit a DuckDB `UserWarning` about an extra copy of the rows. Execute the statement with `duckdb_arrow=True`. [#235](https://github.com/leonardovida/duckdb-sqlalchemy/pull/235)
- **`duckdb_arrow` results run as relations on DuckDB 2.0** - On DuckDB 2.0 a statement executed with `duckdb_arrow=True` runs as a DuckDB relation, which avoids the copy and the warning DuckDB 2.0 adds to Arrow output from DB-API results. A statement that only reads then runs when its result is first read, so runtime errors are raised by `result.arrow` or `result.batches()` and not by `execute()`, and opt-in transient-error retries do not cover that read. A result that is never read does not run its statement, so do not rely on a read-only statement for a side effect such as a Python function call. Fetching rows from such a result reads all of it into Python rows first, and `fetch_df_chunk()` on its DBAPI cursor raises `NotImplementedError`. Set `duckdb_arrow` on the statements read as Arrow, not on the whole engine, when other results are large. DuckDB 1.x is unaffected. [#234](https://github.com/leonardovida/duckdb-sqlalchemy/pull/234)

## [1.5.6.11](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.10...v1.5.6.11) (2026-11-17)

- **Raw calls on a DBAPI cursor count as transaction work** - A call that can run SQL on a DBAPI cursor, such as `connection.connection.cursor().register(...)`, `sql()` or `read_parquet()`, now buffers an open SQLAlchemy result and counts as a statement in the current transaction, as calls on `connection.driver_connection` do since 1.5.6.5. The open result previously lost rows on DuckDB 1.x. A later transient-error retry in that transaction is declined and raises the original error. `commit()`, `rollback()` and `begin()` on a DBAPI cursor are unchanged. No migration is needed. [#230](https://github.com/leonardovida/duckdb-sqlalchemy/pull/230)

## [1.5.6.10](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.9...v1.5.6.10) (2026-11-09)

- **Large INSERTs fall back when floats and booleans share a non-numeric column** - An `executemany` INSERT that reaches `duckdb_copy_threshold` now uses the ordinary path when a column that is not numeric, such as `String`, holds both `float` and `bool` values. Such batches previously stored `True` as `1.0` and `False` as `0.0`, where smaller batches store `true` and `false`. These batches may insert more slowly. Existing rows are not rewritten, so review text values written by earlier versions if a batch mixed these values. [#225](https://github.com/leonardovida/duckdb-sqlalchemy/pull/225)
- **An `Inspector` caches the tables and views it resolved** - The `get_multi_*` methods and the single-table methods built on them reuse the relations found by an earlier call on the same `Inspector`. A table or view that is dropped or replaced while an `Inspector` is in use can still be reported by it. Call `Inspector.clear_cache()` or create a new `Inspector` after DDL, as SQLAlchemy already requires for its own cached methods. A name that did not resolve is looked up again. [#225](https://github.com/leonardovida/duckdb-sqlalchemy/pull/225)

## [1.5.6.8](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.7...v1.5.6.8) (2026-11-02)

- **`with_for_update()` is ignored** - `select(...).with_for_update()` compiles without a locking clause, as on SQLite, instead of failing with "SELECT locking clause is not supported". DuckDB has no row locks. A transaction that writes a row another open transaction changed fails with a `TransactionException`. Roll back and run the transaction again when that happens. [#222](https://github.com/leonardovida/duckdb-sqlalchemy/pull/222)
- **`fetch()` with `percent` or `with_ties`** - `fetch(n, percent=True)` compiles to `LIMIT n PERCENT` instead of failing in DuckDB. `fetch(n, with_ties=True)` raises `CompileError` when the statement is compiled, instead of `ProgrammingError` from DuckDB. [#222](https://github.com/leonardovida/duckdb-sqlalchemy/pull/222)
- **`tablesample` samples a percentage** - `tablesample(table, n)` compiles to `TABLESAMPLE system(n PERCENT)` with constant arguments. It previously failed. DuckDB's `system` method samples whole vectors of 2048 rows, so use `func.bernoulli(n)` for small tables. [#222](https://github.com/leonardovida/duckdb-sqlalchemy/pull/222)
- **Reflected nested ENUMs** - STRUCT, MAP and UNION columns with ENUM members reflect as `Struct`, `Map` and `Union` with unnamed ENUM members instead of `NullType`. Update code that tested for `NullType`. Alembic compares nested ENUMs by their labels. [#222](https://github.com/leonardovida/duckdb-sqlalchemy/pull/222)
- **Nested named ENUMs are created with the table** - `create_all()` emits `CREATE TYPE` for a named `Enum` inside `Struct`, `Map`, `Union` or `FixedArray`, and `drop_all()` drops it. Such tables previously failed to create. No change is required. [#222](https://github.com/leonardovida/duckdb-sqlalchemy/pull/222)
- **`begin_nested()` fails before reaching DuckDB** - `Connection.begin_nested()` and `Session.begin_nested()` still raise `ProgrammingError` that wraps a DuckDB `ParserException`, but the dialect raises it without sending `SAVEPOINT`. The error message now names the unsupported feature instead of quoting a syntax error. On DuckDB 2.0 the outer transaction previously lost every change made before the call. No change is required. [#220](https://github.com/leonardovida/duckdb-sqlalchemy/pull/220)
- **Partly read Arrow readers close when the connection moves on** - A reader from `result.cursor.to_arrow_reader()` or `fetch_record_batch()` is closed before the connection runs another statement, commits, rolls back or returns to the pool. Reading it afterwards raises `pyarrow.ArrowInvalid` instead of ending early without an error on DuckDB 1.x or blocking the connection on DuckDB 2.0. Read the reader to the end before running the next statement. [#220](https://github.com/leonardovida/duckdb-sqlalchemy/pull/220)

## [1.5.6.7](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.6...v1.5.6.7) (2026-10-30)

- **DuckDB URLs reject a host, port or credentials** - A URL such as `duckdb://somehost/md:my_db` or `duckdb://user:secret@/local.duckdb` now raises `ArgumentError` when the engine is created, with a hint to use three slashes. These URLs previously failed at connect time with a `TypeError` that echoed the connection config, including `motherduck_token`. Use `duckdb:///<database>` and pass credentials in the query or `connect_args`. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- **MotherDuck helpers require a MotherDuck database** - `MotherDuckURL` and `create_motherduck_engine` raise `ValueError` for a database that does not start with `md:` or `motherduck:`. `create_motherduck_engine(database="my_db")` previously created a local file named `my_db`. Add the `md:` prefix, or use `sqlalchemy.create_engine` for local files. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- **Later `MotherDuckURL` sources win, deprecated spellings included** - A keyword argument now overrides `path_query`, `query` and a query string embedded in `database`, even when it uses a deprecated alias such as `motherduck_session_name`. The alias still emits its `DeprecationWarning`. Earlier releases kept the value from the earlier source. Review calls that pass the same setting twice. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- **`create_motherduck_engine` forwards more engine arguments** - `future`, `module`, `skip_autocommit_rollback` and a `pool=` `Pool` instance now go to `create_engine`. They previously reached DuckDB as config and failed with an unrecognized parameter, and a `Pool` instance was ignored. `pool="queue"` and other strings keep selecting the dialect's pool override. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- **MotherDuck token aliases on local databases** - On a database without `md:`, `token` is applied as `motherduck_token` and the `dbinstance_inactivity_ttl` alias is no longer applied twice. Local engines that loaded the MotherDuck extension previously failed with an unrecognized parameter. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- **`table_function` column mappings set DuckDB column types** - `table_function(name, ..., columns={"a": "VARCHAR"})` now passes the mapping as DuckDB's `columns` parameter, as `read_csv` already did, so `read_json` and similar functions return the requested types. The types were previously dropped. Code that relied on auto-detected types while passing a mapping receives the declared types. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- **Write conflicts no longer invalidate the connection** - DuckDB `TransactionException`, `SerializationException` and `OutOfMemoryException` errors are no longer classified as disconnects, even when their messages mention words such as `timeout`. SQLAlchemy previously discarded the connection and, for `:memory:`, the database. No action is needed. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- **A raw `COMMIT` keeps the transaction open** - `exec_driver_sql("commit")` inside a SQLAlchemy transaction commits and starts the next DuckDB transaction, as psycopg2 does. Later writes previously committed immediately and a later `rollback()` had no effect. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- **A commit that fails while reading a pending result rolls back** - When `commit()` raises because an Arrow batch reader is still open, the DuckDB transaction is now rolled back. The pool previously returned the connection with the transaction still open. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- **`register` returns no rows** - `exec_driver_sql("register", ...)` and `text("register(:name, :df)")` now report `returns_rows=False`. They previously exposed the rows of the statement before them. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- **Large INSERTs fall back when dates and datetimes share a column** - An `executemany` INSERT that reaches `duckdb_copy_threshold` now uses the ordinary path when a column, LIST item or STRUCT field holds both `date` and `datetime` values. Such batches previously stored every datetime at midnight. Review rows written by earlier versions if a batch mixed these values. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- **Decimals with a positive exponent bind their full value in integer and UNION columns** - `Decimal("1E+2")`, which `Decimal("100.00").normalize()` returns, is now stored as 100 in `Integer`, `BigInteger`, `SmallInteger`, DuckDB integer types, `ARRAY(Integer)` and `Union` columns instead of 1. Untyped `text()` parameters keep the DuckDB behavior. Use a typed `bindparam` or `format(value, "f")` for those. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- **`copy_from_rows` writes escapes, time zones and pandas missing values like an INSERT** - With `escape` different from `quote`, every field is quoted so backslashes and quotes are stored unchanged. Aware datetimes are written in the session time zone, so TIMESTAMP columns receive the same value as a regular INSERT. pandas `NA` and `NaT` are written as NULL. Review rows written by earlier versions with these options or values. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- **`insert_from_arrow` maps columns by position** - Arrow columns whose names differ only in case now load into their own target columns instead of repeating the first one. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- **Reflected index columns and foreign key targets use the catalog spelling** - `get_indexes` reports index columns as the table declares them, for example `Sku` for an index created on `sku`. `get_foreign_keys` reports `referred_table` and `referred_columns` as the referenced table declares them. Reflected metadata therefore recreates these indexes and foreign keys, and `MetaData.reflect()` no longer lists a referenced table twice. Compare such names case-insensitively. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- **Schema, database and sequence names match case-insensitively** - Reflection, `has_schema` and `has_sequence` find `Sales`, `MyDb` and `OrderSeq` when asked for `sales`, `mydb` and `orderseq`, as DuckDB does. `create_all` no longer tries to create these objects again. Code that relied on a differently cased name being reported missing now sees the object. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- **`Computed` columns compile as virtual generated columns** - `Computed(expr)` emits `GENERATED ALWAYS AS (expr)`, and `Computed(expr, persisted=True)` raises `CompileError` because DuckDB has no stored generated columns. Generated columns reflect with a `computed` entry and no `default`. Read the expression from `computed["sqltext"]`. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- **Reflected autoincrement tables create their sequence** - Creating a table whose default is `nextval()` of its own implicit sequence, as reflected tables have, also creates that sequence, so such tables can be created in a new database. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- **Alembic ignores string defaults and VARCHAR aliases** - Plain string `server_default` values, and `Text`, `CHAR`, `NCHAR` or `String(n)` columns compared with reflected `VARCHAR` columns, no longer produce `modify_default` or `modify_type` operations. Review migrations generated with earlier versions for such operations. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- **Numeric literals render in plain notation** - `literal_binds` and `server_default=literal(Decimal(...))` now render `0.000000123` instead of `1.23E-7`, so DuckDB keeps the value as an exact DECIMAL. Only code that compares compiled SQL text notices. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)

## [1.5.6.6](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.5...v1.5.6.6) (2026-10-28)

- **Decimal values in non-numeric bulk columns use ordinary inserts** - At `duckdb_copy_threshold`, batches containing Decimal values for text or other non-numeric destinations now retain individually bound values, including Decimal values nested in containers. Arrow and pandas registration previously inferred one scale per field, storing `Decimal("1.2")` as `"1.200"` alongside `Decimal("3.456")`, or an integer `1` as `"1.00"` alongside `Decimal("2.50")`. These batches may insert more slowly, including numeric containers that conservatively fall back. Scalar numeric destinations keep the existing fast-path eligibility. Existing rows are not rewritten, so review text values if your application used this combination. [#214](https://github.com/leonardovida/duckdb-sqlalchemy/pull/214)

## [1.5.6.5](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.4...v1.5.6.5) (2026-10-22)

- **DuckDB 2.0 is not supported yet** - The package now requires `duckdb>=1.3.0,<2`. DuckDB 2.0.0 drops the outer transaction's writes after a failed `SAVEPOINT` and rejects a new query while an Arrow result is open, so it is excluded until the dialect handles both. MotherDuck does not support DuckDB 2.0 yet either. Environments that resolved DuckDB 2.0.0 move to the newest 1.5.x on upgrade. Keep `duckdb<2` if you install DuckDB separately. [#212](https://github.com/leonardovida/duckdb-sqlalchemy/pull/212)
- **Large INSERTs fall back for values the fast path would change** - An `executemany` INSERT that reaches `duckdb_copy_threshold` now uses the ordinary path when its values include tz-aware `time`, `timedelta`, naive and aware datetimes in one column, STRUCT keys that differ only in case, UNION columns, decimals wider than 38 digits, integers beyond HUGEINT, or ints mixed with floats in a non-numeric column. Those rows were stored with changed values, or failed, before. Batches of these values insert more slowly than other large batches. [#206](https://github.com/leonardovida/duckdb-sqlalchemy/pull/206)
- **`copy_from_rows` rejects nested and interval values** - Lists, tuples, dicts and `timedelta` values now raise `TypeError` instead of being written as Python reprs. Use `insert_from_arrow`, `copy_from_parquet` or a regular INSERT for LIST, STRUCT, MAP and INTERVAL columns. [#206](https://github.com/leonardovida/duckdb-sqlalchemy/pull/206)
- **COPY helpers quote any column name** - `copy_from_csv` and `copy_from_parquet` on a SQLAlchemy connection accept names such as `"event type"` instead of raising `ValueError`. [#206](https://github.com/leonardovida/duckdb-sqlalchemy/pull/206)
- **MAP with LIST or STRUCT keys returns the key/value shape** - Such columns now fetch as `{"key": [...], "value": [...]}` with declared processors applied, instead of raising `TypeError`. [#206](https://github.com/leonardovida/duckdb-sqlalchemy/pull/206)
- **Reflected `VARINT`, `TIMESTAMP_NS` and `TIME_NS` types** - These columns now reflect as `VarInt`, `TimestampNs` and `TimeNs` instead of `Numeric`, `TIMESTAMP` and `TIME`. Update `isinstance` checks or Alembic comparisons that expected the old types. [#206](https://github.com/leonardovida/duckdb-sqlalchemy/pull/206)
- **URL path parameters win over `connect_args`** - When the URL and `connect_args["config"]` both set a MotherDuck routing parameter such as `session_name` or `attach_mode`, the URL value is now used, matching other settings. Move the value to one place if you relied on `connect_args` overriding the URL. [#207](https://github.com/leonardovida/duckdb-sqlalchemy/pull/207)
- **Path parameters are sorted in the database string** - The `md:` database string now lists path parameters in sorted order, so equal parameters share one DuckDB instance. The first connection after upgrading opens a new instance. [#207](https://github.com/leonardovida/duckdb-sqlalchemy/pull/207)
- **Engine helpers keep tokens out of the engine URL** - `create_motherduck_engine` and `create_engine_from_paths` pass credentials through `connect_args["config"]`, so `engine.url` no longer contains them. Read the token from your own configuration if code read it from `engine.url.query`. [#207](https://github.com/leonardovida/duckdb-sqlalchemy/pull/207)
- **Bare paths in `create_engine_from_paths` parse their query** - `"local.db?threads=2"` now opens `local.db` with `threads=2` instead of a file literally named `local.db?threads=2`. [#207](https://github.com/leonardovida/duckdb-sqlalchemy/pull/207)
- **MotherDuck settings on local databases are applied with `SET`** - Keys such as `motherduck_token` on a non-`md:` database are applied after `preload_extensions` instead of being passed to `duckdb.connect`, which rejected them. [#207](https://github.com/leonardovida/duckdb-sqlalchemy/pull/207)
- **More statements are never retried** - Transient-error retries now skip statements with any `$` that is not a `$1` placeholder, `EXPLAIN ANALYSE`, `ducklake_*` functions and `*_execute` functions. Those statements now raise the original error. [#207](https://github.com/leonardovida/duckdb-sqlalchemy/pull/207)
- **Raw driver calls count as transaction work** - Every call on `connection.driver_connection` that can run SQL, such as `table()`, `from_query()`, `values()` or `read_parquet()`, now buffers an open SQLAlchemy result and counts as a statement in the current transaction. A later transient-error retry in that transaction is declined and raises the original error instead of rolling back the raw call's writes. Type constructors, fetches, `cursor()` and filesystem registration are unaffected. No migration is needed. [#208](https://github.com/leonardovida/duckdb-sqlalchemy/pull/208)
- **Reflection matches names case-insensitively** - `has_table`, `get_columns`, `get_indexes` and the other reflection methods now find `CREATE TABLE Users` when asked for `users`, as DuckDB itself does, and report it under the requested spelling. Code that relied on a differently-cased name being reported missing now sees the table. [#208](https://github.com/leonardovida/duckdb-sqlalchemy/pull/208)
- **Index expressions are unquoted** - Reflected `expressions` entries are now SQL text such as `(lower("name"))` instead of quoted literals such as `'(lower(name))'`, so reflected indexes recreate. Update code that stripped the quotes itself. [#208](https://github.com/leonardovida/duckdb-sqlalchemy/pull/208)
- **`get_view_definition` and `has_type` use DuckDB catalogs** - Both now resolve `db.schema`, temp and attached-database names. `get_view_definition("v")` returns a temp view's definition when one shadows `v`, and `has_type` sees ENUM types in `db.schema`. [#208](https://github.com/leonardovida/duckdb-sqlalchemy/pull/208)

## [1.5.6.4](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.3...v1.5.6.4) (2026-10-16)

- **STRUCT ndarray binding restored** - Integer ndarrays in floating LIST and fixed ARRAY fields work again after the 1.5.6.3 regression. Standard array hooks receive native Python lists, including for multidimensional input. Custom array bind hooks retain their input representation. No migration is needed. [#203](https://github.com/leonardovida/duckdb-sqlalchemy/pull/203)

## [1.5.6.3](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.2...v1.5.6.3) (2026-10-16)

- **STRUCT field conversion** - Fields now run their declared SQLAlchemy bind and result processors, including nested containers. Users of field `TypeDecorator`, `Enum`, JSON or Numeric conversion now get the declared conversion instead of raw values, insertion errors or incorrect Decimal storage. Existing rows are not rewritten. Review stored values if your application compensated for skipped processors. [#201](https://github.com/leonardovida/duckdb-sqlalchemy/pull/201)

- **`connection_timeout` is a MotherDuck startup parameter** - For `md:` and `motherduck:` databases, `connection_timeout` and `motherduck_connection_timeout` (URL query, `connect_args["config"]` or `create_motherduck_engine` keyword) now move into the `md:` database string as `connection_timeout` instead of reaching DuckDB as config. Connections that set it used to fail with an unrecognized configuration option and now connect with the timeout applied, and the value is part of the client instance cache key. Use a DuckDB interval string such as `30s` or a `datetime.timedelta`. It needs the MotherDuck extension for DuckDB 1.5.6, and older extensions ignore it. Local databases keep the key as ordinary DuckDB config. [#200](https://github.com/leonardovida/duckdb-sqlalchemy/pull/200)
- **`timedelta` values render as DuckDB intervals** - `datetime.timedelta` values in MotherDuck URL parameters and in settings the dialect applies with `SET` now render as interval strings such as `30s` or `1500ms` instead of Python's `0:00:30` form. [#200](https://github.com/leonardovida/duckdb-sqlalchemy/pull/200)
- **MotherDuck helper columns follow the DuckDB version** - `md_*` table-function helpers name only the columns that the MotherDuck extension for the installed DuckDB version returns. On DuckDB 1.5.5 and newer `md_list_flight_versions()` and `md_job_versions()` no longer expose `source_code` and `requirements_txt`, and `md_update_dive_metadata()`, `md_update_dive_status()`, `md_create_dive()` and `md_get_dive()` no longer expose `required_resources`. Those queries failed to bind before, so only code that built them without running them notices: `.c.<column>` now raises `AttributeError`. Use `md_get_flight_version()` for source columns, or pass `columns=`. [#200](https://github.com/leonardovida/duckdb-sqlalchemy/pull/200)
- **Server-side temporary tables are a session `SET`** - `motherduck_enable_server_side_temp_tables` now runs as `SET` on each new connection instead of joining the `md:` database string, where MotherDuck ignored it. Temporary tables created through such an engine now live on the server. Drop the option if you relied on local temporary tables. [#200](https://github.com/leonardovida/duckdb-sqlalchemy/pull/200)

## [1.5.6.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.1...v1.5.6.2) (2026-10-16)

- **MAP member conversion** - MAP keys and values now run their declared SQLAlchemy bind and result processors, including nested MAP/LIST members. Users of member `TypeDecorator`, `Enum`, JSON or Numeric conversion now get the declared conversion instead of raw values or insertion errors. Existing rows are not rewritten. Review stored values if an application previously compensated for skipped processors. [#198](https://github.com/leonardovida/duckdb-sqlalchemy/pull/198)

## [1.5.6.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6...v1.5.6.1) (2026-10-11)

- **More keywords are quoted in generated SQL** - Identifiers that match DuckDB `type_function` keywords (for example `at`, `by`, `semi`, `anti`, `asof`, `glob`, `positional`, `map`, `struct`) are now double-quoted. Tables and columns with these names previously failed to create or query. Code that compares generated SQL text may see the new quotes. Nothing else to do. [#195](https://github.com/leonardovida/duckdb-sqlalchemy/pull/195)
- **4-byte float columns reflect as `REAL`** - `FLOAT`, `FLOAT4` and `REAL` columns now reflect as `sqlalchemy.REAL` instead of a generic `FLOAT`, so a reflected table created again keeps 4-byte floats instead of widening them to `DOUBLE`. Code that checks `type(column.type) is FLOAT` should check `isinstance(column.type, Float)` instead. Alembic no longer reports `Float(24)` or `REAL` models as changed against these columns. [#195](https://github.com/leonardovida/duckdb-sqlalchemy/pull/195)
- **Unnamed `Enum` compiles inline** - `Enum("a", "b")` without a name, and every reflected ENUM column, now renders as `ENUM('a', 'b')` instead of raising "ENUM type requires a name". DuckDB does not report which named ENUM type a column uses, so reflected ENUM columns still have no type name. Alembic compares such columns by their labels. [#195](https://github.com/leonardovida/duckdb-sqlalchemy/pull/195)
- **Alembic recreates indexed tables for blocked ALTERs** - DuckDB rejects `DROP COLUMN`, column renames, and type or nullability changes on a table that has an index. `op.drop_column()` and `op.alter_column()` now recreate such tables in batch mode, so these migrations and autogenerated downgrades run. Dropping a column also drops the indexes on it, as in PostgreSQL. Tables referenced by another table's foreign key still cannot be recreated. Renaming a table that has an index still fails. Drop its indexes first. [#195](https://github.com/leonardovida/duckdb-sqlalchemy/pull/195)
- **Alembic table renames keep their schema** - `op.rename_table()` and batch recreation emit an unqualified, quoted destination after `RENAME TO`, so renames in named schemas and attached catalogs work. Offline SQL scripts change accordingly. [#194](https://github.com/leonardovida/duckdb-sqlalchemy/pull/194)

## [1.5.5.15](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.14...v1.5.5.15) (2026-10-02)

- **Fixed-size arrays reflect as `FixedArray`** - DuckDB fixed-size array columns (for example `DOUBLE[384]`) now reflect as `duckdb_sqlalchemy.datatypes.FixedArray(item_type, size)` instead of a variable-length `ARRAY`. Code that checks reflected types with `isinstance(..., ARRAY)`, and Alembic autogenerate comparisons, may see a difference. Update type checks, and note that copies already created as LIST need an explicit migration to get a fixed size back. [#189](https://github.com/leonardovida/duckdb-sqlalchemy/pull/189)

## [1.5.5.14](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.13...v1.5.5.14) (2026-10-02)

- **Fewer statements eligible for transient retries** - When `nextval`, `setval` or an `md_*` function name is followed by a comment, the statement is no longer retried, even when the match is ambiguous. Users of the opt-in retry options may see the original error instead of a retry. Nothing to do unless you relied on those statements being retried. [#187](https://github.com/leonardovida/duckdb-sqlalchemy/pull/187)

## [1.5.5.13](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.12...v1.5.5.13) (2026-09-30)

- **`Float()` compiles to `DOUBLE`** - Generic `Float()` and `Float(precision)` above 24 now emit `DOUBLE` (64 bits) in DDL instead of a 32-bit type. Anyone creating tables or generating migrations with `Float` is affected. Use `REAL` or `Float(24)` to keep 32-bit columns, and migrate existing FLOAT columns explicitly if you want the extra precision. [#183](https://github.com/leonardovida/duckdb-sqlalchemy/pull/183)
- **DML expressions no longer return a Count row** - Non-returning SQLAlchemy DML expressions (`insert()`, `update()`, `delete()`) no longer expose DuckDB's Count acknowledgement as result rows. Code that fetched that row should read `result.rowcount` instead. Textual SQL through `text()` still returns the Count row. [#183](https://github.com/leonardovida/duckdb-sqlalchemy/pull/183)
- **`Identity()` options raise `CompileError`** - A plain `Identity()` falls back to a sequence, and Identity modifiers such as custom start or increment now raise a compilation error instead of being silently ignored. Use an explicit `Sequence` for custom starts and increments. [#183](https://github.com/leonardovida/duckdb-sqlalchemy/pull/183)
- **Reflection and Alembic output** - Users of reflection and Alembic autogenerate may see different metadata or migration diffs. Review autogenerated migrations after upgrading. [#180](https://github.com/leonardovida/duckdb-sqlalchemy/pull/180) [#183](https://github.com/leonardovida/duckdb-sqlalchemy/pull/183)
  - Columns with sequence defaults reflect with `autoincrement=True`.
  - `STRUCT`, `MAP`, `UNION` and ENUM columns reflect as native dialect types instead of `NullType`. Nested types with ENUM members still reflect as `NullType`.
  - Identity columns and constraint comments are no longer advertised as supported.
  - Alembic registers the DuckDB implementation automatically. A custom DuckDB implementation defined in `env.py` still takes precedence. Remove it to use the built-in one.
- **Numeric values** - Decimal results honor `Numeric.decimal_return_scale`, and bulk inserts keep large integers exact in mixed numeric batches and NaN distinct from NULL in the pandas fallback. Code that depended on the old rounding or NULL conversion may see different values. [#183](https://github.com/leonardovida/duckdb-sqlalchemy/pull/183)
- **JSON expressions compile to DuckDB syntax** - JSON indexing, nested paths and scalar casts now compile to DuckDB-native SQL. Code that asserts on the compiled SQL text should update its expectations. [#183](https://github.com/leonardovida/duckdb-sqlalchemy/pull/183)

## [1.5.5.12](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.11...v1.5.5.12) (2026-09-28)

- **`regexp_match()` matches substrings** - `column.regexp_match(pattern)` now compiles to `regexp_matches()` and matches anywhere in the string, like PostgreSQL. It used DuckDB's `~` operator, which only matched the whole string. Anchor patterns that must match the whole string with `^...$`. [#176](https://github.com/leonardovida/duckdb-sqlalchemy/pull/176)
- **Real `rowcount` and ORM stale-row checks** - `CursorResult.rowcount` reports the rows an INSERT, UPDATE, DELETE or MERGE changed instead of `-1`, and the dialect sets `supports_sane_rowcount`. ORM mappings with `version_id_col` now raise `StaleDataError` on a version mismatch instead of skipping the check. Fix code that relied on `-1`, and handle `StaleDataError` where concurrent updates are possible. `rowcount` is still `-1` with RETURNING and for batched `executemany()` UPDATE and DELETE. [#176](https://github.com/leonardovida/duckdb-sqlalchemy/pull/176)
- **Reflected constraint names are DuckDB's names** - Reflected foreign key and check constraints are named like `child_parent_id_id_fkey` and `parent_n_check` instead of using the constraint SQL text. Update code, tests or Alembic comparisons that match on reflected constraint names. DuckDB ignores names given in DDL. [#176](https://github.com/leonardovida/duckdb-sqlalchemy/pull/176)
- **Constraint and temp-object reflection return more results** - `get_unique_constraints`, `get_temp_table_names` and `get_temp_view_names` return real results instead of empty lists, `has_schema` accepts `db.schema`, and foreign key, unique, check and comment reflection is scoped to the requested database and schema. Review Alembic autogenerate output after upgrading. [#176](https://github.com/leonardovida/duckdb-sqlalchemy/pull/176)
- **More HTTP errors are retried** - With `duckdb_retry_on_transient`, HTTP 429, 502, 503 and 504 errors in httpfs format (`... (HTTP 503)`) are now retried, and `504 Gateway Timeout` is no longer treated as a lost connection. Nothing to do unless you relied on those errors failing immediately. [#176](https://github.com/leonardovida/duckdb-sqlalchemy/pull/176)

## [1.5.5.11](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.10...v1.5.5.11) (2026-09-28)

This release changes defaults and minimum versions. Installs on Python 3.9 or with DuckDB pinned below 1.3.0 keep resolving 1.5.5.10. All entries come from [#175](https://github.com/leonardovida/duckdb-sqlalchemy/pull/175).

- **Minimum versions raised** - Python 3.10 and DuckDB 1.3.0 are now required by package metadata. Before this release the metadata allowed Python 3.9 and DuckDB 0.5.0. Upgrade Python and DuckDB, or stay on 1.5.5.10. [#175](https://github.com/leonardovida/duckdb-sqlalchemy/pull/175)
- **Reflection without a schema covers the current schema only** - `get_table_names()`, `has_table()`, `MetaData.reflect()` and `create_all()` without `schema=` look only at the current database and schema, not every schema and attached database. Code that found tables in other schemas or attached databases must pass `schema="name"` or `schema="db.schema"`. [#175](https://github.com/leonardovida/duckdb-sqlalchemy/pull/175)
- **`duckdb://` uses `SingletonThreadPool`** - A URL with no database now uses `SingletonThreadPool`, like `:memory:`, so all connections share one in-memory database (it used `QueuePool` since 1.4.4.8). If you need a separate database per connection, pass `poolclass=QueuePool`. [#175](https://github.com/leonardovida/duckdb-sqlalchemy/pull/175)
- **MotherDuck routing keys on local files raise** - MotherDuck path keys such as `access_mode` and `session_name` are only moved into `md:` and `motherduck:` database strings. For local files they are passed to DuckDB as config, so keys DuckDB does not know now raise "unrecognized configuration parameter". Remove MotherDuck-only keys from local URLs. [#175](https://github.com/leonardovida/duckdb-sqlalchemy/pull/175)
- **`MotherDuckURL` keeps routing params in `URL.query`** - Routing parameters stay in `URL.query` (they still move into the `md:` string on connect), so `str(url)` round-trips. Code that read routing parameters from `url.database` should read `url.query`. [#175](https://github.com/leonardovida/duckdb-sqlalchemy/pull/175)
- **Only two isolation levels accepted** - `isolation_level` accepts only `AUTOCOMMIT` and `READ COMMITTED`. Other values raise `ArgumentError`. Remove other `isolation_level` values. [#175](https://github.com/leonardovida/duckdb-sqlalchemy/pull/175)
- **Numeric and Decimal values** - `Numeric`/`DECIMAL` values keep full precision instead of passing through float, and `Numeric(asdecimal=False)` returns floats as SQLAlchemy documents. Code that expected float rounding, or `Decimal` from `asdecimal=False`, should update. [#175](https://github.com/leonardovida/duckdb-sqlalchemy/pull/175)
- **Arrow results are read once** - Reading `.arrow` after fetching rows from a `duckdb_arrow` result raises `InvalidRequestError`. Read `.arrow` first, or fetch rows only. [#175](https://github.com/leonardovida/duckdb-sqlalchemy/pull/175)
- **`duckdb_sqlalchemy.make_url` deprecated** - It now emits `DeprecationWarning`. Use `duckdb_sqlalchemy.URL` to build URLs or `sqlalchemy.engine.make_url` to parse URL strings. [#175](https://github.com/leonardovida/duckdb-sqlalchemy/pull/175)
- **Bulk insert fast path runs by default** - The `duckdb_copy_threshold` path (register an Arrow or pandas object and run `INSERT ... SELECT` above 10,000 rows) never ran with default engine settings and now does, preferring Arrow. Large `executemany()` inserts take a different execution path. Set `duckdb_copy_threshold` explicitly if you need different behavior. [#175](https://github.com/leonardovida/duckdb-sqlalchemy/pull/175)
- **`MOTHERDUCK_TOKEN` injection narrowed** - The environment token is only added for MotherDuck databases that have no explicit credential, not for local files or connections that already pass one. Nothing to do unless you relied on the env token overriding an explicit credential. [#175](https://github.com/leonardovida/duckdb-sqlalchemy/pull/175)
- **Retries and connection errors** - `duckdb_retry_count` reports the original error instead of "Current transaction is aborted" and never retries `md_*` functions, `nextval` or `setval`. DuckDB I/O and HTTP errors no longer invalidate the connection. Update error handling that matched the old messages. [#175](https://github.com/leonardovida/duckdb-sqlalchemy/pull/175)
- **Interleaved results are buffered** - Running a statement while an earlier result is unread now buffers the rest of that result in memory instead of truncating it. Expect higher memory use in that pattern, and note that Arrow and DataFrame fetches are not available on a buffered result. [#175](https://github.com/leonardovida/duckdb-sqlalchemy/pull/175)
- **Stricter helpers and validation** - Users of the COPY helpers, pool overrides and reflection may see new errors or warnings. [#175](https://github.com/leonardovida/duckdb-sqlalchemy/pull/175)
  - `copy_from_rows` writes UTF-8, keeps empty strings distinct from NULL, and raises on binary values.
  - COPY helpers reject non-finite floats and honor `schema_translate_map`.
  - Unknown pool override values warn instead of being silently ignored.
  - `get_check_constraints` raises `NoSuchTableError` for missing tables.
  - `duckdb_arraysize` sets the default `fetchmany()` size.

## [1.5.5.8](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.7...v1.5.5.8) (2026-09-18)

- **Some large bulk inserts skip the fast path** - Batches with SQL defaults, explicit VALUES expressions or aliased column keys now run as ordinary `executemany()` even above `duckdb_copy_threshold`, so they can be slower. Plain inserts keep the fast path. Nothing to do unless the slowdown matters, in which case simplify those insert shapes. [#166](https://github.com/leonardovida/duckdb-sqlalchemy/pull/166)

## [1.5.5.7](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.6...v1.5.5.7) (2026-09-14)

- **Fewer statements eligible for transient retries** - Statements with dollar-quoted strings, escape strings, several block comments, or `EXPLAIN ANALYZE` are no longer retried automatically. They still execute normally. Users of the opt-in retry options may see failures that were previously retried. [#163](https://github.com/leonardovida/duckdb-sqlalchemy/pull/163)
- **NULL MAP values on legacy DuckDB** - SQL NULL MAP values return `None` instead of an empty dict on legacy DuckDB versions. Check code that treated an empty dict as NULL. [#163](https://github.com/leonardovida/duckdb-sqlalchemy/pull/163)

## [1.5.5.6](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.5...v1.5.5.6) (2026-09-14)

- **Multi-statement SQL not retried after a mutation** - Opt-in transient retries no longer retry multi-statement SQL whose first statement is read-only but contains a later mutation. Single read-only statements are still retried. [#162](https://github.com/leonardovida/duckdb-sqlalchemy/pull/162)

## [1.5.5.4](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.3...v1.5.5.4) (2026-08-28)

- **View reflection returns empty metadata instead of raising** - Primary key, foreign key, unique, check constraint and index lookups on regular or temporary views return empty results instead of raising `NoSuchTableError` or `NotImplementedError`. Remove error handling that relied on those exceptions for views. [#156](https://github.com/leonardovida/duckdb-sqlalchemy/pull/156)

## [1.5.5.3](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.2...v1.5.5.3) (2026-08-26)

- **`md_get_flight_logs` result columns** - `md_get_flight_logs` returns MotherDuck's tabular `line_number`, `reported_at` and `line` columns. The deprecated `md_flight_logs` and `md_job_run_logs` keep a `logs` accessor as an alias for `line`. Read `line` in new code. [#155](https://github.com/leonardovida/duckdb-sqlalchemy/pull/155)
- **`pytz` is a runtime dependency on every Python version** - It is needed to materialize `TIMESTAMPTZ` values in minimal installations. Allow `pytz>=2024.2` in locked environments. [#155](https://github.com/leonardovida/duckdb-sqlalchemy/pull/155)

## [1.5.5.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.1...v1.5.5.2) (2026-08-21)

- **Unqualified reflection follows DuckDB name resolution** - A table reflected without a schema resolves like DuckDB binds an unqualified name: temp table first, then the current schema, then the search path. Autoload no longer merges columns and constraints from same-named tables in attached catalogs. Pass `schema=` if you meant another table. [compare](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.1...v1.5.5.2)

## [1.5.5.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5...v1.5.5.1) (2026-08-18)

- **Timezone-aware reflection** - `TIMESTAMPTZ` and `TIMETZ` columns reflect with `timezone=True`, so copied metadata recreates them with time zones. Review Alembic autogenerate diffs for those columns after upgrading. [#152](https://github.com/leonardovida/duckdb-sqlalchemy/pull/152)

## [1.5.4.4](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.4.3...v1.5.4.4) (2026-07-17)

- **Fewer errors treated as disconnects** - Only DuckDB operational errors are checked for disconnect messages. Binder and other programming errors that mention words such as `timeout` or `socket` no longer invalidate pooled connections, while DuckDB's `Connection already closed` error is recognized. Nothing to do unless you relied on those errors resetting the connection. [#140](https://github.com/leonardovida/duckdb-sqlalchemy/pull/140)

## [1.5.4.3](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.4.2...v1.5.4.3) (2026-07-10)

- **Flight helpers compile to verb-style function names** - `md_flights`, `md_flight_runs`, `md_flight_logs` and `md_flight_versions` are deprecated and compile to `md_list_flights`, `md_list_flight_runs`, `md_get_flight_logs` and `md_list_flight_versions`. The `md_*job*` helpers also compile to these. Switch to the verb-style helpers. [#138](https://github.com/leonardovida/duckdb-sqlalchemy/pull/138)

## [1.5.4.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.4.1...v1.5.4.2) (2026-07-03)

- **`copy_from_rows` header mode requires `columns`** - `copy_from_rows(..., include_header=True)` with sequence rows and no `columns` now raises before loading instead of silently treating the first data row as the header. Pass `columns=` when you use header mode with sequence rows. [#134](https://github.com/leonardovida/duckdb-sqlalchemy/pull/134)

## [1.5.4.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.4...v1.5.4.1) (2026-07-01)

- **Autoincrement primary keys use an implicit sequence** - Integer primary keys that SQLAlchemy treats as autoincrement render as `DEFAULT nextval('<table>_<column>_seq')` with a sequence created on `CREATE TABLE` and dropped on `DROP TABLE`, instead of PostgreSQL's unsupported `SERIAL`. Expect extra sequence objects in the database and in migrations. Declare an explicit `Sequence` only for a custom name or start value. [#130](https://github.com/leonardovida/duckdb-sqlalchemy/pull/130)

## [1.5.4](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.3...v1.5.4) (2026-06-26)

- **`md_*job*` helpers deprecated** - The MotherDuck job helpers added in 1.5.3 (`md_create_job`, `md_jobs`, `md_run_job` and others) emit `DeprecationWarning` and map to the Flight helpers. Use the `md_*flight*` helpers. [#116](https://github.com/leonardovida/duckdb-sqlalchemy/pull/116)
- **Flight config validated locally** - Flight helper calls with empty config keys, keys containing `=` or NUL bytes, non-string keys or values, or NUL-containing values raise `ValueError` before compilation. Fix the config map. [#121](https://github.com/leonardovida/duckdb-sqlalchemy/pull/121) [#124](https://github.com/leonardovida/duckdb-sqlalchemy/pull/124)
- **`application_name` moves into the user agent** - `application_name` in connect config is added to the generated `custom_user_agent` instead of being passed to DuckDB as a setting. Nothing to do unless you read it back as a DuckDB setting. [#115](https://github.com/leonardovida/duckdb-sqlalchemy/pull/115)

## [1.5.2.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.2.1...v1.5.2.2) (2026-05-11)

- **`MOTHERDUCK_TOKEN` wins over `motherduck_token`** - When both environment variables are set, the uppercase `MOTHERDUCK_TOKEN` is used. Remove the variable you do not want used. [#93](https://github.com/leonardovida/duckdb-sqlalchemy/pull/93)
- **MotherDuck database names with commas are rejected** - URL builders raise for MotherDuck database names that contain commas. Use MotherDuck database names without commas. [#97](https://github.com/leonardovida/duckdb-sqlalchemy/pull/97)
- **PostgreSQL session setup statements are ignored** - Common PostgreSQL session setup and transaction isolation statements emitted by PostgreSQL-oriented clients are now skipped instead of sent to DuckDB. Do not rely on those statements having an effect. [#98](https://github.com/leonardovida/duckdb-sqlalchemy/pull/98)

## [1.5.2.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.2...v1.5.2.1) (2026-04-25)

- **MotherDuck transport options are startup URL parameters** - `host`, `region_host`, `port`, `tls` and `grpc_local_subchannel_pool` move into the MotherDuck connection string instead of being applied as late config. Users with custom MotherDuck endpoints may see different client caching. Nothing to do for standard connections. [#86](https://github.com/leonardovida/duckdb-sqlalchemy/pull/86) [#87](https://github.com/leonardovida/duckdb-sqlalchemy/pull/87)
- **`motherduck_*` transport aliases deprecated** - `motherduck_host`, `motherduck_region_host`, `motherduck_port`, `motherduck_use_tls` and `motherduck_grpc_local_subchannel_pool` emit `DeprecationWarning` and normalize to the canonical keys. Use `host`, `region_host`, `port`, `tls` and `grpc_local_subchannel_pool`. [#89](https://github.com/leonardovida/duckdb-sqlalchemy/pull/89)

## [1.5.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.1.4...v1.5.2) (2026-04-17)

- **`session_name` replaces `session_hint`** - MotherDuck's `session_name` parameter is preferred. `session_hint`, `motherduck_session_hint` and `motherduck_session_name` emit `DeprecationWarning` and normalize to `session_name`. `stable_session_hint()` is deprecated in favor of `stable_session_name()`. Rename the parameter and helper. [compare](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.1.4...v1.5.2)
- **`GEOMETRY` reflects as a dialect type** - On DuckDB 1.5.2 and newer, `GEOMETRY` columns reflect as a concrete dialect type instead of `NullType`. Review reflection-based code and Alembic diffs. [compare](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.1.4...v1.5.2)

## [1.5.1.4](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.1...v1.5.1.4) (2026-04-10)

CHANGELOG.md lists 1.5.1.1, 1.5.1.2 and 1.5.1.3 separately, but those versions were never published to PyPI. Their changes first reached users in 1.5.1.4.

- **SQLAlchemy 1.x dropped** - Package metadata requires SQLAlchemy 2.0.45 or newer (it previously allowed 1.3.22). Projects on SQLAlchemy 1.x must upgrade SQLAlchemy or stay on 1.5.1. Since 1.5.4 the floor is SQLAlchemy 2.0.0 on Python below 3.14 and 2.0.45 on Python 3.14. [#57](https://github.com/leonardovida/duckdb-sqlalchemy/pull/57)
- **Local files default to `QueuePool`** - File-backed DuckDB engines use `QueuePool` instead of `NullPool`, so connections are kept open and reused. MotherDuck stays on `NullPool`. Pass `poolclass=NullPool` if you need a fresh connection each time, for example to release file locks. [#57](https://github.com/leonardovida/duckdb-sqlalchemy/pull/57)
- **More reads eligible for transient retries** - Read-only `WITH` statements and comment-prefixed queries are treated as idempotent by the opt-in retry options. Nothing to do unless such statements must never be retried. [#71](https://github.com/leonardovida/duckdb-sqlalchemy/pull/71)
- **Legacy MotherDuck aliases deprecated** - `motherduck_session_hint`, `motherduck_attach_mode`, `motherduck_saas_mode`, `cachebust` and `motherduck_dbinstance_inactivity_ttl` emit `DeprecationWarning` and normalize to `session_name` (via `session_hint` at the time), `attach_mode`, `saas_mode`, `cache_buster` and `dbinstance_inactivity_ttl`. Use the canonical keys. [#59](https://github.com/leonardovida/duckdb-sqlalchemy/pull/59) [#74](https://github.com/leonardovida/duckdb-sqlalchemy/pull/74)
- **`duckdb_insertmanyvalues_page_size` deprecated** - The execution option emits `DeprecationWarning`. Use SQLAlchemy's `insertmanyvalues_page_size`. [#63](https://github.com/leonardovida/duckdb-sqlalchemy/pull/63)

## [1.5.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.4.4.8...v1.5.1) (2026-03-26)

- **`VARIANT` reflects as a dialect type** - DuckDB `VARIANT` columns reflect as the new `VARIANT` type instead of `NullType`. Review reflection-based code and Alembic diffs. [compare](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.4.4.8...v1.5.1)

## [1.4.4.8](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.4.4.7...v1.4.4.8) (2026-03-24)

- **No isolation-level probe on connect** - Connection setup no longer queries the default isolation level, matching `duckdb_engine`. Nothing to do unless you read the dialect's default isolation level. [#53](https://github.com/leonardovida/duckdb-sqlalchemy/pull/53)
- **Empty and named in-memory URLs use `QueuePool`** - `duckdb://` and named in-memory URLs such as `:memory:analytics` switched from `SingletonThreadPool` to `QueuePool` for `duckdb_engine` compatibility. Exact `:memory:` kept `SingletonThreadPool`. This change is not in CHANGELOG.md, and 1.5.5.11 moved `duckdb://` back to `SingletonThreadPool`. [#52](https://github.com/leonardovida/duckdb-sqlalchemy/pull/52)

## [1.4.4.7](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.4.4.6...v1.4.4.7) (2026-03-22)

- **Reflection returns real types, keys and indexes** - `JSON` columns reflect as `JSON`, array and list columns as `ARRAY` instead of `NullType`, enum labels are populated, primary keys come from `duckdb_constraints()`, and indexes from `duckdb_indexes()` instead of an empty list. Review reflection-based code and Alembic autogenerate diffs. [compare](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.4.4.6...v1.4.4.7)

## [1.4.4.6](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.4.4.5...v1.4.4.6) (2026-03-22)

- **`DOUBLE` reflects as `DOUBLE`** - DuckDB `DOUBLE`/`FLOAT8` columns reflect as SQLAlchemy `DOUBLE` on SQLAlchemy 2.x. Update type checks on reflected columns. [compare](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.4.4.5...v1.4.4.6)

## [1.4.4.5](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.4.4.3...v1.4.4.5) (2026-03-22)

- **Empty MAP values return `{}`** - Empty `MAP` values are returned as empty dicts instead of `None`. Check code that tested for `None`. [compare](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.4.4.3...v1.4.4.5)

## [1.4.4.3](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.4.4.2...v1.4.4.3) (2026-02-21)

- **NULL MAP values return `None`** - SQL NULL `MAP` values are returned as `None` instead of an empty dict. Check code that tested for an empty dict. [compare](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.4.4.2...v1.4.4.3)

## [1.4.4.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.4.4...v1.4.4.2) (2026-02-05)

- **Stricter identifier and option validation** - Config keys are validated before `SET`, preload extension names before `LOAD`, and COPY helper table, column and option identifiers reject SQL fragments. Inputs that relied on passing raw SQL through these values now raise. Pass plain identifiers and option names. [#20](https://github.com/leonardovida/duckdb-sqlalchemy/pull/20)

## [1.4.3](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.19.3...v1.4.3) (2026-01-15)

- **Version numbers follow DuckDB** - The package jumped from 0.19.3 to 1.4.3 so its version matches the supported DuckDB line. There are no functional changes, but constraints such as `~=0.19` or `<1` do not pick up this or later releases. Update version constraints to `>=1.4.3` or newer. [compare](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.19.3...v1.4.3)

## [0.19.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.19.0...v0.19.2) (2025-12-28)

- **Empty database URLs open `:memory:`** - A URL with no database connects to `:memory:` and uses `SingletonThreadPool` instead of `NullPool`. Nothing to do unless you relied on the earlier pool choice. [compare](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.19.0...v0.19.2)

## [0.18.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.17.0...v0.18.0) (2025-12-24)

- **Package renamed from `duckdb_engine`** - The distribution is `duckdb-sqlalchemy` and the module is `duckdb_sqlalchemy`. Uninstall `duckdb-engine`, install `duckdb-sqlalchemy`, and change imports to `duckdb_sqlalchemy`. `duckdb://` URLs keep working, and `duckdb+duckdb_sqlalchemy://` (since 1.5.5.11) selects this driver if both packages are installed. See the [migration guide](migration-from-duckdb-engine.html). [#2](https://github.com/leonardovida/duckdb-sqlalchemy/pull/2)

The sections below come from upstream [Mause/duckdb_engine](https://github.com/Mause/duckdb_engine) releases before the fork and are kept for context.

## [0.16.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.15.1...v0.16.0) (2025-03-29)

- **Python 3.8 dropped** - Python 3.9 became the minimum. [1acd720](https://github.com/leonardovida/duckdb-sqlalchemy/commit/1acd720ca91d1438405f848c80425d5cbc715762)

## [0.14.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.14.0...v0.14.1) (2025-01-10)

- **Division is no longer floor division** - The dialect sets `div_is_floordiv = False` to avoid bad casts, which changes the SQL emitted for `/`. Check integer division results. [dfbed6d](https://github.com/leonardovida/duckdb-sqlalchemy/commit/dfbed6df21470192551636cefa6ff7386d2cf6ae)

## [0.11.4](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.11.3...v0.11.4) (2024-04-09)

- **Python 3.7 dropped** - Upgrade to a supported Python. [9acdd66](https://github.com/leonardovida/duckdb-sqlalchemy/commit/9acdd660f9f50f120393128f06c12da7e89dfefd)

## [0.9.3](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.9.2...v0.9.3) (2023-12-05)

- **`numeric_dollar` paramstyle** - The dialect uses the `numeric_dollar` paramstyle (`$1`) where available. Code that builds raw DBAPI SQL with other placeholders should use SQLAlchemy named parameters. [f51ee7f](https://github.com/leonardovida/duckdb-sqlalchemy/commit/f51ee7fb481f6e41e9d6636356edb81ee5e424cd)

## [0.7.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.7.0...v0.7.1) (2023-05-09)

- **SQLAlchemy floor raised to 1.3.22** - Upgrade SQLAlchemy. [16cc7d8](https://github.com/leonardovida/duckdb-sqlalchemy/commit/16cc7d88f6982d572648c142a25a9e8681bb46f2)

## [0.6.5](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.6.4...v0.6.5) (2022-11-22)

- **Python 3.6 dropped** - Upgrade to a supported Python. [0d81998](https://github.com/leonardovida/duckdb-sqlalchemy/commit/0d81998caafee51d86f1692cd73867561b0ce576)

## [0.3.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.2.0...v0.3.0) (2022-08-02)

- **`:memory:` uses `SingletonThreadPool`** - In-memory connections share one database per thread. [58ef77a](https://github.com/leonardovida/duckdb-sqlalchemy/commit/58ef77acb55f3bfbe8be511f79a151a25f54a374)

## Deprecated APIs still available

Each deprecated name below still works and emits `DeprecationWarning`. No removal has been announced for any of them.

| API | Deprecated in | Replacement | Removal plan |
| --- | --- | --- | --- |
| `duckdb_insertmanyvalues_page_size` execution option | 1.5.1.4 | `insertmanyvalues_page_size` | not scheduled |
| `motherduck_dbinstance_inactivity_ttl` URL or config key | 1.5.1.4 | `dbinstance_inactivity_ttl` | not scheduled |
| `motherduck_attach_mode` URL or config key | 1.5.1.4 | `attach_mode` | not scheduled |
| `motherduck_saas_mode` URL or config key | 1.5.1.4 | `saas_mode` | not scheduled |
| `cachebust` URL or config key | 1.5.1.4 | `cache_buster` | not scheduled |
| `motherduck_session_hint` URL or config key | 1.5.1.4 | `session_name` | not scheduled |
| `session_hint`, `motherduck_session_name` URL or config keys | 1.5.2 | `session_name` | not scheduled |
| `stable_session_hint()` | 1.5.2 | `stable_session_name()` | not scheduled |
| `motherduck_host`, `motherduck_region_host`, `motherduck_port`, `motherduck_use_tls`, `motherduck_grpc_local_subchannel_pool` | 1.5.2.1 | `host`, `region_host`, `port`, `tls`, `grpc_local_subchannel_pool` | not scheduled |
| `md_create_job`, `md_jobs`, `md_get_job`, `md_update_job`, `md_delete_job`, `md_run_job`, `md_cancel_job_run`, `md_job_runs`, `md_job_run_logs`, `md_job_versions`, `md_get_job_version` | 1.5.4 | `md_create_flight`, `md_list_flights`, `md_get_flight`, `md_update_flight`, `md_delete_flight`, `md_run_flight`, `md_cancel_flight_run`, `md_list_flight_runs`, `md_get_flight_logs`, `md_list_flight_versions`, `md_get_flight_version` | not scheduled |
| `md_flights`, `md_flight_runs`, `md_flight_logs`, `md_flight_versions` | 1.5.4.3 | `md_list_flights`, `md_list_flight_runs`, `md_get_flight_logs`, `md_list_flight_versions` | not scheduled |
| `duckdb_sqlalchemy.make_url` | 1.5.5.11 | `duckdb_sqlalchemy.URL` to build, `sqlalchemy.engine.make_url` to parse | not scheduled |
