---
layout: default
title: DuckDB SQLAlchemy performance and exact values
description: Choose between SQLAlchemy inserts, Arrow ingestion and COPY. Measure memory, profile DuckDB queries and preserve exact numeric values.
---

# DuckDB SQLAlchemy performance and exact values

Choose the data path that matches the source and required result shape. Use
ordinary SQLAlchemy inserts when bind processors or defaults matter, direct
Arrow ingestion for already-typed data, and bounded Arrow readers for large
SELECT results. Measure thresholds with the local benchmark before changing
production settings.

## Choose a performance path

- [Ordinary and bulk inserts](#ordinary-and-bulk-inserts) preserve SQLAlchemy behavior while optimizing eligible batches.
- [Direct Arrow ingestion](#direct-arrow-ingestion) avoids Python row conversion when the source is already typed.
- [Bounded Arrow reads](#bounded-arrow-reads) limit client memory for large result sets.
- [Reflection](#reflection) explains catalog query counts and inspector caching.
- Use [benchmark commands](#reproduce-timings-and-memory) and [profiling](#profiling-and-query-tags) for evidence.

## Ordinary and bulk inserts

SQLAlchemy's normal insert path handles bound parameters, defaults, expressions,
type decorators and RETURNING. For eligible multi-row inserts the dialect
registers Arrow data (or pandas as a fallback), then executes one
`INSERT ... SELECT`. The default `duckdb_copy_threshold` is 1000, the size of
one SQLAlchemy `insertmanyvalues` page. No option is needed to use it:

```python
with engine.begin() as conn:
    conn.execute(table.insert(), rows)
```

Install `duckdb-sqlalchemy[arrow]` or `[pandas]` to enable this path. Without
either library every batch uses the ordinary path. On an Apple laptop with
DuckDB 2.0.1, 5,000 three-column rows took about 6 ms this way and 64 ms as
pages of VALUES. [Measure your own workload](#reproduce-timings-and-memory).

Set the threshold to 0 to use the ordinary path. The dialect normally
prepares the conversion once and reuses it. If a `before_cursor_execute` or
`do_executemany` listener can modify the parameters, the dialect checks the
final values again before registering them. If a cursor listener changes
the SQL, DuckDB executes the replacement statement directly.

Arrow and pandas infer one type per column, so some batches would store
different values than individually bound parameters. Those batches stay on the
ordinary path, which stores the same values and takes longer. A batch stays on
the ordinary path when:

- the statement uses `Insert.from_select()` or has RETURNING, `values()` expressions, prefixes such as
  `OR REPLACE`, hints or CTEs, or the table has SQL-expression or sequence
  defaults
- a column type has a bind expression, or is a `Map` or `Union`
- a column mixes integers above the float precision limit with floats
- a non-numeric column, such as `String`, mixes integers or booleans with
  floats, or holds `Decimal` values. This includes LIST items and STRUCT
  fields of such a column. A LIST or STRUCT column whose members are all
  numeric may mix integers and floats, but stays on the ordinary path when it
  holds `Decimal` values
- a column, LIST item or STRUCT field mixes `date` with `datetime` values, or
  naive with time-zone-aware datetimes
- a column, LIST item or STRUCT field mixes binary values with strings,
  because the registered Arrow value can change UTF-8 text or backslashes
- a column, LIST item or STRUCT field mixes dates, datetimes or times with
  numbers, which Arrow reads as an offset from 1970
- a column without declared STRUCT fields, such as `Variant` or `String`, holds
  dictionaries whose keys or key order differ between rows. With only pandas,
  any dictionary in such a column has this effect
- only pandas can hold the batch and the dictionaries of a `Struct` column do
  not all have the same keys in the same order, or one LIST item or STRUCT field
  holds several kinds of values
- a value is a `timedelta`, a `time` with a time zone, a non-finite `Decimal`,
  or a `Decimal` that needs more than 38 digits
- a value is a NumPy `timedelta64`, `float16` or `datetime64` with a unit of
  days or longer. With only pandas, any NumPy scalar inside a list or dictionary
  has this effect
- a value has a type DuckDB cannot bind, such as a plain `enum.Enum` member or a
  `pathlib.Path`. The insert then raises the same error as a small batch
- STRUCT keys in one column differ only in case
- only pandas can hold the batch and it contains NaN, because DuckDB's pandas
  scan treats NaN as NULL while ordinary bindings preserve NaN

To check which path a batch takes, compare timings with
`duckdb_copy_threshold=0`.

## Direct Arrow ingestion

When data already has an Arrow schema, avoid creating Python row dictionaries
or a pandas DataFrame:

```python
import pyarrow as pa
from sqlalchemy import Column, BigInteger, MetaData, Table
from duckdb_sqlalchemy import insert_from_arrow

events = Table("events", MetaData(), Column("id", BigInteger))
with engine.begin() as conn:
    events.create(conn)
    insert_from_arrow(conn, events, pa.table({"id": [9007199254740993, None]}))
```

`insert_from_arrow(conn, table, data, columns=None)` accepts an Arrow Table,
RecordBatch or RecordBatchReader. Target columns correspond positionally to
the source schema; by default it uses the source names. Names are quoted,
including spaces and reserved words. A reader is consumed by insertion.
Temporary registration is removed on success or failure.

The connection controls commit and rollback. This API uses already-typed Arrow
values and DuckDB's target-column casts; SQLAlchemy bind processors and
client-side defaults do not run. Use ordinary SQLAlchemy inserts when those
processors or defaults are part of your data contract.

For typed reloads, `on_conflict="ignore"` keeps existing rows whose keys conflict.
`on_conflict="replace"` applies DuckDB's native `INSERT OR REPLACE` semantics.
Supply all required target columns for replacement, particularly NOT NULL
columns, and test the table's constraints. The default plain INSERT continues
to raise on conflicts. Conflict modes do not change transaction ownership.

Structured write statements with RETURNING buffer their returned rows to provide
an exact affected-row count for ORM version checks. Arrow RETURNING uses a materialized Arrow table; the bounded batch interface
is intended for SELECT results. A Core `insert()` with several parameter sets
and `.returning(...)` runs each `insertmanyvalues_page_size` page as a DuckDB
relation when `duckdb_arrow=True`, on every DuckDB version, and joins the Arrow
tables DuckDB exports for the pages. Its Arrow result therefore has the same
column types as a single-row insert and contains only the returned columns.

## Bounded Arrow reads

`duckdb_arrow=True` exposes both a full Arrow table and batch reads:

```python
from sqlalchemy import text

with engine.connect() as conn:
    result = conn.execution_options(duckdb_arrow=True).execute(
        text("SELECT i FROM range(1000000) AS t(i)")
    )
    with result.batches(batch_size=65536) as reader:
        for batch in reader:
            process(batch)
```

`.batches()` returns a reader with `schema`, `read_next_batch()`,
`read_all()`, iteration and `close()`. Iteration holds one batch at a time.
`read_all()` materializes the remaining stream. Exhaustion, explicit close,
the reader context manager, result close or connection rollback/close releases ownership. A partially
consumed reader must be consumed or closed before another statement runs on
the same connection. Attempts to fetch rows from that active result raise
`InvalidRequestError`. A separate connection can run independent work.

### Arrow results on DuckDB 2.0

DuckDB 2.0 copies every row of a DB-API result to export it as Arrow, builds
that copy before the first batch of a reader, and warns about it. With
`duckdb_arrow=True` the dialect therefore runs the statement as a DuckDB
relation on DuckDB 2.0, so `result.arrow` and `result.batches()` use as much
memory as on DuckDB 1.x. This changes when the work happens:

- A statement that only reads runs when its result is first read, not when it
  is executed. A conversion or other runtime error is raised by `result.arrow`
  or `result.batches()`, as the SQLAlchemy error `execute()` raises on DuckDB
  1.x. Errors found while binding the statement, such as an unknown column, are
  still raised by `execute()`. Opt-in transient-error retries cover `execute()`
  only.
- A result that is never read does not run its statement. The statement runs
  exactly once when the result is read, however it is read.
- Statements that write, including `INSERT ... RETURNING`, run once in
  `execute()`.
- When another statement, a commit or a rollback runs before the result is
  read, the result is read first into Python rows, as for any other result.
- Fetching rows from such a result instead of Arrow reads the whole result
  into Python rows first. Set `duckdb_arrow` on the statements that are read
  as Arrow, not on the whole engine, when other results are large.
- `fetch_df_chunk()` on the DBAPI cursor is not available for these results.
  Use `df()`, `to_arrow_table()` or `to_arrow_reader()`.

Raw Arrow calls on a DBAPI cursor without the option, such as
`result.cursor.to_arrow_table()`, keep DuckDB's copy and its warning.

Ordinary tuple results are buffered when another statement runs before they
are exhausted. That preserves their rows but can use substantial memory.
Fetch failures propagate instead of turning into empty successful results.

A single explicit Arrow `RETURNING` uses the Arrow table's row count directly.
When SQLAlchemy needs rows for generated primary keys or `return_defaults()`,
the dialect reads both rows and typed Arrow from the same write result.
Multi-row inserts skip the row position lookup unless SQLAlchemy adds sentinel
columns for ordering. Automatic Python-row inserts retain ordinary execution for
SQL-side bind expressions and MAP columns (including lists of MAP), because
replacing their compiled SQL with inferred Arrow can change values or fail
casts. These batches favor correctness over the register optimization. Direct
typed Arrow ingestion remains available for already-typed SQL values.

Arrow inference checks original integer precision only in inferred floating
columns. Integer/string columns avoid the redundant Python safety scan, while
mixed integers/floats still decline lossy inference. Nested numeric fields are
checked as well, including the pandas fallback, and only when the inferred
Arrow type has a floating field.

When Arrow cannot hold a batch, for example because a value is an integer
beyond int64, the batch is registered as a pandas DataFrame. DuckDB types a
DataFrame column of Python objects from a sample of `pandas_analyze_sample`
rows (1000 by default) and converts the other rows to that type. For the
bulk INSERT the dialect raises `pandas_analyze_sample` to the batch size, so
every row is analyzed, and restores the previous value afterwards.

## Reflection

SQLAlchemy 2.1's multi-table existence checks use a catalog batch plus one
visibility query, regardless of the number of names. Bulk reflection filters
table/view kind and temporary/default scope before resolving shadows.
Enum metadata is queried only for enum columns.

An `Inspector` resolves the tables and views of a schema once and reuses the
result for columns, keys, constraints, indexes and comments. `MetaData.reflect()`
on 20 tables takes 10 statements. Create a new `Inspector`, or call
`Inspector.clear_cache()`, after DDL: an `Inspector` can otherwise keep
reporting a table that was dropped or replaced.

## Reproduce timings and memory

```sh
pip install -e ".[dev]"
python benchmarks/run.py --rows 100000 --repeats 3 --output benchmark.json
```

The benchmark records startup, native and SQLAlchemy insert paths, bulk
registration, direct Arrow and pandas ingestion, tuple/Arrow/batch reads and
reflection. The `copy_rows` case includes temporary CSV serialization and
loading. The `arrow_returning` case includes preparing parameter dictionaries,
executing a paged INSERT and checking the returned Arrow table. Each sample
runs in a fresh process. Write cases check stored values above 2**53, row
counts and aggregate checksums.

For timing comparisons, use the same interpreter, dependency versions and
benchmark script for both revisions. Disable allocation tracing on both runs
to avoid timing the cost of tracking Python objects.

```sh
python benchmarks/run.py --cases startup copy_rows --rows 100000 --repeats 9 --no-tracemalloc
python benchmarks/run.py --cases arrow_returning --rows 10000 --repeats 9 --no-tracemalloc
```

JSON contains dependency/platform versions, median and per-sample elapsed
times, Python allocations measured with tracemalloc, process peak RSS where
available and query counts. RSS includes native libraries and process setup;
Python allocation measurements exclude Arrow/DuckDB native allocations.
The timed direct Arrow case starts with an existing Arrow table, while Core
insert includes construction and processing of Python parameters. These
measurements represent different source-data paths.

CI runs a 10000-row smoke benchmark and compares existing paths against
reviewed baseline commit `6b41e798d7525a94176ada4e6a7ac1cb3d648df3`
on the same runner/dependencies. Raw JSON is uploaded as `benchmark-results`.
Correctness and the reflection query budget are required checks. Timing
differences are recorded; noisy CI timing alone does not fail a merge.

For large loads, COPY from Parquet can avoid Python value conversion entirely;
see [analytical queries and COPY helpers](olap.html). CSV serialization honors
single-character delimiter (`delim`, `delimiter` or `sep`), quote and escape
options. Prefer typed Arrow/Parquet for binary, nested and exact decimal data.

## Profiling and query tags

SQLAlchemy's `echo=True` logs statements and parameters; use `hide_parameters=True`
when values should stay out of logs. For a DuckDB query profile, run these
commands on the same connection as the query and consume its result fully:

```python
with engine.connect() as conn:
    conn.exec_driver_sql("PRAGMA enable_profiling='json'")
    conn.exec_driver_sql("PRAGMA profiling_output='query-profile.json'")
    try:
        conn.exec_driver_sql("SELECT sum(i) FROM range(1000000) AS t(i)").all()
    finally:
        conn.exec_driver_sql("PRAGMA disable_profiling")
```

The JSON file records operators, timings and cardinalities. Compare identical
queries, data and DuckDB settings. Profiles contain SQL text, and the output
file is written outside transaction rollback.

A fixed SQL comment can identify a workload without changing parameter values:

```python
from sqlalchemy import event

@event.listens_for(engine, "before_cursor_execute", retval=True)
def tag_query(conn, cursor, statement, parameters, context, executemany):
    return "/* workload: nightly-rollup */ " + statement, parameters
```

Use a constant tag or validate dynamic labels before including them in SQL.
Commented writes retain the dialect's DML row counts.

## Recorded comparison

A same-runner CI smoke comparison at commit
`4a8e2c00426322c4e6e688aa816c3a6d04e2acd4` used 10000 rows and two
fresh-process samples per case. SQLAlchemy, DuckDB, pandas and Arrow versions
are recorded in the [raw benchmark job](https://github.com/leonardovida/duckdb-sqlalchemy/actions/runs/36757147809/job/110030166866).

| Path | Reviewed baseline | This sweep |
| --- | ---: | ---: |
| Core inserts | 0.316 s | 0.317 s |
| Bulk registration | 0.183 s | 0.194 s |
| pandas registration | 0.061 s | 0.089 s |
| Batched existence reflection | 0.214 s / 201 queries | 0.013 s / 2 queries |
| Direct typed Arrow inserts | unavailable | 0.025 s |

Reflection improved roughly 17 times in this sample. Core insert speed was
unchanged; bulk and pandas paths pay for checks that prevent silent coercion.
Direct Arrow avoids Python parameter construction when the source is already
typed Arrow. Two samples are a smoke comparison; rerun on representative
production data before treating timing differences as stable estimates.

## Quack test bench

From a checkout with the development dependencies and DuckDB 2.0 installed,
run the following commands. Both start a temporary server in a separate
process on loopback and remove the database on exit.

```sh
python benchmarks/quack.py --rows 100000 --repeat 9
python benchmarks/quack.py --suite
```

The first command reports median milliseconds after one warm-up per case.
It compares the fetched rows for point lookups, grouped joins, dashboard
filters, window functions and ordered reads with embedded DuckDB. It also
checks table discovery, both 100-row write paths and rollback. Query timings
reuse a connection and include fetching rows. `connect_read_close` includes
a new connection, a count query and teardown. Compare runs with the same
hardware, versions, row count and repetition count. Network latency to a
remote host will change the results.

The second command runs the repository's upstream SQLAlchemy dialect suite
against a fresh Quack server with a queue pool. For focused regression tests
run `pytest duckdb_sqlalchemy/tests/e2e/test_quack*.py`. These include a pinned
TLS connection and a hard server restart with an open transaction. The
[CI workflow](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/.github/workflows/pythonapp.yaml)
requires the benchmark correctness checks and the Quack suite on SQLAlchemy
2.0 and 2.1. Timings are informational.
