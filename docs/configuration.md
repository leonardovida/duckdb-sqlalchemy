---
layout: default
title: DuckDB SQLAlchemy engine configuration
description: Set memory limits, threads, read-only mode and connection pools. Load DuckDB extensions and register filesystems from SQLAlchemy.
---

# Configure DuckDB SQLAlchemy engines

Pass DuckDB settings through `connect_args["config"]` or URL query parameters.
Set `read_only` in the URL or as a connect argument, choose a pool deliberately for
in-memory databases, and keep MotherDuck routing options on MotherDuck URLs.

## Choose a configuration method

- Use [`connect_args`](#connect_args-basics) for typed Python values and objects such as filesystems.
- Use [URL query parameters](#url-query-configuration) for deploy-time settings.
- Read [pool defaults and concurrency](#pool-defaults-and-concurrency) before sharing `:memory:` engines across threads.
- Use the [checkpoint helper](#checkpoint-helper) when a checkpoint must be coordinated with SQLAlchemy's transaction state.

## `connect_args` basics

```python
from sqlalchemy import create_engine

engine = create_engine(
    "duckdb:///:memory:",
    connect_args={
        "read_only": False,
        "config": {
            "memory_limit": "500MB",
            "threads": 4,
        },
    },
)
```

The supported keys are DuckDB configuration settings. See the DuckDB docs for the authoritative list.

## URL query configuration

You can also pass DuckDB settings in the connection URL:

```python
engine = create_engine("duckdb:///analytics.db?threads=4&memory_limit=1GB")
```

If you supply a setting in both the URL and `connect_args["config"]`, the URL value wins.
This includes MotherDuck routing parameters such as `session_name` and `attach_mode`.

Open an existing file read-only from the URL or from `connect_args`. A missing
file then raises an error instead of being created. If both are set,
`connect_args={"read_only": ...}` wins:

```python
engine = create_engine("duckdb:///analytics.db?read_only=true")
engine = create_engine("duckdb:///analytics.db", connect_args={"read_only": True})
```

Every connection to one file in a process must use the same settings. See
[different configuration errors](troubleshooting.html#the-file-is-open-with-a-different-configuration).

## Validation and error behavior

- Config key names are identifier-validated before `SET` statements are emitted.
  SQL fragments or punctuation in key names are rejected with `ValueError`.
- Unknown but syntactically valid keys are forwarded to DuckDB and may fail with
  DuckDB's native "unrecognized configuration parameter" error.
- MotherDuck path-query options (`attach_mode`, `session_name`, `access_mode`,
  `connection_timeout`, and related keys) are handled specially for
  `md:`/`motherduck:` URLs, where they move into the database string. For local files they are ordinary DuckDB config. See
  [MotherDuck configuration](motherduck.html) and [connection URLs](connection-urls.html).

## Preload extensions

DuckDB installs and loads many extensions by itself when a query needs them.
Preload an extension to have it ready on every connection. The dialect installs
it first when it is missing, unless `autoinstall_known_extensions` is off:

```python
engine = create_engine(
    "duckdb:///:memory:",
    connect_args={
        "preload_extensions": ["httpfs"],
        "config": {"s3_region": "ap-southeast-1"},
    },
)
```

For safety, extension names must be plain identifiers (`[A-Za-z0-9_]+`).
Values containing spaces, punctuation, or SQL fragments are rejected.

## Register filesystems

You can register filesystems via `fsspec`. Install the implementation for the
filesystem first, for example `pip install gcsfs` for Google Cloud Storage:

```python
from fsspec import filesystem
from sqlalchemy import create_engine

engine = create_engine(
    "duckdb:///:memory:",
    connect_args={
        "register_filesystems": [filesystem("gcs")],
    },
)
```

## Pool defaults and concurrency

- Exact `:memory:` and empty database URLs (`duckdb://`) use `SingletonThreadPool`,
  which keeps one connection per thread. Connections in the same thread see the
  same in-memory database. Each other thread gets its own empty database, so
  tables created in one thread are missing in another.
- `SingletonThreadPool` keeps connections for five threads by default. When a
  sixth thread connects, the pool closes the connection of another thread, even
  one in use, which then fails with `Connection already closed` and loses its
  in-memory database. Pass `pool_size` to keep more threads, for example
  `create_engine("duckdb:///:memory:", pool_size=16)` for up to 16 threads.
- Named in-memory URLs such as `:memory:analytics` use `QueuePool`, and every
  connection in the process sees the same database. Use a named in-memory
  database or a file when several threads share data, for example in a web
  application or a thread pool.
- Local file paths also use `QueuePool` so ORM and `Session` workloads can reuse a live DuckDB connection.
- [Quack](connection-urls.html#quack-remotes) uses `NullPool` by default so each checkout gets its own remote session.
- MotherDuck defaults to `NullPool` to avoid keeping cloud sessions open unless you opt into pooling.

Override with `poolclass` if you need a different pooling strategy:

```python
from sqlalchemy import create_engine
from sqlalchemy.pool import NullPool

engine = create_engine("duckdb:///analytics.db", poolclass=NullPool)
```

You can also switch the dialect default pool class via URL or env var:

- URL: `duckdb_sqlalchemy_pool=queue` (alias: `pool=queue`). Values: `queue`,
  `null`, `singleton` and their `queuepool`, `nullpool`, `singletonthreadpool`
  spellings.
- Env: `DUCKDB_SQLALCHEMY_POOL=queue`

For long-lived MotherDuck pools, set `pool_pre_ping=True` and consider
`pool_recycle=23*3600` to pick up backend upgrades.

## Checkpoint helper

DuckDB's `CHECKPOINT` statement can fail on a SQLAlchemy connection after
writes because SQLAlchemy 2.x keeps the connection inside an implicit
transaction until you commit or roll it back.

Use the explicit helper instead:

```python
from sqlalchemy import text

from duckdb_sqlalchemy import checkpoint

with engine.connect() as conn:
    conn.execute(text("insert into events values (1)"))
    checkpoint(conn)
```

`checkpoint(conn)` commits the current transaction before and after the
checkpoint so the connection does not remain in an aborted state. Because it
commits, do not call it inside an `engine.begin()` or `connection.begin()`
block: the block's later statements would run outside the transaction you
opened. Pass `commit=False` to run only the checkpoint. It also accepts an ORM
`Session` and raw DuckDB connections.
