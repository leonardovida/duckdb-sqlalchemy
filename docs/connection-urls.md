---
layout: default
title: Connection URLs
---

# Connection URLs

DuckDB URLs follow the standard SQLAlchemy shape:

```
duckdb:///<database>?<config>
```

## Common examples

```
duckdb:///:memory:
duckdb:///analytics.db
```

Use absolute paths when you need a specific location:

```
duckdb:////absolute/path/to/analytics.db
```

## Config in the query string

DuckDB settings from `duckdb_settings()` can be passed as URL query params:

```
duckdb:///analytics.db?threads=4&memory_limit=1GB
```

The `URL` helper will coerce booleans and sequences for you:

```python
from duckdb_sqlalchemy import URL

url = URL(database="analytics.db", threads=4, memory_limit="1GB")
```

## Dialect-only query params (pool overrides)

Override the default pool class in the URL when needed:

```
duckdb:///analytics.db?duckdb_sqlalchemy_pool=queue
duckdb:///analytics.db?pool=queue
```

Supported values: `queue` (`queuepool`), `null` (`nullpool`), `singleton`
(`singletonthreadpool`). Unknown values emit a `DuckDBEngineWarning` and fall
back to the default pool class.

## URL helper

Use the `URL` helper to build URLs safely (it handles booleans and sequences for you):

```python
from sqlalchemy import create_engine
from duckdb_sqlalchemy import URL

url = URL(database=":memory:", memory_limit="1GB")
engine = create_engine(url)
```

## MotherDuck URL helper

Use `MotherDuckURL` to build MotherDuck URLs with validated routing and
instance-cache params. All params are kept in the URL query, so `str(url)`
round-trips through `sqlalchemy.engine.make_url`; at connect time the dialect
moves routing params into the `md:` database string and applies the rest as
DuckDB config:

```python
from sqlalchemy import create_engine
from duckdb_sqlalchemy import MotherDuckURL

url = MotherDuckURL(
    database="md:my_db",
    attach_mode="single",
    access_mode="read_only",
    session_name="team-a",
    query={"memory_limit": "1GB"},
)
engine = create_engine(url)
```

Local or staging endpoint overrides belong in the same path-query bucket:

```python
url = MotherDuckURL(
    database="md:my_db",
    host="localhost",
    port=1984,
    tls="off",
)
```

## Manual escaping

If you build URLs manually and your token contains special characters, escape it:

```python
import os
from urllib.parse import quote_plus
from sqlalchemy import create_engine

escaped = quote_plus(os.environ["MOTHERDUCK_TOKEN"])
engine = create_engine(f"duckdb:///md:my_db?motherduck_token={escaped}")
```

See [motherduck.md](motherduck) for MotherDuck-specific examples and options.

## Quack remotes

Use `duckdb+quack://:token@host:port/catalog` to run a SQLAlchemy session on
a [Quack server](https://duckdb.org/docs/2.0/quack/overview). This requires
DuckDB 2.0 or newer, Python 3.11 or newer and the Quack extension on the
client and server. The client must be able to load the extension locally.

Build the URL with SQLAlchemy to keep special characters in the token intact.

```python
import os

from sqlalchemy import URL, create_engine, inspect, text

url = URL.create(
    "duckdb+quack",
    username="",
    password=os.environ["QUACK_TOKEN"],
    host="localhost",
    port=9494,
    database="analytics",
)
engine = create_engine(url, hide_parameters=True)
with engine.connect() as conn:
    print(inspect(conn).get_table_names())
    print(conn.execute(text("SELECT :n + 1"), {"n": 41}).scalar_one())
engine.dispose()
```

The client opens a private in-memory database, attaches the endpoint and
runs `CONNECT` before SQLAlchemy begins a transaction. The optional path
selects the remote catalog and its `main` schema. Omit it to use the server
default. Use `engine.begin()` to commit a block or roll it back on error.
`isolation_level="AUTOCOMMIT"` commits each statement individually.

Supply the token as the password and leave the username empty. The URL accepts
the [Quack options](https://duckdb.org/docs/2.0/quack/reference#attach-options)
`disable_ssl=true|false`, `ssl_fingerprint`, `client_id` and
`heartbeat_timeout` in seconds. Use TLS outside loopback. The dialect rejects
duplicate or unknown options. Pass client settings through
`connect_args={"config": {"threads": 2}}`.

### Session lifetime and limits

- Each checkout opens a fresh session by default (`NullPool`). With
  `?pool=queue`, the dialect re-establishes the remote route and catalog
  before reuse and discards a connection if restoration fails. Temporary
  tables and settings can survive reuse. Keep the default for independent
  users and enforce authorization on the server.
- Run one statement at a time. The dialect manages `CONNECT` and
  `DISCONNECT` and rejects them in application SQL. Raw driver access can
  change session state. Applications that accept untrusted SQL still need
  [access controls and isolation](https://duckdb.org/docs/2.0/quack/security).
- A read-only probe checks native parameter forwarding on each new session.
  While [DuckDB Quack issue #323](https://github.com/duckdb/duckdb-quack/issues/323)
  applies, the dialect uses server-side `PREPARE` and `EXECUTE` for bound
  statements. DuckDB's Python driver renders typed values into the
  `EXECUTE` text. **Server query logs can contain parameter values** even
  with SQLAlchemy's `hide_parameters=True`. This fallback depends on a
  private DuckDB 2.0 conversion API and requires a preparable statement.
  Use parameter-free DDL. For batch inserts prefer Core table inserts,
  which can send many rows per statement. Text `executemany` sends each
  parameter set separately.
- DuckDB 2.0 cannot export Arrow results or register client data in a
  proxied session. Leave `duckdb_arrow` disabled. For local and remote
  joins, use a regular `duckdb://` engine with [ATTACH or quack_query](olap#quack-remote-queries).

## Local file settings

Routing params are only moved into the database string for `md:` and
`motherduck:` databases. For local files and `:memory:`, keys such as
`access_mode` stay DuckDB config, so `duckdb:///analytics.db?access_mode=read_only`
opens the existing file read-only.

`duckdb_sqlalchemy.make_url` is deprecated. Use `URL` to build URLs, or
`sqlalchemy.engine.make_url` to parse URL strings.

## Pool defaults

Pooling behavior is described in [configuration.md](configuration)
(QueuePool for local files and named `:memory:name` databases, NullPool for
MotherDuck and Quack, SingletonThreadPool for `:memory:` and empty `duckdb://` URLs) and
can be overridden with `poolclass`. A plain `:memory:` database is private to
the thread that opened it.
