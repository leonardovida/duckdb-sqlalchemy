---
layout: default
title: DuckDB SQLAlchemy connection URLs
description: Choose a SQLAlchemy URL for in-memory DuckDB, local files, MotherDuck or a remote Quack server. Configure TLS, pool overrides and routing.
---

# DuckDB SQLAlchemy connection URLs

Use a standard SQLAlchemy URL for local DuckDB, an `md:` database for
MotherDuck, or `duckdb+quack://` for a proxied Quack session. Build
URLs with SQLAlchemy or this package's helpers when values need validation or
escaping.

## Choose a URL

- Use [`duckdb://`](#common-examples) for a file or in-memory database.
- Add [DuckDB settings](#config-in-the-query-string) to a local URL.
- Use [`MotherDuckURL`](#motherduck-url-helper) for MotherDuck routing.
- Use [`duckdb+quack://`](#quack-remotes) for remote transactions and reflection.
- Read [pool defaults](#pool-defaults) when selecting an engine lifecycle.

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

For a literal query value containing reserved characters, use the URL helper
or percent-encode the value once. For example, a space in a session name
becomes `%20`. Encoding does not protect secrets. Let the dialect read
`MOTHERDUCK_TOKEN` from the process environment so tokens stay out of URLs,
logs and error reports.

See [MotherDuck configuration](motherduck.html) for MotherDuck-specific examples and options.

## Quack remotes

Choose how your application uses a [Quack server](https://duckdb.org/docs/2.0/quack/overview).

- **Proxied session.** Use `duckdb+quack://:token@host:port/catalog` to run
  queries, transactions and schema inspection on the server. The dialect
  manages both `ATTACH` and `CONNECT`.
- **Non-proxied session.** Keep your `duckdb://` engine and
  [attach the remote catalog](olap.html#attach-for-multi-database-analytics)
  without calling `CONNECT`. The session stays local, so a query can join
  local tables with remote tables.

The proxied dialect requires DuckDB 2.0 or newer, Python 3.11 or newer and
the Quack extension on the client and server. The client must be able to
load the extension locally.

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
With `isolation_level="AUTOCOMMIT"`, statements commit individually unless
you explicitly issue `BEGIN` or `START TRANSACTION`. End a manual transaction
with SQL `COMMIT` or `ROLLBACK`, or call `conn.commit()` or `conn.rollback()`.
Subsequent statements return to autocommit. Keep the whole transaction on
one SQLAlchemy connection. Avoid mixing SQLAlchemy and raw driver calls.

Supply the token as the password and leave the username empty. The URL accepts
the [Quack options](https://duckdb.org/docs/2.0/quack/reference#attach-options)
`disable_ssl=true|false`, `ssl_fingerprint`, `client_id` and
`heartbeat_timeout` in seconds. Use TLS outside loopback. For a self-signed
server certificate, obtain the fingerprint from a trusted source and pass
`query={"ssl_fingerprint": fingerprint}` to `URL.create`. This enables TLS even
on loopback. An empty pin, a mismatched certificate or a pin combined with
`disable_ssl=true` fails. The dialect rejects duplicate or unknown options. Pass client settings through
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

### Quack limitations and workarounds

These limitations were verified with DuckDB 2.0.0 and 2.0.1. The
[Quack test bench](performance.html#quack-test-bench) runs real client and server
processes on both SQLAlchemy 2.0 and 2.1 in CI.

**Parameters and logging.** A read-only probe on each new session checks
whether the client can forward a bound parameter. With
[duckdb/duckdb-quack#323](https://github.com/duckdb/duckdb-quack/issues/323),
the dialect prepares the original SQL on the server and sends typed values
in the SQL text of `EXECUTE`. **Server logs and authorization callbacks can
see the values**, even with `hide_parameters=True`. That setting hides values
in SQLAlchemy logs and redacts fallback execution errors on the client.
If values may never appear in SQL text, avoid sending them through this
fallback. Do not rely on a parameterized query template alone for authorization.

The fallback needs a statement that supports `PREPARE`. Use parameter-free DDL
and prefer Core table inserts for batches. Text `executemany` sends each
parameter set separately. The dialect reuses one prepared statement for
consecutive eligible reads and uses DuckDB's private `value_literal` helper
for types such as decimals and nested maps. If the helper is unavailable,
unsupported binds raise an error. When the probe succeeds, the dialect uses
native binding directly. Retire the fallback when the supported clients pass
the [binding and transaction tests](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/duckdb_sqlalchemy/tests/e2e/test_quack_dialect.py)
with native forwarding.

**Commit and recovery.** The Python driver's `commit()` checks local state
even after `CONNECT`, so the dialect sends SQL `COMMIT` for an open remote
transaction. Keep this workaround until native commits are visible from a
second session. A lost connection during commit leaves the outcome uncertain.
Check the stored result using a stable request ID on a fresh connection
before deciding whether to repeat a write. The dialect discards lost sessions
and never replays a transaction or commit.

Retries are off by default. With `duckdb_retry_count` set, only eligible
reads that fail with a transient error can retry. A manual transaction or
earlier work in the same transaction prevents retry. Redaction preserves
this decision. When a session is lost, close the failed connection and
check out a new one after the server recovers. Use
[the restart tests](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/duckdb_sqlalchemy/tests/e2e/test_quack_transport.py)
to verify behavior against a new client or server version.

**Arrow and local data.** DuckDB 2.0 cannot export Arrow results or
register client data in a proxied session. Leave `duckdb_arrow` disabled.
For local and remote joins, use a regular `duckdb://` engine with
[ATTACH or quack_query](olap.html#quack-remote-queries). Revisit this restriction
when the connected driver supports relation materialization and Arrow export.

### Apache Superset integration status

[Superset 6.1.0](https://pypi.org/project/apache-superset/6.1.0/) requires
SQLAlchemy 1.4. This package requires SQLAlchemy 2.x. The
[Superset Quack proposal](https://github.com/apache/superset/pull/47074)
has its own driver registration and connection setup. Installing this package
alone does not enable that integration. An adapter using this dialect must
pass the full server URL, leave the `duckdb.quack` registration to the package,
and avoid issuing a second `ATTACH` or `CONNECT`. Omit the draft's `alias`
option. Superset's default database policy restricts DuckDB data sources.
Keep the policy in place and review deployment isolation and authorization
with your Superset administrator before enabling a remote engine.

## Local file settings

Routing params are only moved into the database string for `md:` and
`motherduck:` databases. For local files and `:memory:`, keys such as
`access_mode` stay DuckDB config, so `duckdb:///analytics.db?access_mode=read_only`
opens the existing file read-only.

`duckdb_sqlalchemy.make_url` is deprecated. Use `URL` to build URLs, or
`sqlalchemy.engine.make_url` to parse URL strings.

## Pool defaults

Pooling behavior is described in [configuration](configuration.html)
(QueuePool for local files and named `:memory:name` databases, NullPool for
MotherDuck and Quack, SingletonThreadPool for `:memory:` and empty `duckdb://` URLs) and
can be overridden with `poolclass`. A plain `:memory:` database is private to
the thread that opened it.
