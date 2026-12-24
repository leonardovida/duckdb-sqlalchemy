---
layout: default
title: MotherDuck with DuckDB SQLAlchemy
description: Connect SQLAlchemy to MotherDuck, select a compatible DuckDB version, configure tokens and sessions, and scale concurrent readers and writers.
---

# Use MotherDuck with DuckDB SQLAlchemy

Use the `md:` database prefix for MotherDuck connections. Install the
`motherduck` extra, choose a token and pooling pattern for the workload, and
keep each engine scoped to one session context or tenant when isolation matters.

## Connect an application

- Start with the [version and install guidance](#duckdb-versions).
- Pick a [connection pattern](#choose-a-connection-pattern) for scripts, readers, writers, or tenants.
- Configure [tokens and startup options](#tokens) before creating the engine.
- Read [reader pools](#reader-pools-with-read-scaling) for concurrent dashboards.
- Use [session context](#session-context) or [one Duckling per tenant](#one-duckling-per-tenant) for isolation.
- Deploy data apps with [Dives](#dives) and the dedicated [Dive guide](dives.html).
- [Create or update Flights from GitHub](olap.html#flights-from-github) and [query usage by run](olap.html#flight-usage).

Database names may not contain commas.

```python
from sqlalchemy import create_engine

engine = create_engine("duckdb:///md:my_db")
```

## DuckDB versions

MotherDuck accepts a range of DuckDB client versions and rejects connections
from versions outside it. In December 2026 MotherDuck accepts DuckDB 1.4.1 to
1.5.6 and DuckDB 2.0.1 in every region, and us-east-1 also accepts 1.4.0.
MotherDuck rejects DuckDB 2.0.0 clients, and it rejects DuckDB 1.3 clients,
which are past their end of life, with an error that asks them to upgrade.

duckdb-sqlalchemy supports DuckDB 1.3 and every DuckDB 2.0 release for local
databases, and a plain `pip install duckdb-sqlalchemy` installs the newest
DuckDB release for your Python version, which MotherDuck may not accept yet.
For MotherDuck, install the `motherduck` extra, which selects a DuckDB version
that MotherDuck accepts:

```bash
pip install -U "duckdb-sqlalchemy[motherduck]"
```

The extra requires `duckdb>=1.4.1,!=2.0.0,<2.0.2`, so it installs DuckDB 2.0.1
on Python 3.11 and newer and DuckDB 1.5.x on Python 3.10. Python 3.15 works
with MotherDuck through DuckDB 2.0.1. MotherDuck recommends DuckDB 2.0.1
clients for the newest features and optimizations. To keep a DuckDB 1.x client,
pin `duckdb<2` next to the extra.

### DuckDB 2.0 clients on MotherDuck

When you connect to MotherDuck with DuckDB 2.0.1:

- With the [December 10 storage upgrade](https://motherduck.com/docs/about-motherduck/release-notes/),
  MotherDuck supports [triggers](types-and-caveats.html#triggers), shredded
  `VARIANT` storage, and data-modifying CTEs and `NEAREST BY` joins in views
  and macros. Existing data keeps its previous format until rewritten.
  DuckLake catalogs now use the 1.1 specification. These are service changes
  and require no new dialect settings.
- Use a current MotherDuck extension when writing to tables with triggers.
  Older clients can fail on writes that would fire them. MotherDuck still
  does not support nested schemas or the Quack protocol.
- A view that you create or re-create with a DuckDB 2.0.1 client and that
  references objects in its own database keeps working when the database is
  attached under a different name.
- DuckDB 1.x clients cannot read `TIMESTAMPTZ_NS` columns, including those
  inside nested types. MotherDuck can report the type as `UNKNOWN`, which
  SQLAlchemy reflects as `NullType` with a warning. A scan that reads the
  column can fail even if the 1.x query casts it. Select only compatible
  columns, upgrade the reader to 2.0.1, or use a 2.0.1 client to create a
  view that casts the column to `TIMESTAMPTZ` for older readers.
- An updated extension can report a null `last_value` in `duckdb_sequences()`
  when the sequence has no recorded value. Use `inspect(conn).has_sequence(name)`
  to check existence independently of the last value.
- `md_list_flight_runs()`, `md_get_flight_run()` and `md_run_flight()` add
  `started_by_id` and `started_by_name` columns, and `md_get_flight_version()`
  adds a `metadata` map. See [MotherDuck Flights](olap.html#motherduck-flights).
- The December 17 extension adds [GitHub sources and version origins](olap.html#flights-from-github)
  and [per-run Flight usage](olap.html#flight-usage). If the functions are
  missing on 2.0.1, restart the client with an updated MotherDuck extension.
- The December 22 extension adds [links that keep a Flight in sync with GitHub](olap.html#keep-a-flight-in-sync-with-github).

MotherDuck publishes end-of-support dates in its
[version lifecycle schedule](https://motherduck.com/docs/troubleshooting/version-lifecycle-schedules/)
and the current range per region in
[duckdb-versions.json](https://motherduck.com/docs/duckdb-versions.json).

## Choose a connection pattern

Each MotherDuck account runs its queries on its own Duckling, and every
connection made with that account's read-write token shares it. Pick the
pattern by who reads and who writes:

| Workload | Token | Engine | Example |
| --- | --- | --- | --- |
| Scripts, notebooks, ELT jobs | Read-write | `create_motherduck_engine(database="md:<db>", attach_mode="single")` | [`motherduck_quickstart.py`](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/examples/motherduck_quickstart.py) |
| Several processes writing the same database | Read-write | One engine per process, retry the transaction on write conflicts | [`motherduck_concurrent_writers.py`](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/examples/motherduck_concurrent_writers.py) |
| Dashboards with many concurrent users | Read scaling | One engine per user with a stable `session_name` | [`motherduck_read_scaling.py`](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/examples/motherduck_read_scaling.py) |
| A backend serving anonymous reads | Read scaling | One engine whose pool rotates across session names | [`motherduck_read_scaling.py`](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/examples/motherduck_read_scaling.py) |
| Row filtering in a shared secure view | One service account | One engine per context | [Session context](#session-context) |
| Customer-facing analytics with isolated tenants | One service account per tenant | One cached engine per tenant token | [Tenants](#one-duckling-per-tenant) |
| Data apps in MotherDuck | Read-write | Deploy Dives with the `md_*_dive` helpers | [`motherduck_dive.py`](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/examples/motherduck_dive.py) |

Every example creates its own uniquely named database and drops it when it
finishes, so it can run against a real account.

## Quick start with config

DuckDB settings (threads, memory limits, etc.) can be passed via `connect_args`:

```python
engine = create_engine(
    "duckdb:///md:my_db",
    connect_args={"config": {"threads": 4, "memory_limit": "1GB"}},
)
```

## Tokens

Set `MOTHERDUCK_TOKEN` (or `motherduck_token`) in the environment and it will be picked up automatically when you connect to `md:` databases.
The environment token is not added when the URL or `connect_args` already carry a credential
(`token`, `motherduck_token`, `motherduck_oauth_token`, `oauth_token`, or `slt`), and it is never added
for local DuckDB files.
For OAuth, pass `motherduck_oauth_token` in `connect_args["config"]`.
Keep credentials out of URLs and avoid logging connection arguments.

For a separate read-scaling credential injected by a secret manager, use an
explicit connection argument.

```python
import os
from sqlalchemy import create_engine

engine = create_engine(
    "duckdb:///md:my_db",
    connect_args={"config": {"motherduck_token": os.environ["MOTHERDUCK_READ_SCALING_TOKEN"]}},
)
```

## Multiprocessing (fork)

DuckDB's Python client is not fork-safe, so `multiprocessing` children created with
`fork` can fail when opening new connections (commonly observed with MotherDuck or
file-backed databases). Use the `spawn` or `forkserver` start methods and create
engines/connections inside the child process.

## Options

### Connection-string parameters (instance cache key)

MotherDuck (and DuckDB) cache client instances by database path/connection string. Parameters that affect
routing or instance identity must end up in the database string so pooling and caching behave predictably.
Pass them as URL query params or via `connect_args["config"]`; the dialect moves them into the database
string for MotherDuck connections.

Parameters that are treated as part of the database string:

- `user`
- `host`, `region_host`, `port`, `tls`, `grpc_local_subchannel_pool`
- `session_name` (read-scaling affinity)
- `session_context` or `session_context.<key>` ([secure views](#session-context))
- `attach_mode` (`workspace` or `single`. `single` attaches only the named
  database and starts faster, but needs a database name: `md:?attach_mode=single`
  fails to connect)
- `access_mode` (`read_only` is accepted, but a read-write token can still
  write through such a connection. Use a read scaling token to make readers
  read-only)
- `dbinstance_inactivity_ttl` (preferred; `motherduck_dbinstance_inactivity_ttl`
  remains supported but is deprecated)
- `connection_timeout` (bounds how long opening the MotherDuck connection may
  take. `motherduck_connection_timeout` is accepted too)
- `saas_mode` (`pgendpoint` is supported when you need PG endpoint-compatible routing)
- `cache_buster`

Interval parameters (`connection_timeout`, `dbinstance_inactivity_ttl`) accept
DuckDB interval strings such as `30s`, `15m` or `2 minutes`, or a
`datetime.timedelta`.

MotherDuck reads these parameters literally, without decoding `%` escapes or
`+`, so the dialect writes each value into the database string unchanged. A
key or value that contains `&` or `#`, or a key that contains `=`, raises
`ValueError`, because MotherDuck would cut the value there.

For backward compatibility the dialect also accepts `session_hint`,
`motherduck_session_hint`, `motherduck_session_name`,
`motherduck_attach_mode`, `motherduck_saas_mode`, and `cachebust`, but it
normalizes them to the canonical keys above and emits a `DeprecationWarning`.
The same applies to the `motherduck_host`, `motherduck_region_host`,
`motherduck_port`, `motherduck_use_tls`, and
`motherduck_grpc_local_subchannel_pool` spellings.

Example:

```
duckdb:///md:my_db?attach_mode=single&access_mode=read_only&session_name=team-a
```

For local or staging routing, pass the endpoint override the same way:

```
duckdb:///md:my_db?host=localhost&port=1984&tls=off
```

If you pass these in `connect_args["config"]`, the dialect will move them into the database string automatically.

### Config parameters

Other DuckDB settings can be passed as URL query params or via `connect_args["config"]`:

- Any DuckDB `SET`-table config option (for example `memory_limit`, `threads`)
- MotherDuck startup auth keys such as `motherduck_token`, `token`, `motherduck_oauth_token`, and `oauth_token`

Example with a MotherDuck host override / PG endpoint-style routing:

```python
engine = create_engine(
    "duckdb:///md:my_db?host=custom.motherduck.com&port=443&tls=true&saas_mode=pgendpoint"
)
```

### Connection timeout

By default the MotherDuck extension waits for as long as the service asks it
to, for example while a dedicated Duckling is still starting. Set
`connection_timeout` to fail fast instead:

```python
from datetime import timedelta

from duckdb_sqlalchemy import create_motherduck_engine

engine = create_motherduck_engine(
    database="md:analytics",
    connection_timeout=timedelta(seconds=30),
)
```

The timeout covers the token exchange and the initial attach. It is a soft
bound, so a connection can still succeed shortly after the deadline. When it
expires, connecting raises `sqlalchemy.exc.ProgrammingError` wrapping a DuckDB
`InvalidInputException` whose message says `Timed out connecting to
MotherDuck`. The setting needs a MotherDuck extension that supports it (the ones
for DuckDB 1.5.6 and 2.0.1 do), and older extensions ignore it. The
`MOTHERDUCK_CONNECTION_TIMEOUT` environment variable sets the same timeout
without changing the URL.

### Server-side temporary tables

`motherduck_enable_server_side_temp_tables` is a per-connection MotherDuck
setting, not a startup parameter. The dialect runs
`SET motherduck_enable_server_side_temp_tables = 'true'` on every new pooled
connection when you pass it as a URL parameter, in `connect_args["config"]`,
or to `create_motherduck_engine`:

```python
engine = create_motherduck_engine(
    database="md:analytics",
    motherduck_enable_server_side_temp_tables=True,
)
```

## Recommended defaults for apps/BI

- Use `attach_mode=single` unless you need workspace-wide attach behavior.
- Serve dashboards and other read-heavy traffic with a read scaling token and a
  stable `session_name` per end user.
- Keep writers on a read-write token, and give heavy pipelines their own
  database or service account so they do not compete for one Duckling.

## Reader pools with read scaling

A [read scaling token](https://motherduck.com/docs/key-tasks/authenticating-and-connecting-to-motherduck/read-scaling/)
connects to a pool of read-only Duckling replicas: 4 by default, configurable
up to 16. MotherDuck sends every connection with the same `session_name` to the
same replica, so the session name decides how readers spread across the pool.

Give each end user a stable session name to keep their queries on one replica
with a warm cache. `stable_session_name` hashes the user id so it does not
appear in MotherDuck logs. Cache one engine per user:

```python
import os
from functools import lru_cache

from duckdb_sqlalchemy import create_motherduck_engine, stable_session_name


@lru_cache(maxsize=1024)
def engine_for_user(user_id: str):
    return create_motherduck_engine(
        database="md:analytics",
        attach_mode="single",
        session_name=stable_session_name(user_id, salt=os.environ["SESSION_SALT"]),
        motherduck_token=os.environ["MOTHERDUCK_READ_SCALING_TOKEN"],
        pool_size=2,
        max_overflow=2,
        pool_pre_ping=True,
    )
```

A token passed to `create_motherduck_engine` goes into the DuckDB config
instead of the engine URL, and overrides `MOTHERDUCK_TOKEN` for that engine
only, so a process can hold a writer engine and reader engines side by side.

When requests are not tied to a user, one engine can spread its pooled
connections across the replicas instead. `create_engine_from_paths` opens each
new connection with the next path, so a pool as large as the replica pool
holds one connection per replica:

```python
from duckdb_sqlalchemy import create_engine_from_paths

readers = create_engine_from_paths(
    [f"md:analytics?attach_mode=single&session_name=reader-{i}" for i in range(4)],
    connect_args={"config": {"motherduck_token": os.environ["MOTHERDUCK_READ_SCALING_TOKEN"]}},
    pool_size=4,
    max_overflow=0,
    pool_pre_ping=True,
)
```

### Read your own writes

Replicas pick up new data about once a minute. When a reader has to see a
write right away, publish a snapshot from the writer after the write commits,
then refresh the database on the reader:

```python
from sqlalchemy import text

with writer.begin() as conn:
    conn.execute(text("INSERT INTO orders SELECT * FROM staging_orders"))

with writer.connect() as conn:
    conn.execute(text("CREATE SNAPSHOT OF analytics"))

with readers.connect() as conn:
    conn.execute(text("REFRESH DATABASE analytics"))
```

Run `CREATE SNAPSHOT` outside the write transaction: inside it, the
uncommitted changes of that transaction are discarded. Creating a snapshot
interrupts running queries on the database, and `REFRESH DATABASE` only works
on read scaling connections. To move a user to another replica, change their
`session_name` or dispose of their engine.

## Multiple writer processes

Processes that connect with the same read-write token share one Duckling, so
workers, orchestrator tasks and web servers can write to the same database at
the same time. DuckDB checks for conflicts when a transaction commits:

- Inserts from different processes do not conflict, and run side by side.
- When two transactions update or delete the same row, the first commit wins.
  The others raise `sqlalchemy.exc.OperationalError` wrapping a DuckDB
  `TransactionException` whose message contains "Conflict". The losing
  transaction is rolled back, and it can be retried as a whole.

```python
import random
import time

import duckdb
from sqlalchemy.exc import OperationalError


def run_with_conflict_retry(engine, work, attempts=10):
    for attempt in range(1, attempts + 1):
        try:
            with engine.begin() as conn:
                return work(conn)
        except OperationalError as exc:
            conflict = isinstance(exc.orig, duckdb.TransactionException) and (
                "conflict" in str(exc.orig).lower()
            )
            if not conflict or attempt == attempts:
                raise
            time.sleep(random.uniform(0.05, 0.2) * attempt)
```

Create the engine inside each process, and start processes with `spawn` or
`forkserver` (see [Multiprocessing](#multiprocessing-fork)). Concurrent DDL on
the same objects also conflicts, so create tables before starting the writers.
All writers share the Duckling's memory and CPU: give a heavy pipeline its own
database, or its own service account and therefore its own Duckling, rather
than adding more writer processes. The opt-in transient retry below does not
retry write conflicts, because only the application knows whether the
transaction can run again.

## Session context

A [secure view](https://motherduck.com/docs/key-tasks/sharing-data/session-context/)
can filter rows with `WHERE tenant_id = session_context('tenant')`. On a
trusted backend, derive the tenant from the authenticated user and pass it
when creating the engine. Use DuckDB 1.5.6 or newer with an up-to-date
MotherDuck extension.

```python
from sqlalchemy import text
from duckdb_sqlalchemy import create_motherduck_engine

engine = create_motherduck_engine(
    database="md:analytics",
    session_context={"tenant": "acme", "region": "eu"},
)
try:
    with engine.connect() as conn:
        assert conn.scalar(text("SELECT session_context('tenant')")) == "acme"
finally:
    engine.dispose()
```

Use a mapping of strings, a JSON object string, or dotted URL keys such as
`duckdb:///md:analytics?session_context.tenant=acme`. Use one form at a time.
Keys are case-insensitive. Connection string values cannot contain `&` or
`#`. The engine helper omits context from `engine.url`. A URL you construct
directly still contains its query parameters.

The context belongs to a DuckDB instance and stays fixed when connections
return to a pool. Keep a separate engine per context. Rotating paths in a
single pool must have the same context. A token's context overrides matching
connection keys. If end users connect directly, enforce their tenant on the
short-lived token because they control their connection parameters.

## One Duckling per tenant

For customer-facing analytics, MotherDuck recommends
[one service account per tenant](https://motherduck.com/docs/key-tasks/customer-facing-analytics/).
Each service account has its own Duckling, sized for that tenant, and its own
tokens. Keep one engine per tenant and choose it per request:

```python
@lru_cache(maxsize=256)
def engine_for_tenant(tenant: str):
    return create_motherduck_engine(
        database=f"md:{tenant}_analytics",
        attach_mode="single",
        motherduck_token=load_read_scaling_token(tenant),
        performance=True,
    )
```

`load_read_scaling_token` stands for your own secret store. Service accounts
and their tokens are created with the
[MotherDuck REST API](https://motherduck.com/docs/sql-reference/rest-api/users-create-service-account/).

## Dives

Dives are data apps stored in MotherDuck. Build the tables they read with
SQLAlchemy, and create, version and release the Dive itself with the
`md_*_dive` helpers. See [MotherDuck Dives](dives.html).

## Helpers

### MotherDuck URL builder

Use `MotherDuckURL` to validate routing/instance-cache parameters. The dialect moves them into the database string when it connects:

```python
from duckdb_sqlalchemy import MotherDuckURL

url = MotherDuckURL(
    database="md:my_db",
    attach_mode="single",
    access_mode="read_only",
    session_name="team-a",
    query={"memory_limit": "1GB"},
)
```

A token passed to `MotherDuckURL` stays in `URL.query`, so `str(url)` shows
it. `create_motherduck_engine` and `create_engine_from_paths` move tokens into
`connect_args["config"]` instead, so the engine URL and its `repr` do not
contain them. Prefer those helpers, or the `MOTHERDUCK_TOKEN` environment
variable, whenever the URL may be logged.
### Database string helpers

`append_query_to_database` adds routing params to an `md:` database string.
Keys you pass replace the same keys already in the string. Values are written
as they are, without percent-encoding, because MotherDuck reads them
literally.
`validate_motherduck_database_name` raises `ValueError` for names DuckDB cannot
route, such as names that contain a comma, and does nothing for non-MotherDuck
databases:

```python
from duckdb_sqlalchemy import (
    append_query_to_database,
    validate_motherduck_database_name,
)

append_query_to_database("md:analytics", {"attach_mode": "single"})
# 'md:analytics?attach_mode=single'

validate_motherduck_database_name("md:analytics")
```

### Performance-first engine helper

`create_motherduck_engine(..., performance=True)` applies MotherDuck-friendly pooling defaults
(`QueuePool`, `pool_pre_ping=True`, `pool_recycle=23h`). Standard `create_engine`
keyword arguments such as `pool_size`, `max_overflow`, `echo`, or `connect_args` are passed
to `create_engine`; the remaining keyword arguments become URL params. Pool sizing
arguments without an explicit `poolclass` select `QueuePool`:

```python
from duckdb_sqlalchemy import create_motherduck_engine

engine = create_motherduck_engine(
    database="md:my_db",
    attach_mode="single",
    performance=True,
)
```

### Transient retry (opt-in)

For read-only statements you can opt-in to transient retries:

```python
from sqlalchemy import text

with engine.connect() as conn:
    conn = conn.execution_options(
        duckdb_retry_on_transient=True,
        duckdb_retry_count=2,
        duckdb_retry_backoff=0.5,
    )
    conn.execute(text("select 1"))
```

An error is transient when it reports HTTP 429, 502, 503, or 504, or says the
service is temporarily unavailable or rate limited. Retries only happen for
idempotent statements, and only when no earlier statement in the current transaction would be lost: either outside a
transaction, or when the failed statement was the first one in it (the dialect
rolls back and begins again). Otherwise the original error is raised. Queries
that call `md_*` or `ducklake_*` functions, `*_execute` functions such as
`postgres_execute`, `nextval`, or `setval` are never retried, and neither are
`EXPLAIN ANALYZE` statements. Only errors raised while the statement executes are retried; an error raised later while
rows are fetched from a streaming result is not.

Calls made through the raw driver connection count as earlier transaction work
too, so the dialect will not roll them back silently to retry a later read.
Opaque SQL functions (`query`, `quack_query`, `postgres_query`, `mysql_query`,
`sqlite_query`) are excluded because bound SQL can contain side effects that
the statement text does not reveal. Arbitrary user functions or views can also
have side effects: enable retries only for workloads you know are idempotent.

### Multiple client-side instances

DuckDB caches one client instance per database string, and every connection
from that instance shares its local state. To give pooled connections separate
client instances, rotate across database strings that differ only in a
parameter such as `user`. They still run on the same Duckling. To spread
connections across read scaling replicas, vary `session_name` instead (see
[reader pools](#reader-pools-with-read-scaling)).

```python
from duckdb_sqlalchemy import create_engine_from_paths

engine = create_engine_from_paths(
    ["md:my_db?user=1", "md:my_db?user=2", "md:my_db?user=3"],
    pool_size=3,
    max_overflow=0,
)
```

Passing `pool_size` or `max_overflow` selects `QueuePool`, and each new pooled
connection rotates to the next path.
