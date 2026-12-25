---
layout: default
title: OLAP queries and bulk data workflows
description: Query Parquet and CSV with DuckDB table functions, load rows with COPY, read Arrow batches and join attached databases using SQLAlchemy.
---

# DuckDB OLAP workflows with SQLAlchemy

Use DuckDB table functions as the source of a SQLAlchemy `select()`. You can
join a CSV file to a table, filter a Parquet scan or query MotherDuck metadata.
Use the COPY helpers to move data between tables and files.

## Query files and choose a result format

- Start with [`read_parquet`](parquet.html) or [`read_csv_auto`](#explicit-csv-settings) for files.
- Use [`duckdb_arrow=True`](#arrow-results) and [`batches()`](performance.html#bounded-arrow-reads) for large result sets.
- Use [`insert_from_arrow()`](#bulk-writes) or the [COPY helpers](#copy-helpers) for typed bulk loads.
- Use [`quack_query()`](#quack-remote-queries) for one remote query, or a [Quack URL](connection-urls.html#quack-remotes) for a full remote session.
- Use [MotherDuck helpers](#motherduck-metadata) for account metadata and [Dives](#motherduck-dives-as-code) for data apps.

```python
from sqlalchemy import select
from duckdb_sqlalchemy import read_parquet, read_csv_auto

parquet = read_parquet("data/events.parquet", columns=["event_id", "ts"])
stmt = select(parquet.c.event_id, parquet.c.ts)

csv = read_csv_auto("data/events.csv", columns=["event_id", "ts"])
stmt = select(csv.c.event_id, csv.c.ts)
```

`columns` tells SQLAlchemy which names exist, so `parquet.c.event_id` works.
Without it, select everything with
`select(text("*")).select_from(read_parquet("data/events.parquet"))`.

## Explicit CSV settings

Use `read_csv` when you need to control parsing options:

```python
from duckdb_sqlalchemy import read_csv

csv = read_csv(
    "data/events.csv",
    columns=["event_id", "ts"],
    header=True,
    delim="|",
)
stmt = select(csv.c.event_id, csv.c.ts)
```

Pass `columns` as a mapping to set DuckDB column types instead of letting
DuckDB detect them. The mapping is sent as DuckDB's `columns` parameter, and its
keys also name the SQLAlchemy columns. The values are DuckDB type names, not
SQLAlchemy types. This works with `read_csv` and `read_csv_auto`:

```python
csv = read_csv(
    "data/events.csv",
    columns={"event_id": "BIGINT", "ts": "TIMESTAMP"},
    header=True,
)
stmt = select(csv.c.event_id, csv.c.ts)
```

To keep the result as a table or view, write the values into the SQL, because
DuckDB's `CREATE` statements take no parameters:

```python
query = stmt.compile(engine, compile_kwargs={"literal_binds": True})
with engine.begin() as conn:
    conn.exec_driver_sql(f"CREATE VIEW events AS {query}")
```

SQLAlchemy 2.1 does the same with `CreateView(stmt, "events")` and
`stmt.into("events")`.

## Other table functions

Use `table_function` for any DuckDB table function that does not have a helper:

```python
from duckdb_sqlalchemy import table_function

parquet = table_function(
    "read_parquet",
    "data/partitioned/events/*.parquet",
    columns=["event_id", "ts"],
    hive_partitioning=True,
)
stmt = select(parquet.c.event_id, parquet.c.ts)
```

Pass the function name positionally when the SQL function takes a `name`
argument. For example, `table_function("md_create_flight", name="daily",
source_code="print(1)", columns=["flight_id"])` binds `daily` as a value.
The existing `table_function(name="md_list_flights", columns=["flight_id"])`
form still works when there is no SQL argument named `name`.

## Storage metadata

Use `pragma_storage_info` to inspect DuckDB table storage through SQLAlchemy:

```python
from sqlalchemy import select
from duckdb_sqlalchemy import pragma_storage_info

storage = pragma_storage_info("events")
stmt = select(storage.c.column_name, storage.c.segment_type, storage.c.compression)
```

The helper names DuckDB's released columns by default: on DuckDB 2.0 and newer,
`segment_info` is omitted unless `include_segment_info=True` is passed. DuckDB
1.5.x releases reject `include_segment_info=True` with "Invalid named parameter".

## Quack remote queries

Keep a `duckdb://` engine for non-proxied queries. Use
[`ATTACH`](#attach-for-multi-database-analytics) to join remote and local tables.
For a proxied session that runs transactions and schema inspection on the
server, use [`duckdb+quack://`](connection-urls.html#quack-remotes) on DuckDB 2.0 or newer.

DuckDB 1.5.3 ships Quack as a core extension. Use `quack_query` for stateless
remote queries and name the returned columns for SQLAlchemy:

```python
from sqlalchemy import select
from duckdb_sqlalchemy import quack_query

remote = quack_query(
    "quack:localhost",
    "SELECT 42 AS answer",
    columns=["answer"],
    token="MY_QUACK_TOKEN_01234567890ABCDEF",
)
stmt = select(remote.c.answer)
```

## MotherDuck metadata

MotherDuck exposes table functions for account and Dive metadata. The helpers
name the released columns so they are available through SQLAlchemy:

```python
from sqlalchemy import select
from duckdb_sqlalchemy import md_access_tokens, md_list_dives, md_user_info

user_info = md_user_info()
user_stmt = select(
    user_info.c.user_id,
    user_info.c.username,
    user_info.c.org_id,
    user_info.c.org_name,
    user_info.c.org_type,
)

dives = md_list_dives()
dives_stmt = select(
    dives.c.id,
    dives.c.title,
    dives.c.status,
    dives.c.status_applies_to_version,
    dives.c.required_resources,
)

tokens = md_access_tokens()
tokens_stmt = select(tokens.c.token_name, tokens.c.token_type, tokens.c.expire_at)
```

`md_user_info().c.region` is available with DuckDB 1.5.3 and newer. Older
MotherDuck clients expose the other five columns.

## MotherDuck Guides

MotherDuck [Guides](https://motherduck.com/docs/sql-reference/motherduck-sql-reference/guides/)
are markdown documents that capture data context for agents. The Guide helpers
name each table function's released columns and bind named arguments through
SQLAlchemy:

```python
from sqlalchemy import select
from duckdb_sqlalchemy import md_create_guide, md_get_guide, md_list_guides

guides = md_list_guides(topic="revenue", limit=10)
list_stmt = select(guides.c.id, guides.c.title, guides.c.access, guides.c.current_version)

guide = md_get_guide(id="00000000-0000-0000-0000-000000000000")
read_stmt = select(guide.c.title, guide.c.content)

created = md_create_guide(title="Metric definitions", content="# Revenue\n...")
create_stmt = select(created.c.id, created.c.current_version)
```

The same module exposes `md_update_guide`, `md_update_guide_metadata`,
`md_set_guide_access`, `md_list_guide_versions`, and `md_delete_guide`.
For individual user and role permissions, run MotherDuck's
`GRANT READ ON GUIDE`, `REVOKE READ ON GUIDE` and `SHOW GRANTS ON GUIDE`
statements with `conn.exec_driver_sql()`. The `access` column gives the
Guide's access setting.

Guide functions require a MotherDuck client version that exposes them; they are
available with DuckDB 1.5.5.

## MotherDuck AI classification

The [`prompt_jev`](https://motherduck.com/docs/sql-reference/motherduck-sql-reference/ai-functions/prompt-jev/)
helper supports the function's positional input and instructions plus named
`choice`, `score`, `noul`, `multiple_choice`, `questions`, `box`,
`batch_size` and `model` arguments:

```python
from sqlalchemy import select
from duckdb_sqlalchemy import prompt_jev

stmt = select(
    prompt_jev(
        "I was charged twice",
        "Which team should handle this?",
        choice=["billing", "technical", "sales"],
    ).label("routing")
)
```

`multiple_choice` returns every criterion that applies instead of a single
choice. The input can also be a list of images, each a dict with `name`,
`image` (bytes) and an optional `format`. `box` locates an object in an image
and returns its bounding box:

```python
with open("receipt.png", "rb") as file:
    images = [{"name": "receipt.png", "image": file.read()}]

stmt = select(prompt_jev(images, box="the total amount").label("total"))
```

`batch_size` is not supported with image input. The other arguments are
combined as the function reference describes, so `box` cannot be used with
instructions or criteria. `multiple_choice`, `box` and image input need the
MotherDuck extension for DuckDB 1.5.6. Older clients reject them when the
statement binds.

Pass `model="jev-1.16.0"` to pin a Jev version. The default is `jev-latest`.

MotherDuck currently limits `prompt_jev` to the regions listed in its function
reference. The classification runs remotely and may incur usage charges.

## MotherDuck Dives as code

Helpers such as `md_create_dive`, `md_update_dive_content` and
`md_update_dive_status` create, version and release Dives from SQLAlchemy. See
the [MotherDuck Dives guide](dives.html) for a deploy workflow, embedding and the
full helper reference.

## MotherDuck Flights

MotherDuck also exposes preview table functions for Flight metadata. The
read-only helpers are useful for listing Flights, runs, logs, and versions:

```python
from sqlalchemy import select
from duckdb_sqlalchemy import (
    md_get_flight_logs,
    md_get_flight_run,
    md_list_flight_runs,
    md_list_flight_versions,
    md_list_flights,
)

flights = md_list_flights(limit=10)
flights_stmt = select(flights.c.flight_id, flights.c.flight_name, flights.c.status)

runs = md_list_flight_runs(
    flight_id="00000000-0000-0000-0000-000000000000",
    limit=10,
)
runs_stmt = select(runs.c.run_number, runs.c.status, runs.c.config, runs.c.started_at)

run = md_get_flight_run(
    flight_id="00000000-0000-0000-0000-000000000000",
    run_number=1,
)
run_stmt = select(run.c.run_number, run.c.status, run.c.config, run.c.started_at)

logs = md_get_flight_logs(
    flight_id="00000000-0000-0000-0000-000000000000",
    run_number=1,
)
logs_stmt = select(logs.c.line_number, logs.c.reported_at, logs.c.line)

versions = md_list_flight_versions(
    flight_id="00000000-0000-0000-0000-000000000000"
)
versions_stmt = select(
    versions.c.flight_version,
    versions.c.created_at,
    versions.c.max_runtime_sec,
)
```

To fetch one Flight or one version, use `md_get_flight` and
`md_get_flight_version`:

```python
from duckdb_sqlalchemy import md_get_flight, md_get_flight_version

flight = md_get_flight(flight_id="00000000-0000-0000-0000-000000000000")
flight_stmt = select(flight.c.flight_name, flight.c.schedule_cron, flight.c.status)

version = md_get_flight_version(
    flight_id="00000000-0000-0000-0000-000000000000",
    version_number=1,
)
version_stmt = select(
    version.c.flight_version,
    version.c.source_code,
    version.c.requirements_txt,
)
```

`md_list_flight_versions` does not return `source_code` or
`requirements_txt` on DuckDB 1.5.5 and newer. Read them with
`md_get_flight_version`.

### Flights from GitHub

Use an updated MotherDuck extension for DuckDB 2.0.1 and a MotherDuck
connection. First check which repositories the organization's GitHub App
can read. Each entry in `repositories` has a `repo_full_name` and a
`default_branch`.

```python
from sqlalchemy import select
from duckdb_sqlalchemy import (
    md_create_flight_from_github,
    md_list_github_installations,
    md_update_flight_from_github,
)

apps = md_list_github_installations()
apps_stmt = select(apps.c.account_login, apps.c.status, apps.c.repositories)

# Executing either of these statements writes to MotherDuck and can post
# a GitHub check. Replace the example repository and Flight ID first.
create = md_create_flight_from_github(
    github="example/pipelines@main:flights/daily",
    name="daily_load",
    include_config=False,
    include_schedule=False,
)
create_stmt = select(create.c.flight_id, create.c.github, create.c.check_run_url)

refresh = md_update_flight_from_github(
    flight_id="00000000-0000-0000-0000-000000000000",
)
refresh_stmt = select(refresh.c.current_version, refresh.c.check_run_url)
```

The source format is `owner/repo[@ref][:path]`. Omit the ref to use the
default branch. Config and schedule imports each default to off. On update,
omit `github` to reuse the most recent GitHub source for that Flight, or
pass another source to change it. An unchanged refresh can return the same
version and a null `check_run_url`.

To find the commit behind a version, pass `include_origin=True` to
`md_list_flight_versions` or `md_get_flight_version`. This adds `origin` to
the default result columns. An explicit `columns=` list takes precedence.
Versions created without GitHub have a null origin.

```python
from sqlalchemy import select
from duckdb_sqlalchemy import md_list_flight_versions

versions = md_list_flight_versions(
    flight_id="00000000-0000-0000-0000-000000000000",
    include_origin=True,
)
stmt = select(versions.c.flight_version, versions.c.origin)
with engine.connect() as conn:
    for version, origin in conn.execute(stmt):
        if origin and origin["github"]:
            print(version, origin["github"]["commit_sha"])
```

### Keep a Flight in sync with GitHub

`md_link_flight_to_github` links a Flight to a folder on a branch or tag. It
syncs the Flight right away and again after every push. Like the functions
above, it needs DuckDB 2.0.1 with an updated MotherDuck extension. Only the
Flight's owner can link it.

```python
from sqlalchemy import select
from duckdb_sqlalchemy import (
    md_link_flight_to_github,
    md_list_flights,
    md_pause_flight_github_link,
    md_resume_flight_github_link,
    md_unlink_flight_from_github,
)

flight_id = "00000000-0000-0000-0000-000000000000"

# Each of these statements changes the Flight when it runs.
link = md_link_flight_to_github(
    flight_id=flight_id,
    github="example/pipelines@main:flights/daily",
    include_config=True,
)
link_stmt = select(link.c.current_version, link.c.github_link)
pause_stmt = select(md_pause_flight_github_link(flight_id=flight_id))
resume_stmt = select(md_resume_flight_github_link(flight_id=flight_id))
unlink_stmt = select(md_unlink_flight_from_github(flight_id=flight_id))

# Read the state of every link.
flights = md_list_flights(include_github_link=True)
links_stmt = select(flights.c.flight_name, flights.c.github_link).where(
    flights.c.github_link.is_not(None)
)
```

While a link is active, MotherDuck rejects `md_update_flight` for the fields
that the link syncs. Pause the link to edit them. Resuming replaces those
edits with the folder's content. To sync a linked Flight now, call
`md_update_flight_from_github` with only `flight_id`.

`github_link` is a dictionary with `repo_full_name`, `ref`, `path`,
`include_config`, `include_schedule`, `state`, `last_synced_sha` and `error`,
or `None` for a Flight that is not linked. `md_list_flights` and
`md_get_flight` return it with `include_github_link=True`, because earlier
extensions for DuckDB 2.0.1 do not have the column.

### Who can run a Flight

`md_list_flight_grantees` returns `grantee_name`, `grantee_type` (`user`,
`role` or `organization`) and `privilege`. Pass the ID as a string or a
`uuid.UUID`. `md_list_dive_grantees` and `md_list_guide_grantees` do the same
for people who can open a Dive or a Guide.

```python
from sqlalchemy import select
from duckdb_sqlalchemy import md_list_flight_grantees

grantees = md_list_flight_grantees("00000000-0000-0000-0000-000000000000")
stmt = select(grantees.c.grantee_name, grantees.c.grantee_type)
```

### Flight usage

`md_flight_usage()` returns one row per run, with the same columns as
`md_information_schema.flight_usage`. It needs an updated MotherDuck
extension for DuckDB 2.0.1 and query history permission. Filter with
`where()` and group by `flight_id` to keep different Flights with the
same name separate.

```python
from sqlalchemy import func, select
from duckdb_sqlalchemy import md_flight_usage

usage = md_flight_usage()
scheduled_hours = (
    select(usage.c.flight_id, func.sum(usage.c.flight_hours).label("hours"))
    .where(usage.c.trigger_type == "scheduled")
    .group_by(usage.c.flight_id)
)
```

Use `run_id` to join a usage row to `md_list_flight_runs()`. The usage
row also includes `start_time`, `end_time`, `user_id`, `user_name`,
`flight_name`, `flight_size` and `trigger_type`.

### Columns by DuckDB version

The MotherDuck extension for each DuckDB release returns a slightly different
set of columns, and selecting a column that the installed extension does not
return fails with a binder error. The `md_*` helpers therefore name the
columns that the extension for your installed DuckDB version returns:

| Column | Helpers | DuckDB version |
| --- | --- | --- |
| `required_resources` | `md_list_dives` | 1.5.2+ |
| `status`, `status_changed_at`, `status_set_by`, `status_applies_to_version` | Dive summary and detail helpers | 1.5.4+ |
| `max_runtime_sec` | Flight version helpers | 1.5.4+ |
| `owner_name` | `md_list_flights`, `md_get_flight`, `md_create_flight`, `md_update_flight` | 1.5.5+ |
| `line_number`, `reported_at`, `line` | `md_get_flight_logs` (a single `logs` column before 1.5.5) | 1.5.5+ |
| `instance_type` | `md_list_flight_versions`, `md_get_flight_version` | 1.5.6+ |
| `started_by_id`, `started_by_name` | `md_list_flight_runs`, `md_get_flight_run`, `md_run_flight` | 2.0.1+ |
| `metadata` | `md_get_flight_version` | 2.0.1+ |
| `github_link` (opt in with `include_github_link=True`) | `md_list_flights`, `md_get_flight` | Updated 2.0.1 extension |
| `origin` (opt in with `include_origin=True`) | `md_list_flight_versions`, `md_get_flight_version` | Updated 2.0.1 extension |

Updated MotherDuck extensions for DuckDB 1.5.6 can also return run authors
and version metadata. The 1.5.6 defaults stay compatible with earlier builds.
To request those fields on an updated client, pass the desired names, for
example `md_list_flight_runs(flight_id=flight_id, columns=["run_id", "started_by_name"])`.

Pass `columns=` to name the columns yourself, for example when you run a newer
MotherDuck extension than your DuckDB version implies.

Mutating Flight functions are available as helpers too:
`md_create_flight`, `md_update_flight`, `md_delete_flight`, `md_run_flight`,
and `md_cancel_flight_run`. They only execute when the SQLAlchemy statement is
run. On DuckDB 1.5.6, `md_create_flight` and `md_update_flight` accept
`instance_type` (for example `instance_type="F16"`) to size the Flight runner.
MotherDuck validates the value and your plan. On DuckDB 2.0.1,
`md_create_flight` and `md_update_flight` also accept a `metadata` map, such as
`metadata={"chart": "flowchart LR\n  extract --> load"}` for the Flight's
Mermaid chart, and `md_get_flight_version` returns it in the `metadata` column.
Metadata keys and values follow the same rules as config maps. `md_run_flight` accepts a `config` map to override a Flight's config for
that run only; run result helpers expose the effective `config` column. Config
map keys must be strings, non-empty, and cannot contain `=` or NUL bytes.
Config values must be strings or `None`, and cannot contain NUL bytes.

The older noun-style `md_flights`, `md_flight_runs`, `md_flight_logs`, and
`md_flight_versions` helpers remain as deprecated compatibility aliases for the
verb-style functions above. The `md_*job*` helper names also remain as
deprecated compatibility aliases while preserving legacy `job_*` column access
where possible. The deprecated `md_flight_logs` and `md_job_run_logs` helpers
also preserve their historical `logs` column, which is the current
line-by-line `line` result on DuckDB 1.5.5 and newer.

## Arrow results

For large reads, you can request Arrow tables or bounded RecordBatch streams directly:

```python
from pyarrow import Table as ArrowTable
from sqlalchemy import select

with engine.connect().execution_options(duckdb_arrow=True) as conn:
    with conn.execute(select(parquet.c.event_id, parquet.c.ts)) as result:
        table = result.arrow  # or result.all()
        assert isinstance(table, ArrowTable)

    with conn.execute(select(parquet.c.event_id, parquet.c.ts)) as result:
        with result.batches(batch_size=65536) as reader:
            for batch in reader:
                ...
```

Notes:

- Choose row fetches or Arrow before consuming the cursor. Arrow reads also
  work with `stream_results` or `yield_per` set on the engine. Pass the size
  to `result.batches()` to control Arrow batch size.
- Requires `pyarrow` in your environment.
- See [Bounded Arrow reads](performance.html#bounded-arrow-reads) and
  [Arrow results on DuckDB 2.0](performance.html#arrow-results-on-duckdb-20) for
  streaming ownership and DuckDB 2.0 relation behavior.

## Streaming reads

For large result sets, combine `stream_results` with a larger `arraysize`:

```python
with engine.connect().execution_options(stream_results=True, duckdb_arraysize=10_000) as conn:
    result = conn.execute(select(parquet.c.event_id, parquet.c.ts))
    for row in result:
        ...
```

`duckdb_arraysize` maps to the DBAPI cursor arraysize that `fetchmany()` uses.

## Bulk writes

For large `INSERT` executemany workloads, the dialect can register a pandas/Arrow
object and run `INSERT INTO ... SELECT ...` internally. Batches of 1,000 rows
or more use it by default. Change the threshold with `duckdb_copy_threshold`,
or set it to 0 to disable the fast path:

```python
rows = [{"event_id": 1, "ts": "2024-01-01"}, {"event_id": 2, "ts": "2024-01-02"}]
with engine.begin() as conn:
    conn = conn.execution_options(duckdb_copy_threshold=5000)
    conn.execute(events.insert(), rows)
```

The fast path applies with default engine settings to plain INSERTs without
SQL defaults or explicit VALUES. It registers an Arrow table when `pyarrow` is
installed, otherwise a pandas DataFrame (integer columns with NULLs use nullable
`Int64`). If neither is available, the dialect falls back to regular
`executemany`. The bulk-register path is skipped when `RETURNING` or
`ON CONFLICT` is in use.

SQL-side bind expressions and MAP/list-of-MAP columns also retain ordinary
execution so the batch size cannot change their values or conversion behavior.

On SQLAlchemy 2.x you can also tune multi-row INSERT batching with
`insertmanyvalues_page_size` (defaults to 1000). The older
`duckdb_insertmanyvalues_page_size` alias still works but is deprecated.

## COPY helpers

Use COPY to load files directly into DuckDB without row-wise inserts:

```python
from duckdb_sqlalchemy import copy_from_parquet, copy_from_csv

with engine.begin() as conn:
    copy_from_parquet(conn, "events", "data/events.parquet")
    copy_from_csv(conn, "events", "data/events.csv", header=True)
```

For safety, string table names and COPY option keys must be identifiers.
Dotted paths like `schema.events` are supported, but SQL fragments are
rejected. Column names are quoted on a SQLAlchemy connection, so names such as
`"event type"` work.

If you need quoted or mixed-case table names, pass a SQLAlchemy `Table` object
instead of a plain string so SQLAlchemy handles quoting.

For row iterables, you can stream to a temporary CSV in chunks:

```python
from duckdb_sqlalchemy import copy_from_rows

rows = ({"id": i, "name": f"user-{i}"} for i in range(1_000_000))
with engine.begin() as conn:
    copy_from_rows(conn, "users", rows, columns=["id", "name"], chunk_size=100_000)
```

`copy_from_rows` writes plain scalar values. It raises `TypeError` for
bytes, lists, tuples, dicts and `timedelta` values, because CSV cannot
represent them faithfully. Use `insert_from_arrow`, `copy_from_parquet` or a
regular INSERT for BLOB, LIST, STRUCT, MAP and INTERVAL columns.

Keep the same row format throughout the iterable. Use mappings with string
column names or positional rows such as `[(1,), (2,)]`. A bare string, bytes
object or `None` is invalid as a row. A `TypeError` identifies the zero-based
row index when a row has the wrong format.

Each positional row must have at least one value. By default, use a
consistent number of values across chunks, matching `columns` if supplied.
Explicit DuckDB options such as `null_padding=True` still control how
short rows load. For mappings, pass `columns` if the first row is empty.
For header mode, use a non-empty column list or a non-empty first mapping.

The helper preserves a leading U+FEFF character in the first field of each
chunk. When clocks go back, it matches timestamps to writable columns,
skipping generated columns. With a raw DuckDB connection, pass `columns`
explicitly for tables with generated columns and ambiguous local times.

`header="false"` and `header=False` both omit the header. With a custom
escape character the writer quotes every field. If `allow_quoted_nulls=False`,
quoted text matching `nullstr` stays text and Python `None` still loads as SQL
NULL.

Missing mapping keys become NULL by default, preserving sparse-row behavior.
Use `strict=True` to require every selected key in every mapping row. A missing
key raises `ValueError` identifying the zero-based row index and column name.
Explicit `None` is still valid. Earlier chunks belong to the caller's transaction,
so roll back the transaction if a later row fails validation. Temporary CSV files
are closed and removed on success or failure, including header/flush failures.

## Export a query to Parquet

Use `copy_to_parquet` to export a SQLAlchemy `select()` directly through
DuckDB, without fetching the query's rows into Python:

```python
from pathlib import Path
from sqlalchemy import bindparam, select
from duckdb_sqlalchemy import copy_to_parquet

query = select(events.c.event_id, events.c.ts).where(
    events.c.event_id.in_(bindparam("event_ids", expanding=True))
)
with engine.connect() as conn:
    result = copy_to_parquet(
        conn,
        query,
        Path("selected-events.parquet"),
        parameters={"event_ids": [1, 2]},
        compression="zstd",
    )
    exported_rows = result.scalar_one()
```

The helper accepts SQLAlchemy `Select` and compound selects such as
`union_all()`. Pass one parameter mapping through `parameters`; normal typed
bind processing and expanding `IN` parameters are preserved. A `Table` or a
table name such as `"analytics.events"` exports the whole table. Raw SQL
strings, `text()` statements, and inserts/updates/deletes are not accepted. SQLAlchemy
expressions remain trusted application code.

COPY options such as `compression` are passed as keyword arguments. The format
is always Parquet and cannot be overridden. Paths may be strings or `Path`
objects and are escaped as SQL literals for compatibility with older DuckDB
versions. The helper is tested across the supported DuckDB 1.3–2.0 and
SQLAlchemy 2.0–2.1 matrix; older DuckDB versions are not verified for this workflow.

File writes follow DuckDB COPY semantics: a single-file export replaces an
existing destination, and rolling back the SQL transaction does not undo the
file write. Use a distinct destination when retaining a previous export
matters. Multi-file options such as `partition_by` have their own DuckDB
append/overwrite behavior. The destination must be accessible to the executing
DuckDB instance; remote storage needs the relevant filesystem configuration.
This example is verified with local DuckDB, not MotherDuck remote storage.

## Export a partitioned snapshot

Use the existing COPY options to split a filtered query into a Hive partitioned
Parquet dataset. The destination is a directory; partition columns must appear
in the query's output:

```python
from pathlib import Path
from sqlalchemy import bindparam, select
from duckdb_sqlalchemy import copy_to_parquet, read_parquet

# Choose a new directory for each snapshot.
destination = Path("snapshots/events-2026-09-21")
destination.parent.mkdir(parents=True, exist_ok=True)
query = select(events.c.event_id, events.c.region).where(
    events.c.event_id >= bindparam("minimum_id")
)
with engine.connect() as conn:
    count = copy_to_parquet(
        conn,
        query,
        destination,
        parameters={"minimum_id": 100},
        partition_by=["region"],
        compression="zstd",
    ).scalar_one()
    rows = []
    if count:
        snapshot = read_parquet(
            str(destination / "**" / "*.parquet"),
            columns=["event_id", "region"],
            hive_partitioning=True,
        )
        rows = conn.execute(select(snapshot.c.event_id, snapshot.c.region)).all()
```

Files live under directories such as `region=eu/`. Hive partitioning restores
the partition columns from those paths when scanning. An empty selection writes
no Parquet files, so check the COPY count before scanning the glob.

Run the self-contained [partitioned Parquet example](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/examples/partitioned_parquet.py)
with `uv run python examples/partitioned_parquet.py` from the repository. It
creates temporary sample data, exports a bound query, and verifies the recovered
rows and partition directories. This local workflow is verified across the
supported DuckDB 1.3–2.0 and SQLAlchemy 2.0–2.1 matrix.

By default, a second export to a nonempty destination fails. Prefer a distinct
directory per snapshot. `append=True` adds files; it does not update or
deduplicate rows, so repeating a batch can duplicate data. File writes survive
transaction rollback and are not an atomic dataset publication mechanism.
See DuckDB's [partitioned write documentation](https://duckdb.org/docs/current/data/partitioning/partitioned_writes.html)
for overwrite and append options. Remote storage is not tested by this recipe.

### Preserve string partition keys

Hive readers infer partition types from directory names. A string key such as
`"123"` or `"2026-09-23"` can return as an integer or date. Set `hive_types` when
reading a snapshot to preserve those identifiers as strings:

```python
snapshot = read_parquet(
    "snapshots/events/**/*.parquet",
    columns=["id", "region"],
    hive_partitioning=True,
    hive_types={"region": "VARCHAR"},
)
rows = conn.execute(select(snapshot.c.id, snapshot.c.region)).all()
```

`columns` names the SQLAlchemy columns. It does not set the types DuckDB infers.
Use DuckDB type names in `hive_types`. See
[Hive partition types](https://duckdb.org/docs/current/data/partitioning/hive_partitioning.html#hive-types).

### Join a snapshot to a live table

A Parquet scan is a SQLAlchemy `FROM` element, so a saved event snapshot can
still be filtered and joined to a current local table. Include the join key in
the exported query:

```python
from sqlalchemy import bindparam, or_, select

snapshot = read_parquet(
    "snapshots/events/**/*.parquet",
    columns=["id", "account_id", "region"],
    hive_partitioning=True,
    hive_types={"region": "VARCHAR"},
)
report = (
    select(snapshot.c.id, snapshot.c.region, accounts.c.tier)
    .join(accounts, snapshot.c.account_id == accounts.c.id)
    .where(snapshot.c.id >= bindparam("minimum_id"))
    .where(or_(snapshot.c.region == bindparam("region"), snapshot.c.region.is_(None)))
)
rows = conn.execute(report, {"minimum_id": 1, "region": "123"}).all()
```

Here `accounts` is a SQLAlchemy table in the same DuckDB connection. The
partition key `"123"` stays a string because of `hive_types`. A NULL region
reads back as `None`; DuckDB 1.3 writes its directory as `region=NULL`, while
newer versions use `region=__HIVE_DEFAULT_PARTITION__`. The account columns
reflect the live table at query time. See the
[runnable snapshot join example](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/examples/snapshot_live_join.py),
which also updates an account after export and verifies the joined result.

## ATTACH for multi-database analytics

DuckDB can query across multiple databases in a single session:

```python
from sqlalchemy import create_engine, text

conn = create_engine("duckdb:///local.duckdb").connect()
conn.execute(text("ATTACH 'analytics.duckdb' AS analytics"))
rows = conn.execute(text("SELECT * FROM analytics.events LIMIT 10")).fetchall()
```

Quack remotes can be attached the same way when a Quack server is available:

```python
conn.execute(
    text(
        "ATTACH 'quack:localhost' AS remote_db "
        "(TOKEN 'MY_QUACK_TOKEN_01234567890ABCDEF')"
    )
)
rows = conn.execute(text("SELECT * FROM remote_db.events LIMIT 10")).fetchall()
```
