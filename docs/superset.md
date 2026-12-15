---
layout: default
title: Connect Apache Superset 6 and 7 to DuckDB over Quack
description: Install the DuckDB dialect alongside Apache Superset, connect SQL Lab to a Quack server, select the catalog and schema, and verify chart results.
---

# Connect Apache Superset to DuckDB over Quack

Use `duckdb+quack://` when SQL Lab, dataset discovery and chart queries should
run on a remote DuckDB server. The dialect establishes a [proxied session](connection-urls.html#quack-remotes)
before the first transaction. Superset's built-in DuckDB engine spec handles
the application side. This guide concerns an analytics data source. Keep
Superset's own metadata database separate.

## Choose a compatible installation

| Superset | Python and SQLAlchemy tested | What to expect |
| --- | --- | --- |
| [6.0.0](https://github.com/apache/superset/releases/tag/6.0.0) and [6.1.0](https://github.com/apache/superset/releases/tag/6.1.0) | Python 3.11, SQLAlchemy 1.4.54 | The dialect's 1.4 compatibility layer handles query parameters, inspection and cursor metadata. Both releases accepted the connection with their default database policy. |
| [7.0.0rc3](https://github.com/apache/superset/releases/tag/7.0.0rc3) | Python 3.12, SQLAlchemy 2.0.52 | The release candidate blocks DuckDB data sources by default. The integration test checks that rejection before exercising queries in a disposable app. |

The tests use DuckDB 2.0.1 and the Quack extension. Superset 7 coverage is for
the release candidate. Confirm the policy and requirements of your exact build.

**Installation from source.** Use a checkout with the 6.x compatibility layer.
Release 2.0.1.3 still requires SQLAlchemy 2. In a clean
Python 3.11 environment, run these commands from a checkout containing the change.
The cache library pins match the tested Superset 6.1 environment.

```sh
python -m pip install . "apache-superset==6.1.0" "SQLAlchemy==1.4.54" "duckdb==2.0.1" \
  "Flask-Caching==2.3.1" "cachelib==0.13.0" "cachetools==6.2.1" rich
python -m pip check
```

Install the same dialect on the web server and any workers that run queries.
The [Superset 6 DuckDB extra](https://github.com/apache/superset/blob/6.1.0/pyproject.toml#L141)
and [7.0.0rc3 extra](https://github.com/apache/superset/blob/c872f24ad025650d9691544e43163057278c65dd/pyproject.toml#L182)
select `duckdb-engine` and pin DuckDB below 2. Use the core Superset package
with this dialect installed separately. Avoid installing both dialects because
they claim the same `duckdb://` entry point. On 6.x, keep Superset's own
pandas version and omit this package's `pandas` and `dev` extras, which require
SQLAlchemy 2.

## Connect SQL Lab

1. Ask your administrator to confirm that the deployment permits DuckDB
   data sources and that the server enforces appropriate access controls.
   A proxied connection alone does not isolate untrusted SQL. Keep database
   restrictions enabled in shared deployments.
2. In Superset's database connection dialog, choose the SQLAlchemy URI option.
   Use the form `duckdb+quack://:TOKEN@host:9494/shop`. Supply the token as
   the password, with no username. Percent-encode reserved characters in
   the password. Use TLS outside loopback and review
   [server-side parameter logging](connection-urls.html#quack-limitations-and-workarounds).
3. Test and save the connection. In SQL Lab select the listed schema, for
   example `shop.main`. The built-in engine spec shows catalog-qualified
   names. A bare `main` can fail table discovery.
4. Check the active database and schema. For the example URL, expect
   `shop` and `main`.

```sql
SELECT current_database(), current_schema()
```

To test a chart, select a table from the schema list, create a dataset and
compare a filtered aggregate with the same query in SQL Lab. Force a refresh
after changing source data to distinguish cached values from a fresh read.

## Troubleshooting

- **Connection blocked by policy.** Stop and review the deployment with the
  administrator. Enabling DuckDB access can also permit local file access.
  The test's process-local configuration is for a disposable database only.
- **Missing driver or host.** Check the installed packages in the worker's
  environment. The [Superset Quack proposal](https://github.com/apache/superset/pull/47074)
  registers its own driver and rewrites the URL. An adapter for this package
  must leave `duckdb.quack` registered by the dialect, preserve the full URL,
  omit the draft's `alias` option and avoid a second `ATTACH` or `CONNECT`.
- **No primary-key marker.** Superset can omit primary-key details from the
  metadata response even when SQLAlchemy reflects the key. Verify the table
  directly with [SQLAlchemy inspection](types-and-caveats.html#reflection).
- **Local and remote joins.** Use a regular [DuckDB engine with ATTACH](olap.html#attach-for-multi-database-analytics)
  when both data sources must be visible to one local session. An attachment
  belongs to a connection and may disappear between SQL Lab requests.

## What the tests cover

The [integration script](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/scripts/verify_superset.py)
uses a real loopback server and Superset's REST API. It checks connection
testing, password masking, a bound query, table discovery, SQL previews,
synchronous SQL Lab execution, dataset and dashboard creation, and chart
data before and after a server-side update. The
[CI matrix](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/.github/workflows/pythonapp.yaml)
builds the wheel and installs it into a separate environment for each version.
These checks do not cover browser rendering, distributed workers or your
deployment's authorization rules.
