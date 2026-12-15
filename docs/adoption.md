---
layout: default
title: Compatibility and testing for the DuckDB SQLAlchemy dialect
description: Check the Python, SQLAlchemy and DuckDB version matrix, optional dependencies, installed distribution tests and live MotherDuck integration coverage.
---

# Compatibility and testing

Use the [package metadata](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/pyproject.toml)
to resolve dependencies and the [CI runs](https://github.com/leonardovida/duckdb-sqlalchemy/actions/workflows/pythonapp.yaml)
to check a specific change. The local dialect and remote services have different
client requirements.

## Supported combinations

| Component | Choose |
| --- | --- |
| Python | 3.10 through 3.15 |
| SQLAlchemy | 2.0 or 2.1. Python 3.14+ needs at least 2.0.45. SQLAlchemy 2.1 needs Python 3.11+. |
| [Apache Superset](superset.html) | Superset 6.0.0 and 6.1.0 use SQLAlchemy 1.4.54 on Python 3.11 in CI. The compatibility layer also runs on Python 3.12. Superset 7.0.0rc3 uses SQLAlchemy 2.0.52 and needs a deployment policy that permits DuckDB. |
| Local DuckDB | 1.3.0 through 2.0.x. Use 1.x on Python 3.10 and 2.x on Python 3.15. |
| Proxied Quack sessions | Python 3.11+, DuckDB 2.0+ and [the Quack extension](connection-urls.html#quack-remotes) |
| MotherDuck | Install `"duckdb-sqlalchemy[motherduck]"` for the [compatible client range](motherduck.html#duckdb-versions). |
| Optional integrations | `[arrow]` installs PyArrow 22+. `[pandas]` installs pandas 2.2+. Check [pandas 3 requirements](pandas-jupyter.html). |

## What CI checks

The [Python workflow](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/.github/workflows/pythonapp.yaml)
covers the minimum dependency set, DuckDB 1.x and 2.x, SQLAlchemy 2.0 and 2.1,
the upstream dialect suite, Windows and macOS jobs, Quack and installed wheels
and source distributions. It checks optional packages independently. Prerelease
jobs are informational. The full local [nox matrix](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/noxfile.py)
is larger than the hosted matrix.

## Check an integration

Run this in a fresh environment with the dialect installed. It exercises a
real transaction and confirms that the intended driver loaded.

```python
from sqlalchemy import create_engine, text

engine = create_engine("duckdb:///:memory:")
assert engine.dialect.driver == "duckdb_sqlalchemy"
with engine.begin() as conn:
    conn.execute(text("CREATE TABLE probe AS SELECT 42 AS answer"))
with engine.connect() as conn:
    assert conn.scalar(text("SELECT answer FROM probe")) == 42
```

When integrating a downstream tool, record the installed versions and verify
its own connection, DDL, reflection and result handling. Include the
[driver migration and rollback steps](migration-from-duckdb-engine.html) and
[reproducible benchmarks](performance.html#reproduce-timings-and-memory) if
performance matters. This independent project does not imply endorsement by
DuckDB, MotherDuck or a downstream tool.

## Real MotherDuck validation

The [MotherDuck workflow](https://github.com/leonardovida/duckdb-sqlalchemy/actions/workflows/motherduck.yml)
runs weekly and on request. Missing credentials fail the job. See the run for
the actual client versions and results. The service tests cover connection,
query execution, reflection, batch Arrow reads and pooled reuse. The separate
[example scripts](https://github.com/leonardovida/duckdb-sqlalchemy/tree/main/examples)
create and remove temporary databases and can incur usage charges.

To run just the integration tests from a development checkout, supply
`MOTHERDUCK_TOKEN` through your environment. Use `MOTHERDUCK_TEST_DATABASE` to
select an existing accessible database if needed.

```sh
pytest -q duckdb_sqlalchemy/tests/test_integration.py -k motherduck --remote-data -rs
```
