---
layout: default
title: Migrate from duckdb-engine to duckdb-sqlalchemy
description: Switch Python packages without changing the DuckDB file, verify the SQLAlchemy driver, update imports and check reflection, sequences and migrations.
---

# Migrate from duckdb-engine to duckdb-sqlalchemy

Keep your local `duckdb:///file.duckdb` URL. Replace the installed dialect and
update direct imports. Both distributions register `duckdb://`, so build a fresh
environment for the trial and keep the original lockfile for rollback. There is
no file conversion step.

[Compare the two packages](overview.html) before changing an application that
depends on a particular version of `duckdb-engine`.

## Package and import rename

| What changes | Before | After |
| --- | --- | --- |
| Distribution | `duckdb-engine` | `duckdb-sqlalchemy` |
| Python module | `duckdb_engine` | `duckdb_sqlalchemy` |
| Local URL | `duckdb:///shop.duckdb` | `duckdb:///shop.duckdb` |
| SQLAlchemy | Check your installed version | 2.0 or 2.1 |

Replace the dependency in your project and regenerate the lockfile. If a
dependency still pulls in `duckdb-engine`, check its requirements before
continuing. For an existing disposable test environment, run the following.

```sh
python -m pip uninstall duckdb-engine
python -m pip install duckdb-sqlalchemy
python -m pip check
```

If your code imports only `sqlalchemy.create_engine`, there's no dialect import to
change. Replace explicit imports such as `from duckdb_engine import Dialect` with
`from duckdb_sqlalchemy import Dialect`. Check other imported names individually.
For [MotherDuck](motherduck.html), install `"duckdb-sqlalchemy[motherduck]"`.

## Verify the active driver

Restart Python or your notebook kernel. Run this in the environment your
application actually uses.

```python
from sqlalchemy import create_engine, text

engine = create_engine("duckdb:///:memory:")
assert engine.dialect.driver == "duckdb_sqlalchemy"
with engine.connect() as conn:
    assert conn.execute(text("SELECT 42")).scalar_one() == 42
```

If you need to disambiguate registrations while diagnosing a conflict,
`duckdb+duckdb_sqlalchemy:///:memory:` explicitly selects this dialect.

## Check behavior before switching

1. **Use a copy of the database.** Keep the DuckDB client version fixed where
   compatible to isolate the dialect change. Check [URL syntax](connection-urls.html).
   A host or credentials in a standard `duckdb://` URL now raise `ArgumentError`.
2. **Compare reflected tables.** Listing tables without a schema returns only the
   current database and schema. Explicitly pass `schema="catalog.schema"` for
   attached databases. Single-table lookup follows DuckDB's name resolution,
   including temporary objects and the search path. [Reflection rules](types-and-caveats.html#reflection)
3. **Review generated DDL.** Existing explicit sequences can stay. Check
   [generated primary keys](orm.html) on newly created tables and review Alembic
   autogeneration before applying it. A custom [Alembic implementation](alembic.html)
   takes precedence over the built-in one.
4. **Compare results and failure paths.** Check decimals, large integers, NULL
   versus NaN, timestamps, nested values, transaction rollback and peak memory
   with representative data. Look for code that assumes [savepoints or row locks](types-and-caveats.html#unsupported-statements).

## Roll back

Switch back to the original environment and lockfile. If you also changed the
DuckDB version or applied DDL, use the pre-migration database copy to reproduce
the baseline. Reinstalling a package cannot reverse writes or migrations.

Review [behavior changes by release](breaking-changes.html) before rolling out.
