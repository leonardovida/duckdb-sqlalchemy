---
layout: default
title: Pandas and Jupyter with DuckDB
description: Register a pandas DataFrame, use read_sql_query and to_sql, or run DuckDB queries in a Jupyter notebook through SQLAlchemy.
---

# Use pandas and Jupyter with DuckDB SQLAlchemy

Install the pandas extra to query a DataFrame from DuckDB or load a SQL
result into pandas.

```sh
python -m pip install "duckdb-sqlalchemy[pandas]"
```

The extra requires pandas 2.2 or newer. For pandas 3, use SQLAlchemy 2.0.36+
and DuckDB 1.4.4+ to read the default `str` columns. With older DuckDB
releases, use pandas 2.x.

## Choose a pandas workflow

- [Register a DataFrame](#register-a-dataframe) for temporary analytical joins.
- Use [`read_sql_query()` and `to_sql()`](#read_sql--to_sql) for ordinary table round trips.
- Use [bulk writes](#bulk-writes-from-dataframes) when the source is a large DataFrame or row collection.
- Use [Jupyter](#jupyter-ipython-sql) when a notebook should execute SQL directly.

## Register a DataFrame

DuckDB can query a pandas DataFrame by registering it as a view.

```python
import pandas as pd
from sqlalchemy import create_engine, text

engine = create_engine("duckdb:///:memory:")
df = pd.DataFrame({"id": [1, 2], "name": ["Ada", "Grace"]})

with engine.connect() as conn:
    conn.execute(text("register(:name, :df)"), {"name": "people", "df": df})
    rows = conn.execute(text("SELECT name FROM people ORDER BY id")).scalars().all()
    assert rows == ["Ada", "Grace"]
```

The view belongs to the underlying DuckDB connection. Register and query on
the same checkout. A pooled connection may outlive its `with` block, so choose
unique names or unregister views when reusing connections across requests.

## read_sql / to_sql

Use `to_sql()` to create a table and `read_sql()` to read it back. The
example uses a new in-memory database. On an existing table, `if_exists="replace"`
drops its contents and schema before writing.

```python
import pandas as pd
from sqlalchemy import create_engine

engine = create_engine("duckdb:///:memory:")

pd.DataFrame({"a": [1, 2]}).to_sql("t", engine, index=False, if_exists="replace")
result = pd.read_sql("SELECT * FROM t ORDER BY a", engine)
assert result["a"].tolist() == [1, 2]
```

Parameters are supported. Wrap the SQL in `text()` so SQLAlchemy binds the
named parameters:

```python
from sqlalchemy import text

result = pd.read_sql_query(
    text("SELECT * FROM t WHERE a >= :min_a"),
    engine,
    params={"min_a": 2},
)
assert result["a"].tolist() == [2]
```

## Bulk writes from DataFrames

For a large DataFrame, register it once and let DuckDB insert the rows.

```python
import pandas as pd
from sqlalchemy import Column, Integer, MetaData, String, Table, create_engine, text

engine = create_engine("duckdb:///:memory:")
df = pd.DataFrame({"id": [1, 2], "name": ["Ada", "Grace"]})
people = Table(
    "people", MetaData(), Column("id", Integer), Column("name", String)
)

with engine.begin() as conn:
    people.create(conn)
    conn.execute(text("register(:name, :df)"), {"name": "people_df", "df": df})
    conn.execute(text("INSERT INTO people (id, name) SELECT id, name FROM people_df"))
    assert conn.scalar(text("SELECT count(*) FROM people")) == 2
```

For rows already in Python, eligible batches of at least 10,000 rows can use
the [bulk insert path](performance.html#ordinary-and-bulk-inserts). Lower
`duckdb_copy_threshold` to consider smaller batches, or set it to 0 to disable
it. This configuration example appends two more rows, below the new threshold.

```python
rows = [{"id": 3, "name": "Lin"}, {"id": 4, "name": "Kai"}]
with engine.begin() as conn:
    conn = conn.execution_options(duckdb_copy_threshold=1000)
    conn.execute(people.insert(), rows)
```

## Jupyter (IPython SQL)

Install JupySQL and the dialect in the environment used by the notebook kernel.

```sh
python -m pip install jupysql duckdb-sqlalchemy
```

Run these IPython commands in a notebook cell. The result is one row with
the value `42`.

```text
%load_ext sql
%sql duckdb:///:memory:
%sql SELECT 42
```

An in-memory engine created in another cell may use a different connection.
Use a [file URL](connection-urls.html#common-examples) to query an existing database.
