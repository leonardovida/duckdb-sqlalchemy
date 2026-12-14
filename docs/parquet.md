---
layout: default
title: Read and write Parquet files with DuckDB and SQLAlchemy
description: Export a SQLAlchemy select to Parquet, query the file with read_parquet and aggregate rows without loading a DataFrame or installing PyArrow.
---

# Query Parquet with DuckDB and SQLAlchemy

Use `read_parquet(path, columns=[...])` as a table in a SQLAlchemy `select()`.
DuckDB reads the file and executes filters and aggregates. The `columns` names
tell SQLAlchemy which attributes it can reference through `.c`.

## Export a file and query it with `read_parquet`

This example creates its own input, writes it with `copy_to_parquet()`, and
queries the file before the temporary directory is removed. It needs only
[duckdb-sqlalchemy](getting-started.html#install). Neither pandas nor PyArrow is
required for this path.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import create_engine, func, literal, select, union_all
from duckdb_sqlalchemy import copy_to_parquet, read_parquet

source = union_all(
    select(literal("West").label("region"), literal(12).label("amount")),
    select(literal("West"), literal(18)),
    select(literal("East"), literal(9)),
)

engine = create_engine("duckdb:///:memory:")
with TemporaryDirectory() as directory, engine.begin() as conn:
    path = Path(directory) / "orders.parquet"
    copy_to_parquet(conn, source, path)

    orders = read_parquet(str(path), columns=["region", "amount"])
    query = (
        select(orders.c.region, func.sum(orders.c.amount).label("total"))
        .where(orders.c.amount >= 10)
        .group_by(orders.c.region)
    )
    rows = conn.execute(query).all()
    assert rows == [("West", 30)]
    print(rows)
```

The East order falls below the threshold, so only the West total reaches
Python. To query your own file, skip the export and set `path` to a file
with those columns. To keep an export, use a durable destination. Rolling back
a database transaction cannot remove a file written by `COPY`.

## Choose a data path

| Goal | API |
| --- | --- |
| Query a file in place | `read_parquet` or [`read_csv` with explicit types](olap.html#explicit-csv-settings) |
| Load an existing DuckDB table | [`copy_from_parquet` or `copy_from_csv`](olap.html#copy-helpers) |
| Write only matching rows | [`copy_to_parquet` with a bound parameter](olap.html#export-a-query-to-parquet) |
| Read a large result into Python | [Arrow batches](performance.html#bounded-arrow-reads) with the `arrow` extra |

For larger examples, [join a snapshot to a live table](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/examples/snapshot_live_join.py)
or [export Hive partitions](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/examples/partitioned_parquet.py).
