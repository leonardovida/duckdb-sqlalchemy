---
layout: default
home: true
title: DuckDB for SQLAlchemy in Python
description: Create a DuckDB engine in Python with duckdb-sqlalchemy. Use SQLAlchemy Core and ORM, query Parquet, run Alembic migrations, or connect to MotherDuck.
---

## Run your first query

Install the dialect in your Python environment. DuckDB and SQLAlchemy come with it.

```sh
python -m pip install duckdb-sqlalchemy
```

```python
from sqlalchemy import create_engine, text

engine = create_engine("duckdb:///:memory:")
with engine.connect() as conn:
    total = conn.scalar(text("SELECT sum(i) FROM range(1, 6) AS t(i)"))
    print(total)  # 15
```

To keep your data between runs, [write to a local file](getting-started.html#local-duckdb)
with `duckdb:///shop.duckdb`.
