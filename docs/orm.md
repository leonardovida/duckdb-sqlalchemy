---
layout: default
title: DuckDB with the SQLAlchemy ORM, generated IDs and reflection
description: Map Python classes to DuckDB tables, generate integer primary keys without SERIAL, commit a session and reflect an existing table with SQLAlchemy.
---

# Use the SQLAlchemy ORM with DuckDB

Declare an integer primary key with `mapped_column(primary_key=True)`.
For an autoincrement column, `duckdb-sqlalchemy` creates a sequence when it
creates the table. DuckDB can generate the ID without a PostgreSQL `SERIAL` type.

## Create a model and insert rows

This example uses a fresh in-memory database. It needs only
[the base package](getting-started.html#install).

```python
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import DeclarativeBase, Mapped, Session, mapped_column


class Base(DeclarativeBase):
    pass


class Order(Base):
    __tablename__ = "orders"
    id: Mapped[int] = mapped_column(primary_key=True)
    region: Mapped[str]
    amount: Mapped[int]


engine = create_engine("duckdb:///:memory:")
Base.metadata.create_all(engine)

with Session(engine) as session, session.begin():
    order = Order(region="West", amount=12)
    session.add(order)
    session.flush()
    assert order.id == 1
    session.add_all([Order(region="West", amount=18), Order(region="East", amount=9)])
```

`flush()` sends pending changes so the generated ID is available before commit.
Leaving `session.begin()` commits on success. If an error escapes the block, the
transaction rolls back. Sequence values can have gaps.

## Group orders in a new session

Continue in the same Python process with the engine and model above.

```python
totals = (
    select(Order.region, func.sum(Order.amount))
    .group_by(Order.region)
    .order_by(Order.region)
)
with Session(engine) as session:
    rows = session.execute(totals).all()
    assert rows == [("East", 9), ("West", 30)]
    print(rows)
```

For a persistent database, change the URL to `duckdb:///shop.duckdb`.
Re-running the insert will add more rows. `create_all()` creates missing tables.
Use [Alembic](alembic.html) to change an existing schema.

## Reflect an existing table

You can query the same table without its Python model. With the example engine
still open, load the column definitions from DuckDB and use SQLAlchemy Core.

```python
from sqlalchemy import MetaData, Table, inspect

assert "orders" in inspect(engine).get_table_names()
orders = Table("orders", MetaData(), autoload_with=engine)
with engine.connect() as conn:
    count = conn.scalar(select(func.count()).select_from(orders))
    assert count == 3
```

A table listing covers the current database and schema. For an attached catalog,
pass `schema="analytics.main"` to `Table` or `get_table_names()`. Refresh the
inspector after DDL. See [reflection rules](types-and-caveats.html#reflection).

## Before using an existing model

- If the application owns its IDs, use `autoincrement=False` and supply each ID.
  For existing named sequences, check [sequence naming and cleanup](types-and-caveats.html#auto-increment-columns).
- An ORM flush can fail if a concurrent transaction changes the same row. Retry
  the whole transaction only when safe. DuckDB has no row locks or savepoints.
  [Review the SQL adaptations](types-and-caveats.html#statements-the-dialect-adapts).
- For a model using exact amounts, see [numeric precision](types-and-caveats.html#numeric-precision)
  and the [runnable Decimal example](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/examples/local_quickstart.py).
