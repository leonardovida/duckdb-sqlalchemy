# Changelog

This repository is a fork of https://github.com/Mause/duckdb_engine.
Entries from v0.18.0 onward are maintained in this fork; earlier entries are
preserved from the upstream project for historical context.

## Maintained in this fork

## Unreleased

## [2.0.1.11](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.10...v2.0.1.11) (2026-12-25)

### Highlights

- Alembic migrations work on tables with constraints, indexes or rows that the same migration changed. `op.create_check_constraint()`, `op.create_foreign_key()`, `op.drop_constraint()`, type changes of constrained columns and `NOT NULL` columns with a `now()` default recreate the table where DuckDB has no `ALTER TABLE` for them. [#305](https://github.com/leonardovida/duckdb-sqlalchemy/pull/305), [#307](https://github.com/leonardovida/duckdb-sqlalchemy/pull/307), [#308](https://github.com/leonardovida/duckdb-sqlalchemy/pull/308)
- A recreated table keeps every constraint. Constraints of the same kind on the same column share a name in DuckDB, and all but one of them were silently lost. [#298](https://github.com/leonardovida/duckdb-sqlalchemy/pull/298)
- Alembic autogenerate no longer repeats the same changes on every run for lists, dates and `CASE` expressions as defaults, `postgresql.TIMESTAMP(precision=n)` columns, foreign keys with `RESTRICT` and models with `schema="analytics"`. [#285](https://github.com/leonardovida/duckdb-sqlalchemy/pull/285), [#287](https://github.com/leonardovida/duckdb-sqlalchemy/pull/287), [#296](https://github.com/leonardovida/duckdb-sqlalchemy/pull/296), [#299](https://github.com/leonardovida/duckdb-sqlalchemy/pull/299)
- `RETURNING` accepts values, `Identity()` works on any column, and an attached database works as `schema`. [#290](https://github.com/leonardovida/duckdb-sqlalchemy/pull/290), [#291](https://github.com/leonardovida/duckdb-sqlalchemy/pull/291), [#294](https://github.com/leonardovida/duckdb-sqlalchemy/pull/294)
- MotherDuck Flights can follow a GitHub folder, and new helpers list who can use a Flight, Dive or Guide. [#271](https://github.com/leonardovida/duckdb-sqlalchemy/pull/271)

### Upgrading from 2.0.1.10

1. Upgrade the package, for example with `pip install --upgrade duckdb-sqlalchemy`.
2. Review the [behavior changes](https://leonardovida.github.io/duckdb-sqlalchemy/breaking-changes.html). More Alembic operations recreate the table, which needs time and space for a copy of its rows.
3. Compare the constraints of tables that an Alembic migration recreated with an earlier version with your models. Some `CHECK`, `UNIQUE` or foreign key constraints can be missing.
4. Review the next migration that Alembic autogenerate creates. Changes that it repeated on every run are gone.

### Features

- Keep a MotherDuck Flight in sync with a GitHub folder with `md_link_flight_to_github()`, `md_pause_flight_github_link()`, `md_resume_flight_github_link()` and `md_unlink_flight_from_github()`. Pass `include_github_link=True` to `md_list_flights()` or `md_get_flight()` to read the state of a link. These need an updated MotherDuck extension for DuckDB 2.0.1. [#271](https://github.com/leonardovida/duckdb-sqlalchemy/pull/271)
- `md_list_flight_grantees()`, `md_list_dive_grantees()` and `md_list_guide_grantees()` list who can run a Flight or open a Dive or Guide. [#271](https://github.com/leonardovida/duckdb-sqlalchemy/pull/271)

### Bug Fixes

- Report every inserted row in `rowcount` when SQLAlchemy splits an INSERT into pages. It held the count of the last page, for example 50 for 250 rows in pages of 100. [#284](https://github.com/leonardovida/duckdb-sqlalchemy/pull/284)
- Create columns of the types `BINARY(n)`, `VARBINARY(n)`, `CLOB`, `Interval(second_precision=n)`, `postgresql.TIME(precision=n)` and `postgresql.TIMESTAMP(timezone=True, precision=n)`. DuckDB rejects their length or precision, so `metadata.create_all()` and `cast()` failed. [#285](https://github.com/leonardovida/duckdb-sqlalchemy/pull/285)
- Alembic autogenerate no longer reports a type change on every run for `postgresql.TIMESTAMP(precision=n)` columns. [#285](https://github.com/leonardovida/duckdb-sqlalchemy/pull/285)
- Compile `data[("a", "b")].astext`, `has_key()`, `has_any()` and `has_all()` on `postgresql.JSON` and `JSONB` columns for DuckDB. They rendered the PostgreSQL operators `#>>`, `?`, `?|` and `?&`, which DuckDB rejects with a parser error. [#286](https://github.com/leonardovida/duckdb-sqlalchemy/pull/286)
- Alembic autogenerate with `compare_server_default=True` recognizes unchanged defaults that DuckDB stores in another form, such as `[1, 2]`, `DATE '2026-01-01'`, `INTERVAL 1 DAY` and `CASE` expressions. It reported them as changed on every run. [#287](https://github.com/leonardovida/duckdb-sqlalchemy/pull/287)
- Compare `Interval` and other `TypeDecorator` columns in Alembic autogenerate on SQLAlchemy 1.4, which failed with `object has no attribute 'impl_instance'`. [#287](https://github.com/leonardovida/duckdb-sqlalchemy/pull/287)
- Reflection reads the DuckDB 2.1 prereleases. Collated columns, which DuckDB 2.1 writes as `VARCHAR('nocase')`, keep their collation, `GEOGRAPHY` columns reflect as the new `duckdb_sqlalchemy.datatypes.Geography`, and `get_schema_names()` leaves out DuckDB's new internal schemas `system.collations`, `system.compression` and `system.encodings`. [#288](https://github.com/leonardovida/duckdb-sqlalchemy/pull/288)
- Inserts of 1000 rows or more that go through pandas work with pandas 3 on DuckDB 1.3. They failed with `Data type 'str' not recognized` when a batch held text next to values Arrow cannot hold, such as UBIGINT values above the BIGINT range. [#289](https://github.com/leonardovida/duckdb-sqlalchemy/pull/289)
- Values in `RETURNING` expressions work, as in `update(t).returning(t.c.qty + 5)` or `returning(func.coalesce(t.c.qty, 0))`. They failed with "Unexpected prepared parameter", because DuckDB takes no parameters in `RETURNING`. The dialect now writes these values into the SQL. An `insert()` that runs with several parameter sets still needs `literal_column()`, and its error says so. [#290](https://github.com/leonardovida/duckdb-sqlalchemy/pull/290)
- A plain `Identity()` works on any column. Outside an autoincrement primary key it was ignored, so an insert that left the column out failed with `NOT NULL constraint failed`. The column now gets a sequence, as an autoincrement key does. [#291](https://github.com/leonardovida/duckdb-sqlalchemy/pull/291)
- Alembic autogenerate accepts models with `Identity()` columns. Once the table existed it failed with an `AssertionError` or `AttributeError`, always before Alembic 1.18 and with `compare_server_default=True` since. `op.add_column()` and `op.alter_column(server_default=...)` accept `Identity()` too, and columns added in batch mode get a sequence named after the table instead of after Alembic's temporary table. [#291](https://github.com/leonardovida/duckdb-sqlalchemy/pull/291)
- SQL rendered without an engine keeps `%` as it is. Offline Alembic scripts (`upgrade --sql`) without a `paramstyle` option, `create_mock_engine()` and `statement.compile(dialect=Dialect())` doubled it, so `strftime(d, '%Y')` became `strftime(d, '%%Y')` and returned the wrong text. [#292](https://github.com/leonardovida/duckdb-sqlalchemy/pull/292)
- Offline Alembic scripts work when `duckdb_sqlalchemy` is imported before Alembic. They failed with `KeyError: 'duckdb'`. [#292](https://github.com/leonardovida/duckdb-sqlalchemy/pull/292)
- The error for a second connection to an in-memory database in the same thread, `cannot start a transaction within a transaction`, carries a hint that explains it and names the ways around it. The [troubleshooting guide](docs/troubleshooting.md) has a section on it. [#293](https://github.com/leonardovida/duckdb-sqlalchemy/pull/293)
- Reflection now accepts the name of an attached database as `schema`, as DuckDB does. `schema="my_db"` means the `main` schema of `my_db`. Before, `CREATE TABLE my_db.t` worked but every lookup reported the table as missing, so `to_sql(..., schema="my_db", if_exists="append")` failed on the second run and `drop_all()` skipped the tables. [#294](https://github.com/leonardovida/duckdb-sqlalchemy/pull/294)
- Alembic's `op.add_column()`, `op.alter_column()` and `op.drop_column()` now work in schemas whose name needs quotes, such as `schema='"my-db".main'`. They quoted the name twice and failed with `schema ... does not exist`. [#295](https://github.com/leonardovida/duckdb-sqlalchemy/pull/295)
- Alembic autogenerate with `include_schemas=True` no longer proposes dropping and creating the tables of models with `schema="analytics"`. It matched them only when the models said `schema="app.analytics"`. [#296](https://github.com/leonardovida/duckdb-sqlalchemy/pull/296)
- Lists and mappings can be written into the SQL with `literal_binds`. Creating a view or table from `read_csv([...])` or from a reader with `types={...}` or `nullstr=[...]` no longer fails with `No literal value renderer is available`. [#297](https://github.com/leonardovida/duckdb-sqlalchemy/pull/297)
- Recreating a table in an Alembic migration keeps every constraint. DuckDB gives constraints on the same column the same name, such as `items_a_check` for both `CHECK (a > 0)` and `CHECK (a < 100)`, and all but one of them were silently lost. This also affected UNIQUE and foreign key constraints. [#298](https://github.com/leonardovida/duckdb-sqlalchemy/pull/298)
- Alembic autogenerate no longer proposes dropping and adding a foreign key with `ondelete="RESTRICT"` or `onupdate="RESTRICT"` on every run. DuckDB accepts `RESTRICT` but does not store it. [#299](https://github.com/leonardovida/duckdb-sqlalchemy/pull/299)
- NumPy datetimes in nanoseconds, such as `df["ts"].values[0]` on pandas 2, work as parameters. They were sent as an integer, so comparing or inserting one failed and a list of them held integers. [#300](https://github.com/leonardovida/duckdb-sqlalchemy/pull/300)
- Decimals with a positive exponent, such as `Decimal("1E+3")` or `Decimal("100").normalize()`, keep their value on DuckDB 1.x in `exec_driver_sql()` parameters and inside untyped lists and mappings. DuckDB 1.x read them as 1.000. Typed columns were already right. [#301](https://github.com/leonardovida/duckdb-sqlalchemy/pull/301)
- `copy_from_rows()` stores times, datetimes, decimals and NumPy values in text columns as an INSERT does. It wrote `True` for `np.bool_`, `2024-07-01T12:00:00` for `np.datetime64`, `1E+3` for `Decimal("1E+3")` and the text `NaT` for a missing NumPy datetime, which now loads as NULL. [#302](https://github.com/leonardovida/duckdb-sqlalchemy/pull/302)
- Programs that import Alembic only after they connect, such as Optuna, work without extra imports. `optuna.create_study(storage="duckdb:///study.db")` failed with `KeyError: 'duckdb'`. [#303](https://github.com/leonardovida/duckdb-sqlalchemy/pull/303)
- `func.unnest(...).column_valued()`, and the same with `generate_series` and `range`, returns plain values on DuckDB 1.x as it does on 2.0. Each value was a dictionary such as `{'unnest': 5}`, and comparing or summing the column failed. [#304](https://github.com/leonardovida/duckdb-sqlalchemy/pull/304)
- `op.alter_column(..., type_=...)` and `op.drop_column()` work in Alembic migrations for columns with a primary key, UNIQUE, foreign key or CHECK constraint, for example to turn an `Integer` primary key into a `BigInteger`. DuckDB rejects the plain `ALTER TABLE`, so the dialect recreates the table, as it already did for tables with an index. Renaming a foreign key column and dropping a column that comes before one with a key work the same way. [#305](https://github.com/leonardovida/duckdb-sqlalchemy/pull/305)
- Renaming a column in Alembic's batch mode leaves STRUCT fields and collations with the same name alone in CHECK constraints and generated columns. DuckDB stores `{'x': y}` as `struct_pack(x := y)`, and renaming a column `x` renamed the field too. [#305](https://github.com/leonardovida/duckdb-sqlalchemy/pull/305)
- An Alembic migration that fails while recreating a table reports the reason, such as a duplicate key or a value that cannot be converted. It reported "Current transaction is aborted", because Alembic's cleanup ran in the failed transaction. [#306](https://github.com/leonardovida/duckdb-sqlalchemy/pull/306)
- Alembic migrations can add a `NOT NULL` column with a computed default, such as `server_default=sa.func.now()`, to a table with rows on DuckDB 2.0. They can also fill a column and then make it `NOT NULL` or index it in the same migration. Both failed with "Cannot create index with outstanding updates". [#307](https://github.com/leonardovida/duckdb-sqlalchemy/pull/307)
- `op.create_foreign_key()`, `op.create_check_constraint()`, `op.drop_constraint()` and, on DuckDB 1.x, `op.create_unique_constraint()` work in Alembic migrations, and so does `op.add_column()` with a foreign key, a CHECK or a generated column. DuckDB rejects the plain `ALTER TABLE`, so the dialect recreates the table. `op.drop_constraint()` with an unknown name lists the names of the table's constraints. [#308](https://github.com/leonardovida/duckdb-sqlalchemy/pull/308)
- Alembic autogenerate with `compare_server_default=True` notices a change between default functions whose quoted names differ only in the text `main.`, such as `"main.a b"()` and `"a b"()`. [#309](https://github.com/leonardovida/duckdb-sqlalchemy/pull/309)
- Alembic migrations can recreate tables with a CHECK constraint that names the table, such as `CHECK (items.price > 0)`. DuckDB keeps that spelling, so the copy failed with `Table does not contain column "items" referenced in check constraint!`. The new table has the same check without the table name. [#310](https://github.com/leonardovida/duckdb-sqlalchemy/pull/310)

## [2.0.1.10](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.9...v2.0.1.10) (2026-12-24)

### Highlights

- Reflection keeps primary keys, foreign keys and unique constraints whose columns are written in another case. `MetaData.reflect()` dropped such primary keys without an error. [#272](https://github.com/leonardovida/duckdb-sqlalchemy/pull/272)
- Integers and decimals keep their digits in floor division, in `HUGEINT` columns on DuckDB 1.3 and 1.4, and in divisions that DuckDB computes in `DOUBLE`. [#273](https://github.com/leonardovida/duckdb-sqlalchemy/pull/273), [#277](https://github.com/leonardovida/duckdb-sqlalchemy/pull/277), [#281](https://github.com/leonardovida/duckdb-sqlalchemy/pull/281)
- Division with `/` and `postgresql.UUID(as_uuid=True)` columns work on SQLAlchemy 1.4, which Apache Superset uses. [#279](https://github.com/leonardovida/duckdb-sqlalchemy/pull/279), [#280](https://github.com/leonardovida/duckdb-sqlalchemy/pull/280)

### Upgrading from 2.0.1.9

1. Upgrade the package, for example with `pip install --upgrade duckdb-sqlalchemy`.
2. Review the [behavior changes](https://leonardovida.github.io/duckdb-sqlalchemy/breaking-changes.html). Floor division of integers returns `int`, and decimal divisions show more digits.
3. Review the next migration that Alembic autogenerate creates, because more constraints are reflected.
4. Reload integers beyond 64 bits that were inserted with DuckDB 1.3 or 1.4, because they can be rounded.

### Bug Fixes

- Reflect primary keys, foreign keys and unique constraints whose column names are written in another case than the columns. Reflection dropped such primary keys, and `metadata.create_all()` failed on such foreign keys. [#272](https://github.com/leonardovida/duckdb-sqlalchemy/pull/272)
- Return exact results from integer floor division (`//`). Quotients above 2^53 were rounded, for example `9007199254740993 // 1` returned `9007199254740992.0`. [#273](https://github.com/leonardovida/duckdb-sqlalchemy/pull/273)
- Bind `datetime.time` values with a negative UTC offset, such as `-03:00`, also inside lists and dictionaries. DuckDB rejected them with `Failed to convert 'tzinfo' object`. [#274](https://github.com/leonardovida/duckdb-sqlalchemy/pull/274)
- Keep tables and columns apart whose names differ only in the case of a letter outside A to Z, such as `"Ä"` and `"ä"`. Reflection mixed their columns and keys. Generated columns of tables with names such as `"ΑΣ"` or `"İx"` are recognized. [#275](https://github.com/leonardovida/duckdb-sqlalchemy/pull/275)
- Accept settings of DuckDB's bundled extensions in the engine config and the URL, such as `TimeZone` and `binary_as_string`, and settings that need an open connection, such as `log_query_path`. Connecting failed with `the icu extension needs to be loaded` or `can only be set when a context is present`. [#276](https://github.com/leonardovida/duckdb-sqlalchemy/pull/276)
- Keep every digit of integers beyond 64 bits on DuckDB 1.3 and 1.4. Its Python client passes them as `DOUBLE`, so `HUGEINT` columns stored rounded values without an error. [#277](https://github.com/leonardovida/duckdb-sqlalchemy/pull/277)
- Create tables with `BIT` columns on DuckDB 1.3 and 1.4. Reflected `BIT` columns were rendered as `BIT(1)`, which these versions reject. [#278](https://github.com/leonardovida/duckdb-sqlalchemy/pull/278)
- Read `postgresql.UUID(as_uuid=True)` columns on SQLAlchemy 1.4. Results raised `AttributeError: 'UUID' object has no attribute 'replace'`. [#279](https://github.com/leonardovida/duckdb-sqlalchemy/pull/279)
- Divide with `/` on SQLAlchemy 1.4. Every such expression raised `AttributeError: 'super' object has no attribute 'visit_truediv_binary'`. Exact decimal division also accepts bound values there. [#280](https://github.com/leonardovida/duckdb-sqlalchemy/pull/280)
- Keep the digits of `Numeric` expressions that DuckDB computes in `DOUBLE`. SQLAlchemy gives `a / b` the type of one operand, and the result was rounded to that scale, so `21.03 / 100` could return `Decimal("0")`. [#281](https://github.com/leonardovida/duckdb-sqlalchemy/pull/281)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.9...v2.0.1.10

## [2.0.1.9](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.8...v2.0.1.9) (2026-12-23)

### Highlights

- Table reflection no longer raises `TypeError` on SQLAlchemy 2.0.29 to 2.0.44. [#269](https://github.com/leonardovida/duckdb-sqlalchemy/pull/269)
- INSERT statements with 1,000 rows or more store the same values as smaller ones. Some batches stored wrong dates, merged dictionaries or the text of unsupported objects without an error. [#268](https://github.com/leonardovida/duckdb-sqlalchemy/pull/268), [#269](https://github.com/leonardovida/duckdb-sqlalchemy/pull/269)
- Alembic operations on tables with foreign keys no longer leave the referenced tables unusable. [#267](https://github.com/leonardovida/duckdb-sqlalchemy/pull/267)

### Upgrading from 2.0.1.8

1. Upgrade the package, for example with `pip install --upgrade duckdb-sqlalchemy`.
2. Review the [behavior changes](https://leonardovida.github.io/duckdb-sqlalchemy/breaking-changes.html) and the Compatibility section below.
3. Review the first migration that Alembic autogenerate creates after the upgrade, because more type changes are detected.
4. Check data loaded with 1,000 rows or more per INSERT by 2.0.1.7 or 2.0.1.8, or with 10,000 rows or more by earlier versions, if a column mixed dates with numbers, or held dictionaries with different keys or objects such as `enum.Enum` members.

Databases in which a table can no longer be deleted from or dropped after an earlier Alembic migration are not repaired by the upgrade.

### Features

- `engine.dialect.dbapi` exposes the PEP 249 exception classes, such as `OperationalError` and `IntegrityError`, which some tools read from the driver module. [#266](https://github.com/leonardovida/duckdb-sqlalchemy/pull/266)
- `between(..., symmetric=True)` works. DuckDB has no `BETWEEN SYMMETRIC`, so both orders of the bounds are compared. [#266](https://github.com/leonardovida/duckdb-sqlalchemy/pull/266)
- `table_function()` accepts `pathlib.Path` arguments and schema-qualified function names. [#266](https://github.com/leonardovida/duckdb-sqlalchemy/pull/266)

### Bug Fixes

- Table reflection works on SQLAlchemy 2.0.29 to 2.0.44. `Inspector.get_columns()`, `autoload_with` and `MetaData.reflect()` raised `TypeError` about an unexpected `collation` argument. [#269](https://github.com/leonardovida/duckdb-sqlalchemy/pull/269)
- NumPy scalars such as `np.int64(1)` and `np.float32(1.5)` work as parameters, also inside lists and dictionaries. They raised an error in statements with fewer than 1,000 rows. [#269](https://github.com/leonardovida/duckdb-sqlalchemy/pull/269)
- INSERT statements with 1,000 rows or more no longer store unsupported objects as text, such as `Color.red` for an `enum.Enum` member, or a NumPy number in a list as `np.float32(1.1)`. The former raise the same error as smaller batches. [#269](https://github.com/leonardovida/duckdb-sqlalchemy/pull/269)
- INSERT statements with 1,000 rows or more that mix NumPy datetimes with `np.bool_` values no longer end the process with a segmentation fault in `pyarrow`. [#269](https://github.com/leonardovida/duckdb-sqlalchemy/pull/269)
- Alembic migrations render the items of array columns correctly. `postgresql.ARRAY` columns and ENUM labels with characters such as `+`, `|` or `[` produced code that did not run. [#269](https://github.com/leonardovida/duckdb-sqlalchemy/pull/269)
- `copy_from_rows(comment="#")` keeps text that contains the comment character. [#269](https://github.com/leonardovida/duckdb-sqlalchemy/pull/269)
- Views in `information_schema` and `pg_catalog` can be reflected by name. `has_table()` found them while `get_columns()` raised `NoSuchTableError`. [#269](https://github.com/leonardovida/duckdb-sqlalchemy/pull/269)
- INSERT statements with 1,000 rows or more store the same values as smaller ones for columns that mix dates or times with numbers and for dictionaries in `Variant`, `String` and untyped columns. Numbers next to dates were stored as dates in 1970, and dictionaries with different keys were merged and padded with NULL. [#268](https://github.com/leonardovida/duckdb-sqlalchemy/pull/268)
- Large batches of lists that mix booleans and integers, and `Struct` rows with a varying key order when only pandas is installed, no longer fail. [#268](https://github.com/leonardovida/duckdb-sqlalchemy/pull/268)
- `VarInt` columns return `int` values instead of strings and accept integers beyond 128 bits. [#268](https://github.com/leonardovida/duckdb-sqlalchemy/pull/268)
- `ARRAY(FixedArray(...))` returns the stored value without `dimensions=1`. Text items were split into characters, and other items raised an error. [#268](https://github.com/leonardovida/duckdb-sqlalchemy/pull/268)
- `copy_from_rows()` writes booleans and time-zone-aware datetimes to text columns as an INSERT does, for example `true` and `2024-07-01 08:00:00-04`. It wrote `True` and dropped the offset. [#268](https://github.com/leonardovida/duckdb-sqlalchemy/pull/268)
- `insert_from_arrow()` no longer keeps its temporary view and the Arrow data in memory after a rollback. [#268](https://github.com/leonardovida/duckdb-sqlalchemy/pull/268)
- An empty `DUCKDB_SQLALCHEMY_POOL` variable is ignored without a warning, and a string passed as `columns` to `table_function()`, `read_parquet()` and similar functions raises `TypeError` instead of naming one column per character. [#268](https://github.com/leonardovida/duckdb-sqlalchemy/pull/268)
- Alembic operations that rebuild a table with foreign keys no longer damage the tables it references. After `op.alter_column()` or `op.add_column()` on an indexed child table, or a batch rebuild, every delete and drop on the parent failed with "Table with name _alembic_tmp_... does not exist", even after reopening the file. [#267](https://github.com/leonardovida/duckdb-sqlalchemy/pull/267)
- Reflected defaults, CHECK constraints, generated columns and index expressions that contain `:name` keep it when the table is created again or rendered in a migration. It was replaced with `NULL`. [#267](https://github.com/leonardovida/duckdb-sqlalchemy/pull/267)
- Rebuilding or recreating a reflected table keeps collations and `TIMESTAMP_S` and `TIMESTAMP_MS` columns. [#267](https://github.com/leonardovida/duckdb-sqlalchemy/pull/267)
- Reflection works for `GEOMETRY` columns with a coordinate reference system, which stopped `MetaData.reflect()` for the whole database, and for tables with CHECK constraints on SQLAlchemy 1.4. Expression indexes, which SQLAlchemy 1.4 cannot represent, are skipped there with a warning. `get_domains()` returns an empty list instead of raising. [#267](https://github.com/leonardovida/duckdb-sqlalchemy/pull/267)
- Alembic autogenerate detects changes between scalar and array types and between array dimensions. It no longer reports `ARRAY(Text)`, `BLOB`, `VARBINARY`, `DATETIME` and casts in defaults as changed on every run. [#267](https://github.com/leonardovida/duckdb-sqlalchemy/pull/267)
- Column renames on an indexed table also update CHECK constraints, generated columns and expression indexes. Column names match in any case, and `if_exists` and `if_not_exists` are honored. [#267](https://github.com/leonardovida/duckdb-sqlalchemy/pull/267)
- Values inlined with `literal_binds`, in `CREATE VIEW` or in `CREATE TABLE AS` keep their type. Dates, times, timestamps and UUIDs were rendered as text, and `timedelta`, `nan`, `inf` and most binary values failed. Binary values with a backslash could change silently. [#266](https://github.com/leonardovida/duckdb-sqlalchemy/pull/266)
- Settings such as `search_path`, `schema` and `allowed_directories` work in the URL and in `connect_args`. They previously failed with an error about global options or a database that is not started. Setting names are matched without regard to case. [#266](https://github.com/leonardovida/duckdb-sqlalchemy/pull/266)
- `register_filesystems` works with more than one pooled connection to the same database. [#266](https://github.com/leonardovida/duckdb-sqlalchemy/pull/266)
- `preload_extensions` installs a missing extension, as DuckDB does when it loads one automatically, and honors `extension_directory` on DuckDB 2.0. [#266](https://github.com/leonardovida/duckdb-sqlalchemy/pull/266)
- `lock_configuration` can be combined with settings that are applied after connecting. [#266](https://github.com/leonardovida/duckdb-sqlalchemy/pull/266)
- `create_engine_from_paths()` keeps `%` and `+` in MotherDuck strings, keeps `?` in `pathlib.Path` names, accepts `duckdb+duckdb_sqlalchemy://` URLs and rejects a single string instead of opening one database per character. [#266](https://github.com/leonardovida/duckdb-sqlalchemy/pull/266)
- `URL(session_context={...})` writes JSON, and `create_motherduck_engine(performance=True)` keeps an explicit `pool`. [#266](https://github.com/leonardovida/duckdb-sqlalchemy/pull/266)
- Conflicts between transactions that create, alter or drop the same table carry a matching hint. [#266](https://github.com/leonardovida/duckdb-sqlalchemy/pull/266)

### Performance

- Bulk inserts of long numeric lists, such as embedding vectors, use up to about 80 percent less CPU time. [#269](https://github.com/leonardovida/duckdb-sqlalchemy/pull/269)
- Bulk inserts of list and `Struct` columns use about 12 to 30 percent less CPU time. [#268](https://github.com/leonardovida/duckdb-sqlalchemy/pull/268)

### Compatibility

- Large INSERT statements raise `NotSupportedError` for objects DuckDB cannot bind, such as plain `enum.Enum` members and `pathlib.Path` values, instead of storing their text. Applications should pass `member.value` or `str(value)`, or declare the column with `Enum`. [#269](https://github.com/leonardovida/duckdb-sqlalchemy/pull/269)
- `VarInt` columns return `int` instead of `str`. Comparisons with strings must be updated. [#268](https://github.com/leonardovida/duckdb-sqlalchemy/pull/268)
- `op.rename_table()` raises `CommandError` for a table with foreign keys. The table must be created under the new name and its rows copied. [#267](https://github.com/leonardovida/duckdb-sqlalchemy/pull/267)
- `TIMESTAMP_S` and `TIMESTAMP_MS` columns reflect as `TimestampS` and `TimestampMs`. Models should use these types to avoid reported type changes. [#267](https://github.com/leonardovida/duckdb-sqlalchemy/pull/267)
- `literal_binds`, `CreateView` and `CreateTableAs` render typed literals, so created columns have types such as `DATE` instead of `VARCHAR`. Views built from such literals should be recreated. [#266](https://github.com/leonardovida/duckdb-sqlalchemy/pull/266)
- `preload_extensions` downloads missing extensions. Setting `autoinstall_known_extensions` to `False` keeps the previous error. [#266](https://github.com/leonardovida/duckdb-sqlalchemy/pull/266)
- The [behavior changes](https://leonardovida.github.io/duckdb-sqlalchemy/breaking-changes.html) page lists every change in this release.

### Documentation

- The performance guide lists every case that keeps a batch on the ordinary insert path. [#268](https://github.com/leonardovida/duckdb-sqlalchemy/pull/268)
- The guides cover Windows paths and explain why a plain `duckdb.connect()` conflicts with an engine on the same file. [#266](https://github.com/leonardovida/duckdb-sqlalchemy/pull/266)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.8...v2.0.1.9

## [2.0.1.8](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.7...v2.0.1.8) (2026-12-22)

### Highlights

- Results read after their connection is released no longer lose rows silently. Applications and tools that fetch rows after closing a connection, such as Great Expectations, should upgrade. [#264](https://github.com/leonardovida/duckdb-sqlalchemy/pull/264)

### Bug Fixes

- Results that are fetched after their connection closes, rolls back or returns to the pool keep up to 10,000 unread rows. They previously came back empty without an error. [#264](https://github.com/leonardovida/duckdb-sqlalchemy/pull/264)

### Compatibility

- Reading a released result with more than 10,000 unread rows raises `InvalidRequestError`. An unread `duckdb_arrow=True` statement that runs as a relation also raises. Read these results before the connection is released, for example with `result.all()` inside the `with engine.connect()` block. Review the [behavior changes](https://leonardovida.github.io/duckdb-sqlalchemy/breaking-changes.html) before upgrading. [#264](https://github.com/leonardovida/duckdb-sqlalchemy/pull/264)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.7...v2.0.1.8

## [2.0.1.7](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.6...v2.0.1.7) (2026-12-22)

### Highlights

- Eligible inserts of 1,000 to 9,999 rows are several times faster by default. [#263](https://github.com/leonardovida/duckdb-sqlalchemy/pull/263)
- `python -m duckdb_sqlalchemy` reports the environment and checks the engine. Common DuckDB errors explain the fix and link to the matching guide. [#263](https://github.com/leonardovida/duckdb-sqlalchemy/pull/263)

### Features

- `python -m duckdb_sqlalchemy` prints package versions, checks `duckdb://` and detects a conflicting `duckdb-engine` install. `--json` serves scripts and coding agents. The output never contains a token. [#263](https://github.com/leonardovida/duckdb-sqlalchemy/pull/263)
- On Python 3.11 and newer, errors about SERIAL, foreign keys, file locks, mismatched settings, write conflicts, thread-private `:memory:` databases and table functions carry a hint. [#263](https://github.com/leonardovida/duckdb-sqlalchemy/pull/263)
- `URL()` and `create_engine_from_paths()` accept `pathlib.Path` objects. [#263](https://github.com/leonardovida/duckdb-sqlalchemy/pull/263)
- The package and its main public helpers have docstrings. The docstrings of the current `md_*` helpers list their SQL parameters. [#263](https://github.com/leonardovida/duckdb-sqlalchemy/pull/263)

### Bug Fixes

- `?read_only=true` in a file URL opens the file read-only. It previously created a missing file and then raised an error. [#263](https://github.com/leonardovida/duckdb-sqlalchemy/pull/263)
- Tables in user schemas whose names start with `pg_` can be reflected. They previously raised `NoSuchTableError`. [#263](https://github.com/leonardovida/duckdb-sqlalchemy/pull/263)
- PostgreSQL `JSONB` columns create DuckDB `JSON` columns instead of failing. [#263](https://github.com/leonardovida/duckdb-sqlalchemy/pull/263)
- `rowcount` reports the whole batch for eligible inserts of 1,000 to 9,999 rows. It previously reported the last page. [#263](https://github.com/leonardovida/duckdb-sqlalchemy/pull/263)

### Compatibility

- The default `duckdb_copy_threshold` is 1000 instead of 10000. Private names moved out of the package root. Review the [behavior changes](https://leonardovida.github.io/duckdb-sqlalchemy/breaking-changes.html) before upgrading. [#263](https://github.com/leonardovida/duckdb-sqlalchemy/pull/263)

### Maintenance

- The dialect is split into modules for connections, reflection, compilation, DDL and execution. `ARCHITECTURE.md` and `AGENTS.md` map each kind of change to a file. [#263](https://github.com/leonardovida/duckdb-sqlalchemy/pull/263)
- The guides cover foreign key limits, mismatched file settings, write conflicts and unsupported indexes. Each guide is also published as Markdown. The test suite runs the Python examples in the README and the local guides. [#263](https://github.com/leonardovida/duckdb-sqlalchemy/pull/263)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.6...v2.0.1.7

## [2.0.1.6](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.5...v2.0.1.6) (2026-12-18)

### Highlights

- Upgrade if you use bulk inserts, stream rows through CSV or reuse percentage queries. Earlier versions could write incorrect rows or return a stale sample. Review [which prior results to check](https://leonardovida.github.io/duckdb-sqlalchemy/breaking-changes.html). [#259](https://github.com/leonardovida/duckdb-sqlalchemy/pull/259) · [#260](https://github.com/leonardovida/duckdb-sqlalchemy/pull/260) · [#258](https://github.com/leonardovida/duckdb-sqlalchemy/pull/258)

### Bug Fixes

- Large `Insert.from_select()` batches preserve the source query's filters, expressions and target columns. A bind name matching a table column could previously bypass the SELECT. Bulk inserts also honor SQL and parameter changes made by execution listeners. [#259](https://github.com/leonardovida/duckdb-sqlalchemy/pull/259)
- `copy_from_rows()` preserves leading U+FEFF characters at chunk boundaries and rejects malformed rows that could silently lose data. On SQLAlchemy connections it skips generated columns when matching timestamps, keeping both instants of a repeated local hour distinct. [#260](https://github.com/leonardovida/duckdb-sqlalchemy/pull/260)
- Cached `fetch(..., percent=True)` and `tablesample()` statements use the current percentage, offset and seed on every execution. Rerun reports that varied those inputs. [#258](https://github.com/leonardovida/duckdb-sqlalchemy/pull/258)

### Tooling and Release

- The SQLAlchemy 1.4 CI jobs now check that bulk inserts preserve source queries and listener changes. [#259](https://github.com/leonardovida/duckdb-sqlalchemy/pull/259)

### Compatibility

- Empty rows, empty mapping or header column lists and inconsistent widths can now raise `ValueError`. Pass `columns` for sparse mappings and `null_padding=True` for intentional short rows. With a raw DuckDB connection, list the writable columns explicitly for ambiguous timestamps in tables with generated columns. [#260](https://github.com/leonardovida/duckdb-sqlalchemy/pull/260)
- Bulk inserts with execution listeners may repeat conversion or use ordinary execution. Compiling an uncached query can take longer. Python, SQLAlchemy and DuckDB requirements are unchanged. [#259](https://github.com/leonardovida/duckdb-sqlalchemy/pull/259) · [#258](https://github.com/leonardovida/duckdb-sqlalchemy/pull/258)

### Verification

- The [combined test matrix](https://github.com/leonardovida/duckdb-sqlalchemy/actions/runs/50180526775) passed all 40 jobs, including upstream SQLAlchemy, Quack, Superset and distribution tests. [Lint and type checks](https://github.com/leonardovida/duckdb-sqlalchemy/actions/runs/50180526767) also passed. [#260](https://github.com/leonardovida/duckdb-sqlalchemy/pull/260)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.5...v2.0.1.6

## [2.0.1.5](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.4...v2.0.1.5) (2026-12-17)

### Highlights

- Manage [MotherDuck Flights from GitHub](https://leonardovida.github.io/duckdb-sqlalchemy/olap.html#flights-from-github) with SQLAlchemy and trace a deployed version to the commit it came from. [#256](https://github.com/leonardovida/duckdb-sqlalchemy/pull/256)

### Features

- Check repository access with `md_list_github_installations()`. Use `md_create_flight_from_github()` or `md_update_flight_from_github()` to import source code. Config and schedule imports are opt-in. [#256](https://github.com/leonardovida/duckdb-sqlalchemy/pull/256)
- Query [Flight usage](https://leonardovida.github.io/duckdb-sqlalchemy/olap.html#flight-usage) with `md_flight_usage()`. Each row represents one run. Join on `run_id` or aggregate `flight_hours` by Flight, size or trigger. Reading usage requires query history permission. [#256](https://github.com/leonardovida/duckdb-sqlalchemy/pull/256)

### Bug Fixes

- Passing `name=` to create or rename a Flight used to raise `TypeError` before DuckDB received the statement. The dialect now binds the name as a value, including names passed through the legacy `job_name=` argument. [#256](https://github.com/leonardovida/duckdb-sqlalchemy/pull/256)

### Maintenance

- The [MotherDuck guide](https://leonardovida.github.io/duckdb-sqlalchemy/motherduck.html#duckdb-20-clients-on-motherduck) explains how older clients can read compatible columns alongside `TIMESTAMPTZ_NS` and how to check for a sequence without relying on its last value. [#256](https://github.com/leonardovida/duckdb-sqlalchemy/pull/256)

### Compatibility

- The new functions and `origin` field need an updated MotherDuck extension for DuckDB 2.0.1. Existing version queries keep their columns. Pass `include_origin=True` to `md_list_flight_versions()` or `md_get_flight_version()` to append the source details. An explicit `columns=` list takes precedence. [#256](https://github.com/leonardovida/duckdb-sqlalchemy/pull/256)

### Verification

- The [test matrix](https://github.com/leonardovida/duckdb-sqlalchemy/actions/runs/50129048210) and [lint and type checks](https://github.com/leonardovida/duckdb-sqlalchemy/actions/runs/50129048307) passed. Live MotherDuck checks used `DESCRIBE` to bind writes without changing Flights. Local tests covered usage aggregation and nested GitHub results. [#256](https://github.com/leonardovida/duckdb-sqlalchemy/pull/256)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.4...v2.0.1.5

## [2.0.1.4](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.3...v2.0.1.4) (2026-12-15)

### Highlights

- Connect Apache Superset 6.0.0 and 6.1.0 to a DuckDB server over Quack while keeping SQLAlchemy 1.4.54. Use `duckdb+quack://` for remote SQL Lab queries, dataset discovery and charts. [Superset setup](https://leonardovida.github.io/duckdb-sqlalchemy/superset.html) · [#254](https://github.com/leonardovida/duckdb-sqlalchemy/pull/254)

### Features

- The SQLAlchemy 1.4 compatibility layer uses positional `?` parameters and shares the dialect's schema inspection and transaction handling. Existing SQLAlchemy 2.x applications keep their current behavior. [#254](https://github.com/leonardovida/duckdb-sqlalchemy/pull/254)

### Bug Fixes

- Superset 6.1 can restore the current cursor description after fetching rows without breaking SQL Lab or chart queries. The driver still rejects stale metadata. [#254](https://github.com/leonardovida/duckdb-sqlalchemy/pull/254)
- Multi-row Core statements with `RETURNING` on SQLAlchemy 1.4 now collect every result in input order. This buffers the returned rows in memory. [#254](https://github.com/leonardovida/duckdb-sqlalchemy/pull/254)

### Maintenance

- Search the [documentation](https://leonardovida.github.io/duckdb-sqlalchemy/) by section, [compare Python drivers](https://leonardovida.github.io/duckdb-sqlalchemy/overview.html) and try the ORM and Parquet examples. Coding agents can use the [guide index](https://leonardovida.github.io/duckdb-sqlalchemy/llms.txt) or [full text](https://leonardovida.github.io/duckdb-sqlalchemy/llms-full.txt). [#252](https://github.com/leonardovida/duckdb-sqlalchemy/pull/252)
- The [Quack guide](https://leonardovida.github.io/duckdb-sqlalchemy/connection-urls.html#quack-remotes) explains when to keep `duckdb://` with `ATTACH` for local and remote joins and when to proxy the whole session with `duckdb+quack://`. [#253](https://github.com/leonardovida/duckdb-sqlalchemy/pull/253)

### Tooling and Release

- CI now installs the wheel alongside Superset 6.0.0, 6.1.0 and 7.0.0rc3 and exercises the REST API against a real Quack server. [#254](https://github.com/leonardovida/duckdb-sqlalchemy/pull/254)

### Compatibility

- The base package accepts SQLAlchemy 1.4.54 on Python 3.11 and 3.12. The pandas and development extras require SQLAlchemy 2.x. Install Superset core and this dialect separately because the tested Superset DuckDB extras select `duckdb-engine` and pin DuckDB below 2. [#254](https://github.com/leonardovida/duckdb-sqlalchemy/pull/254)
- Superset 7.0.0rc3 blocks DuckDB data sources by default. Its test confirms that restriction before allowing queries in a disposable app. Review deployment policy with your administrator. [#254](https://github.com/leonardovida/duckdb-sqlalchemy/pull/254)

### Verification

- The [test matrix](https://github.com/leonardovida/duckdb-sqlalchemy/actions/runs/49553507691) verified table discovery, SQL previews, synchronous SQL Lab queries, dashboard creation and a chart refresh after a server-side update. [Lint and type checks](https://github.com/leonardovida/duckdb-sqlalchemy/actions/runs/49553507668) passed. [#254](https://github.com/leonardovida/duckdb-sqlalchemy/pull/254)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.3...v2.0.1.4

## [2.0.1.3](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.2...v2.0.1.3) (2026-12-14)

### Highlights

The new `duckdb+quack://` dialect adds **proxied sessions over Quack**. Thanks to [Madhumitha Natarajan](https://github.com/Madhu94) for contributing [#249](https://github.com/leonardovida/duckdb-sqlalchemy/pull/249).

- **Run the whole session on the server.** Use [`duckdb+quack://:token@host:port/catalog`](https://leonardovida.github.io/duckdb-sqlalchemy/connection-urls.html#quack-remotes). The dialect runs `ATTACH` and `CONNECT` before SQLAlchemy starts its first transaction, so queries, schema inspection and transaction commands all run on the server.
- **Join local and remote tables.** Keep your existing `duckdb://` engine and [attach the Quack server as a catalog](https://leonardovida.github.io/duckdb-sqlalchemy/olap.html#attach-for-multi-database-analytics) without calling `CONNECT`. This non-proxied workflow was already supported and needs no URL change.

### Features

- Select a remote catalog, inspect its tables and columns, and use Core and ORM queries with typed parameters, generated keys and version checks. The new dialect opens a fresh proxied session per checkout by default. [#249](https://github.com/leonardovida/duckdb-sqlalchemy/pull/249)

### Bug Fixes

- If you issue `BEGIN` explicitly in a proxied session with `AUTOCOMMIT`, `conn.commit()` now commits on the server and restores autocommit. Redacting bound values preserves configured transient read retries. A lost session invalidates the connection. [#250](https://github.com/leonardovida/duckdb-sqlalchemy/pull/250)

### Maintenance

- The [public workarounds guide](https://leonardovida.github.io/duckdb-sqlalchemy/connection-urls.html#quack-limitations-and-workarounds) explains when native binding is used, how to recover from a lost connection and what Superset integration still requires. [#250](https://github.com/leonardovida/duckdb-sqlalchemy/pull/250)

### Tooling and Release

- The [test bench](https://leonardovida.github.io/duckdb-sqlalchemy/performance.html#quack-test-bench) runs a separate Quack server. Both SQLAlchemy 2.0 and 2.1 suites now gate merges. [#249](https://github.com/leonardovida/duckdb-sqlalchemy/pull/249) · [#250](https://github.com/leonardovida/duckdb-sqlalchemy/pull/250)

### Compatibility

- The `duckdb+quack://` dialect requires Python 3.11 or newer and DuckDB 2.0 or newer. In proxied sessions, run one statement at a time and leave `duckdb_arrow` disabled. Existing `duckdb://` and MotherDuck connections retain their previous requirements. [#249](https://github.com/leonardovida/duckdb-sqlalchemy/pull/249)
- **Server logs can contain parameter values** when the [Quack binding workaround](https://github.com/duckdb/duckdb-quack/issues/323) is active, even with `hide_parameters=True`. A certificate fingerprint requires TLS. Verify an uncertain commit before repeating a write. [#250](https://github.com/leonardovida/duckdb-sqlalchemy/pull/250)

### Verification

- The [test matrix](https://github.com/leonardovida/duckdb-sqlalchemy/actions/runs/49399862403) covers real Quack transactions, certificate pinning, server restarts, connection invalidation and installed distributions. [Lint and type checks](https://github.com/leonardovida/duckdb-sqlalchemy/actions/runs/49399862145) also passed. [#250](https://github.com/leonardovida/duckdb-sqlalchemy/pull/250)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.2...v2.0.1.3

## [2.0.1.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.1...v2.0.1.2) (2026-12-13)

### Highlights

- A single-object ORM flush now works with `duckdb_arrow=True` on the engine. SQLAlchemy receives the generated key and server defaults alongside the Arrow result. [#247](https://github.com/leonardovida/duckdb-sqlalchemy/pull/247)
- Local benchmarks against 2.0.1.1 measured 54% less time to copy 100,000 rows, 16% less time for 10,000 inserts with Arrow `RETURNING`, and 13% less time for startup. These are medians from nine fresh processes per version on macOS with DuckDB 2.0.1. Remote throughput was not measured. [Benchmark details](https://github.com/leonardovida/duckdb-sqlalchemy/pull/247)

### Bug Fixes

- Core SELECTs support Arrow tables and batches with `stream_results` or `yield_per` enabled. SQLAlchemy no longer consumes the first row before the Arrow read. [#247](https://github.com/leonardovida/duckdb-sqlalchemy/pull/247)
- Text INSERT, UPDATE, DELETE and MERGE statements report affected row counts even with surrounding comments and empty statements, including writes that start with a CTE. [#247](https://github.com/leonardovida/duckdb-sqlalchemy/pull/247)
- Bulk inserts preserve Unicode and backslashes when strings and binary values share a column, LIST item or STRUCT field. [#247](https://github.com/leonardovida/duckdb-sqlalchemy/pull/247)
- `copy_from_rows()` keeps headers out of the data when `header="false"`, preserves nulls with custom CSV quoting and delimiters, and retains embedded line breaks on Python 3.10. [#247](https://github.com/leonardovida/duckdb-sqlalchemy/pull/247)
- Repeated hours at the end of daylight saving time retain both instants when copying aware datetimes into `TIMESTAMPTZ_NS` or into `TIMESTAMPTZ` with Arrow enabled. [#247](https://github.com/leonardovida/duckdb-sqlalchemy/pull/247)

### Maintenance

- Default connections skip redundant database probes. The dialect reuses cursor metadata, avoids rescanning generated Arrow inserts and skips row ordering work when SQLAlchemy needs no sorting. Common CSV scalar values bypass unnecessary conversion checks. [#247](https://github.com/leonardovida/duckdb-sqlalchemy/pull/247)

### Tooling and Release

- The benchmark runner adds `copy_rows` and `arrow_returning` cases. Use `--no-tracemalloc` to measure elapsed time without Python allocation tracing. [#247](https://github.com/leonardovida/duckdb-sqlalchemy/pull/247)

### Compatibility

- `copy_from_rows()` raises `TypeError` with a zero-based row index for mixed positional and mapping rows, bare strings or binary rows, `None` rows and non-string inferred column names. Use one row format per call and wrap single values in one-element tuples. [#247](https://github.com/leonardovida/duckdb-sqlalchemy/pull/247)
- Batches mixing text and binary values in one field use ordinary inserts and may take longer. Review older imports for escaped text, extra header rows, literal null markers or shifted timestamps. Existing data is unchanged. [#247](https://github.com/leonardovida/duckdb-sqlalchemy/pull/247)

### Verification

- All 27 focused regression cases passed, including 24 that failed on 2.0.1.1. Read-only MotherDuck tests passed on DuckDB 1.5.6 and 2.0.1. [#247](https://github.com/leonardovida/duckdb-sqlalchemy/pull/247)
- The [test matrix](https://github.com/leonardovida/duckdb-sqlalchemy/actions/runs/49038021297) passed on Python 3.10 through 3.15, including SQLAlchemy's dialect suite and installed distribution checks. [Lint and type checks](https://github.com/leonardovida/duckdb-sqlalchemy/actions/runs/49038021313) passed.

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1.1...v2.0.1.2

## [2.0.1.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1...v2.0.1.1) (2026-12-11)

### Highlights

- MotherDuck engines can now pass tenant context to secure views when they connect. [#245](https://github.com/leonardovida/duckdb-sqlalchemy/pull/245)
- Online Alembic migrations stop before a table rebuild would silently remove triggers. [#245](https://github.com/leonardovida/duckdb-sqlalchemy/pull/245)

### Features

- Pass a string mapping such as `session_context={"tenant": "acme"}` to `create_motherduck_engine()`, or use `session_context.tenant=acme` in the URL. The engine helpers keep context out of their URL labels. [#245](https://github.com/leonardovida/duckdb-sqlalchemy/pull/245)
- Inspect triggers on DuckDB 2.0 and newer with `inspect(conn).get_triggers("orders")`. Each result includes the trigger name, timing, event and SQL definition. [#245](https://github.com/leonardovida/duckdb-sqlalchemy/pull/245)

### Bug Fixes

- Creating an autoincrement key with `schema_translate_map` works again on SQLAlchemy 2.0.59 and 2.1.10. Inserts without `RETURNING` also handle long sequence names and apostrophes in schema names. [#245](https://github.com/leonardovida/duckdb-sqlalchemy/pull/245) ([issue #244](https://github.com/leonardovida/duckdb-sqlalchemy/issues/244))
- Writes after a standalone `COMMIT`, `END`, `ROLLBACK` or `ABORT` with SQL comments or extra separators now stay in the next transaction. Previously those writes could survive a rollback. [#245](https://github.com/leonardovida/duckdb-sqlalchemy/pull/245)

### Maintenance

- Index and foreign key reflection reuse column names from the same Inspector. The schema benchmark with 50 parent and child pairs now runs six queries instead of eight. Call `clear_cache()` after schema changes. [#245](https://github.com/leonardovida/duckdb-sqlalchemy/pull/245)

### Tooling and Release

- The local test matrix and lockfile now cover SQLAlchemy 2.0.59 and 2.1.10. Runtime dependency requirements are unchanged. [#245](https://github.com/leonardovida/duckdb-sqlalchemy/pull/245)

### Compatibility

- Session context needs DuckDB 1.5.6 or newer and an up-to-date MotherDuck extension. Use one engine per context. Rotating paths with different contexts raise `ValueError`. [#245](https://github.com/leonardovida/duckdb-sqlalchemy/pull/245)
- On DuckDB 2.x, a batch rebuild of a table with triggers raises `CommandError`. Explicitly drop and recreate the triggers around the batch. Offline migrations cannot check the trigger catalog. [#245](https://github.com/leonardovida/duckdb-sqlalchemy/pull/245)

### Verification

- The [test matrix](https://github.com/leonardovida/duckdb-sqlalchemy/actions/runs/48889267625) passed across Python 3.10 through 3.15, including SQLAlchemy's dialect suite and installed distribution checks. [Lint and type checks](https://github.com/leonardovida/duckdb-sqlalchemy/actions/runs/48889267689) passed.
- Read-only MotherDuck tests passed on DuckDB 1.5.6 and 2.0.1, including two simultaneous connections with different contexts. Trigger migrations were tested on local DuckDB files. [#245](https://github.com/leonardovida/duckdb-sqlalchemy/pull/245)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.1...v2.0.1.1

## [2.0.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.0.2...v2.0.1) (2026-12-04)

### Highlights

- DuckDB 2.0.1 is tested and supported. [#242](https://github.com/leonardovida/duckdb-sqlalchemy/pull/242)
- MotherDuck accepts DuckDB 2.0.1 clients, and `duckdb-sqlalchemy[motherduck]` now installs DuckDB 2.0.1 on Python 3.11 and newer, including Python 3.15. [#242](https://github.com/leonardovida/duckdb-sqlalchemy/pull/242)
- The new `TimestampTzNs` type keeps the nanosecond precision of DuckDB 2.0 `TIMESTAMPTZ_NS` columns through reflection, table creation and Alembic. [#242](https://github.com/leonardovida/duckdb-sqlalchemy/pull/242)

### Upgrading from 2.0.0.2

The version follows the DuckDB release it supports. Constraints such as `duckdb-sqlalchemy>=2.0.0,<3` or `duckdb-sqlalchemy~=2.0.0` select this release, and four-part constraints such as `duckdb-sqlalchemy~=2.0.0.2` do not. The base dependency on `duckdb>=1.3.0,<3` is unchanged.

1. Upgrade with `pip install -U duckdb-sqlalchemy` or update the lock file.
2. MotherDuck users on Python 3.11 or newer who upgrade `duckdb-sqlalchemy[motherduck]` move from DuckDB 1.5.x to DuckDB 2.0.1. Pin `duckdb<2` next to the extra to stay on DuckDB 1.x. Do not install DuckDB 2.0.0, which MotherDuck rejects.
3. Review the [Compatibility](#compatibility) section when an application reflects `TIMESTAMPTZ_NS` columns or reads MotherDuck Flight run rows by position.

### Features

- **DuckDB 2.0.1**: DuckDB 2.0.1 joins the tested matrix on Python 3.11 to 3.15 with SQLAlchemy 2.0 and 2.1, including SQLAlchemy's own dialect test suite. [#242](https://github.com/leonardovida/duckdb-sqlalchemy/pull/242)
- **MotherDuck on DuckDB 2.0.1**: The `motherduck` extra requires `duckdb>=1.4.1,!=2.0.0,<2.0.2`, the versions MotherDuck accepts. Python 3.10 keeps DuckDB 1.5.x. The weekly MotherDuck workflow runs both the 1.5.x and 2.0.1 client lines. [#242](https://github.com/leonardovida/duckdb-sqlalchemy/pull/242)
- **`TimestampTzNs` type**: `duckdb_sqlalchemy.datatypes.TimestampTzNs` maps `TIMESTAMPTZ_NS`. Previously a reflected `TIMESTAMPTZ_NS` column became `TIMESTAMP(timezone=True)`, and re-creating the table dropped the nanoseconds. Alembic autogenerate renders the new type and adds the `duckdb_sqlalchemy.datatypes` import. [#242](https://github.com/leonardovida/duckdb-sqlalchemy/pull/242)
- **Flight metadata and run authors**: On DuckDB 2.0.1, `md_get_flight_version()` returns the Flight's `metadata` map, and `md_list_flight_runs()`, `md_get_flight_run()` and `md_run_flight()` return `started_by_id` and `started_by_name`. `md_create_flight()` and `md_update_flight()` check a `metadata` map, such as `metadata={"chart": "flowchart LR"}`, with the same rules as `config`. [#242](https://github.com/leonardovida/duckdb-sqlalchemy/pull/242)

### Compatibility

- **Reflected `TIMESTAMPTZ_NS` type**: `TIMESTAMPTZ_NS` columns reflect as `TimestampTzNs`, a subclass of `TIMESTAMP` with `timezone=True`. Alembic autogenerate with `compare_type` now reports a type change for a `TIMESTAMPTZ_NS` column declared as `DateTime(timezone=True)`, as it already does for `TIMESTAMP_NS`. Declare such columns as `TimestampTzNs`. [#242](https://github.com/leonardovida/duckdb-sqlalchemy/pull/242)
- **New Flight result columns**: The Flight run helpers and `md_get_flight_version()` return more columns on DuckDB 2.0.1. Code that unpacks these rows by position should select columns by name or pass `columns=`. [#242](https://github.com/leonardovida/duckdb-sqlalchemy/pull/242)

### Documentation

- The MotherDuck guide lists the DuckDB 2.0 limits on MotherDuck, which does not support triggers or nested schemas yet, and explains that DuckDB 1.x clients see `TIMESTAMPTZ_NS` columns in MotherDuck views, types and macros as `UNKNOWN`. [#242](https://github.com/leonardovida/duckdb-sqlalchemy/pull/242)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.0.2...v2.0.1

## [2.0.0.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.0.1...v2.0.0.2) (2026-11-25)

### Highlights

- MotherDuck connection parameters such as `connection_timeout="2 minutes"` now reach MotherDuck unchanged. Values containing spaces previously failed to connect or were applied with a `+` in place of the space. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
- Large `executemany()` INSERT operations now store the same values as smaller batches in more cases. `Decimal` values are no longer rounded when a batch falls back to pandas, and integers in text LIST items and STRUCT fields are no longer stored as `1.0`. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
- Alembic autogenerate no longer proposes dropping every table when `include_schemas=True` is set, and it no longer reports changes on every run for unchanged nested types and expression indexes. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)

### Upgrading from 2.0.0.1

This is a patch release of the 2.0 line. Existing version constraints such as `duckdb-sqlalchemy>=2.0.0,<3` or `duckdb-sqlalchemy~=2.0.0` select this release, and constraints below 2 do not. Runtime requirements are unchanged, and MotherDuck applications should continue to install `duckdb-sqlalchemy[motherduck]`.

1. Upgrade with `pip install -U duckdb-sqlalchemy` or update the lock file.
2. Review the [Compatibility](#compatibility) section when an application performs any of the following actions:
   - builds MotherDuck database strings with `append_query_to_database()` or passes percent-encoded values to the MotherDuck engine helpers
   - sends raw `ROLLBACK`, `ABORT`, `END` or `COMMIT TRANSACTION` statements through `exec_driver_sql()` or `text()`
   - reads the Arrow result of a multi-row `INSERT ... RETURNING` with `duckdb_arrow=True`
   - reflects constraints again with the same `Inspector` after changing them
3. Run `alembic revision --autogenerate` once and review the result. Comparisons that previously reported unchanged nested types or expression indexes no longer do so.

### Bug Fixes

- **MotherDuck and Engine Configuration**
  - **MotherDuck connection parameters**: Previously, MotherDuck connection parameters containing spaces or other special characters reached MotherDuck modified because the dialect percent-encoded values that MotherDuck reads literally. For example, `connection_timeout="2 minutes"` was sent as `2+minutes` and failed to connect, and `dbinstance_inactivity_ttl="1 hour"` was applied as `1+hour`. Parameter values are now written to the `md:` database string unchanged. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
  - **`create_engine_from_paths()` settings and tokens**: Previously, `create_engine_from_paths()` doubled every `%` in extension settings applied with `SET`, such as `s3_endpoint`, and kept a token embedded in the database of a `URL` object in `engine.url`. Extension settings now retain their values, and `engine.url` no longer contains the token. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
- **Bulk Inserts**
  - **Pandas DataFrame fallback in `executemany()`**: Previously, a large `executemany()` INSERT that fell back to a pandas DataFrame (which occurs when Arrow cannot hold a value, such as an integer beyond int64, or when only pandas is installed) could round `Decimal` values or fail. DuckDB typed each column of Python objects from a sample of 1,000 rows, so a `Decimal` with a wider scale outside the sample was rounded and a HUGEINT value outside the sample raised "Value out of range". DuckDB now analyzes every row of the batch. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
  - **Mixed values in text LIST and STRUCT columns**: Previously, a large INSERT stored `1` and `True` as `1.0` in a LIST item or STRUCT field of a text column when other rows held floats in the same field. These batches now use the ordinary insert path and store the same values as smaller batches. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
- **Transactions, Connections, and Arrow Results**
  - **Raw transaction control statements**: Previously, a raw `COMMIT TRANSACTION`, `END`, `ROLLBACK` or `ABORT` statement sent through `exec_driver_sql()` or `text()` ended the DuckDB transaction without SQLAlchemy knowing, causing later writes to commit immediately and `rollback()` to have no effect. These statements, with or without `WORK` or `TRANSACTION`, now end the transaction and begin the next one, as a raw `COMMIT` already did. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
  - **Multi-row `INSERT ... RETURNING` with `duckdb_arrow=True`**: Previously, a multi-row `INSERT ... RETURNING` executed with `duckdb_arrow=True` raised `OverflowError` for HUGEINT and large UBIGINT values after the rows were written, and its Arrow column types depended on the number of rows. The Arrow result now uses DuckDB's column types. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
  - **Textual DML `Count` rows with `duckdb_arrow=True`**: Previously, reading the `Count` row of a textual INSERT, UPDATE or DELETE with `duckdb_arrow=True` raised `NotImplementedError`. The result is now returned as a BIGINT `Count` column. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
  - **Connection invalidation on DuckDB 2.0**: Previously, on DuckDB 2.0, an error such as attaching a database file that is already attached could invalidate the connection when the file path contained a word such as "socket" or "timeout", which caused data loss for a `:memory:` database. Only a plain `OperationalError` is now checked for disconnect messages. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
  - **DBAPI connection attribute lookups**: Previously, looking up an attribute of the DBAPI connection, as `hasattr()` does, read the rest of an open result into memory and closed an open Arrow batch reader. The result is now buffered only when a method is called. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
- **Alembic**
  - **Autogenerate with `include_schemas=True`**: Previously, Alembic autogenerate with `include_schemas=True` compared the current schema twice and proposed dropping every table in that schema. Each schema is now compared once. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
  - **Nested types and expression indexes**: Previously, Alembic autogenerate reported a type change on every run for unchanged `Struct`, `Map`, `Union` and `FixedArray` columns with members such as `String(50)` or `Float(24)`, and it dropped and re-created unchanged expression indexes on every run. Both are now compared correctly. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
  - **Column and batch operations**: Previously, `op.add_column()` with `nullable=False` failed on DuckDB 1.x and on DuckDB 2.x for a table with an index, Alembic batch operations failed on tables with generated columns, and `op.drop_column()` failed when the column was used in an expression index. These operations now succeed. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)

### Compatibility

- **MotherDuck parameter encoding**: `append_query_to_database()` and the MotherDuck engine helpers no longer percent-encode parameter values, and `append_query_to_database()` writes Boolean values as `true` and `false`. A parameter key or value that contains `&` or `#`, or a key that contains `=`, now raises `ValueError` because MotherDuck cannot read it. Applications should pass literal values without those characters rather than percent-encoded strings. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
- **Connection state after failed pandas bulk INSERTs**: Bulk INSERT operations set `pandas_analyze_sample` on the connection for the duration of a pandas DataFrame INSERT and restore the previous value afterward. When such an INSERT fails inside a transaction, the larger value remains on that connection and makes later pandas scans on it slower. Applications should account for slower subsequent pandas scans on a connection after a failed pandas DataFrame INSERT inside a transaction. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
- **Insert path for mixed-type text LIST and STRUCT columns**: Batches whose text LIST items or STRUCT fields mix integers or Booleans with floats now use the ordinary insert path and insert more slowly, while LIST and STRUCT columns whose members are all numeric keep the fast path. Applications that depend on bulk insert speed should avoid mixing integers or Booleans with floats in text LIST items or STRUCT fields. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
- **Raw `ROLLBACK` under `isolation_level="AUTOCOMMIT"`**: With `isolation_level="AUTOCOMMIT"`, a raw `ROLLBACK` without an active transaction no longer raises "no transaction is active" and instead does nothing, as a raw `COMMIT` already did. A transaction started with a raw `BEGIN` is still committed or rolled back. Applications that expect an error from a raw `ROLLBACK` outside an active transaction should adjust their error handling. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
- **Arrow results for multi-row `INSERT ... RETURNING`**: The Arrow result of a multi-row `INSERT ... RETURNING` with `duckdb_arrow=True` no longer contains the sentinel column that SQLAlchemy adds for sorting, and its pages run as DuckDB relations on every DuckDB version. Applications that read the sentinel column from it should add the column to `returning()`. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
- **`Inspector` constraint caching**: An `Inspector` now reads the primary key, foreign key, unique and check constraints of reflected tables in one query and caches them. Applications that change constraints and reflect them again with the same `Inspector` should call `Inspector.clear_cache()` or create a new `Inspector`. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
- **Table recreation in Alembic `op.add_column()`**: Alembic `op.add_column()` with `nullable=False` now recreates the table on DuckDB 1.x, and on DuckDB 2.x for a table with an index, as `op.drop_column()` already does for such tables. Offline (`--sql`) scripts are unchanged. Users should plan for table recreation when applying `nullable=False` column additions on those DuckDB versions. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)

### Maintenance

- Large INSERT operations with LIST or STRUCT columns without a floating-point field now skip a precision scan that only applies to floating-point fields. Inserting 200,000 rows with such a column takes 8 to 31 percent less time. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
- Reflecting 200 tables one at a time now runs 1,598 statements instead of 2,198, and `MetaData.reflect()` runs 9 statements instead of 12. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)
- The configuration guide now states that the default pool for `:memory:` keeps connections for five threads and that `pool_size` raises the limit. [#239](https://github.com/leonardovida/duckdb-sqlalchemy/pull/239)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.0.1...v2.0.0.2

## [2.0.0.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.0...v2.0.0.1) (2026-11-25)

### Highlights

- Results executed with `duckdb_arrow=True` can be used in a `with` block, which closes the result on exit. [#237](https://github.com/leonardovida/duckdb-sqlalchemy/pull/237)
- `Map` columns accept SQL expressions as keys, and Alembic autogenerate writes migrations for DuckDB-specific types that run without manual edits. [#237](https://github.com/leonardovida/duckdb-sqlalchemy/pull/237)

### Upgrading from 2.0.0

This is a patch release of the 2.0 line. Constraints such as `duckdb-sqlalchemy>=2.0.0,<3` or `duckdb-sqlalchemy~=2.0.0` select it, and constraints below 2 do not. Runtime requirements are unchanged, and MotherDuck applications should continue to install `duckdb-sqlalchemy[motherduck]`.

1. Upgrade with `pip install -U duckdb-sqlalchemy` or update the lock file.
2. Review the [Compatibility](#compatibility) items when the application reads table or view names through a SQLAlchemy `Inspector`.

### Bug Fixes

- A `with` statement on a result executed with `duckdb_arrow=True` raised `TypeError` because `DuckDBArrowResult` did not support the context manager protocol. `DuckDBArrowResult` now implements `close()`, `__enter__()` and `__exit__()`, and the result is closed when the block exits. [#237](https://github.com/leonardovida/duckdb-sqlalchemy/pull/237)
- Indexing a `Map` column with a SQL expression, such as `table.c.attrs[table.c.key]`, raised `ArgumentError` because only Python values were accepted as keys. Columns, `bindparam()` and SQL functions are now accepted. An untyped `bindparam()` key uses the declared key type, and the extracted value uses the declared value type. [#237](https://github.com/leonardovida/duckdb-sqlalchemy/pull/237)
- Alembic autogenerate rendered `duckdb_sqlalchemy.datatypes` types such as `UInt8`, `HugeInteger`, `TimestampNs`, `TimeNs`, `Variant` and `Geometry`, and `ARRAY` columns of them, without adding `import duckdb_sqlalchemy.datatypes`. The generated migration failed with `NameError` until it was edited. The import is now added to the migration. [#237](https://github.com/leonardovida/duckdb-sqlalchemy/pull/237)

### Compatibility

- `Inspector.get_table_names()` no longer returns tables that DuckDB marks as internal, which matches `get_view_names()` and bulk reflection. Applications that need such tables should query `duckdb_tables()` directly. [#237](https://github.com/leonardovida/duckdb-sqlalchemy/pull/237)
- `Inspector.get_view_names()` caches its result for the lifetime of the `Inspector`, as `get_table_names()` already did. Applications that create or drop views and then list them with the same `Inspector` should call `Inspector.clear_cache()` or create a new `Inspector`. [#237](https://github.com/leonardovida/duckdb-sqlalchemy/pull/237)

### Maintenance

- Bulk inserts above `duckdb_copy_threshold` read each column once to check it and build its Arrow array, and `int` values bound to integer, numeric and float columns skip the `Decimal` check. Both changes reduce Python overhead per row. [#237](https://github.com/leonardovida/duckdb-sqlalchemy/pull/237)
- The documentation covers `FixedArray`, `TimestampNs`, `TimeNs`, `Variant`, `Geometry`, `Map` expression keys, closing Arrow results, `RETURNING` row counts, nested `Enum` reflection and `pragma_storage_info` on DuckDB 2.0, and its internal links are fixed. [#237](https://github.com/leonardovida/duckdb-sqlalchemy/pull/237)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v2.0.0...v2.0.0.1

## [2.0.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.11...v2.0.0) (2026-11-17)

### Highlights

- DuckDB 2.0 is supported. The package requires `duckdb>=1.3.0,<3`, and a plain installation on Python 3.11 or newer resolves DuckDB 2.x. [#235](https://github.com/leonardovida/duckdb-sqlalchemy/pull/235)
- MotherDuck does not accept DuckDB 2.x clients. The new `motherduck` extra installs a DuckDB version that MotherDuck accepts. [#235](https://github.com/leonardovida/duckdb-sqlalchemy/pull/235)
- On DuckDB 2.0, `duckdb_arrow=True` results are read as Arrow without the extra copy of the rows that DuckDB 2.0 adds to DB-API results, and `result.batches()` streams. [#234](https://github.com/leonardovida/duckdb-sqlalchemy/pull/234)

### Upgrading from 1.5.6.11

The version number follows the supported DuckDB line, which is now 2.0. Constraints that stay below 2, such as `duckdb-sqlalchemy<2` or `duckdb-sqlalchemy~=1.5.6`, do not select this release. The dialect API has no removals, and DuckDB 1.3.0 and newer remain supported.

1. Change the constraint so that it allows 2.0.0, for example `duckdb-sqlalchemy>=2.0.0,<3`.
2. Decide which DuckDB line the application uses.
   - Applications that connect to MotherDuck should depend on `duckdb-sqlalchemy[motherduck]`, which requires `duckdb>=1.4.1,<2`, or keep their own `duckdb<2` pin.
   - Applications that should stay on DuckDB 1.x for another reason should pin `duckdb<2`.
   - Other applications on Python 3.11 or newer receive DuckDB 2.x.
3. Upgrade with `pip install -U duckdb-sqlalchemy` or update the lock file, and review the resolved `duckdb` version before deploying.
4. Review the changes below when the application runs on DuckDB 2.x.
   - Read the [DuckDB 2.0 notes](https://leonardovida.github.io/duckdb-sqlalchemy/types-and-caveats.html#duckdb-20) for the behavior of DuckDB 2.0 itself. A database file created by DuckDB 2.0 does not open in DuckDB 1.x, so a return to DuckDB 1.x requires an export of such a file.
   - Read the [Compatibility](#compatibility) items on `duckdb_arrow=True` results and on Arrow methods of a DBAPI cursor.

### Features

- DuckDB 2.0 is supported. The package requires `duckdb>=1.3.0,<3`, and the full test suite runs on DuckDB 1.x and 2.x in hosted CI. DuckDB 2.x requires Python 3.11 or newer, so Python 3.10 environments keep DuckDB 1.x. [#235](https://github.com/leonardovida/duckdb-sqlalchemy/pull/235)
- Python 3.15 is supported with DuckDB 2.x. DuckDB 1.x publishes no wheels for Python 3.15. [#235](https://github.com/leonardovida/duckdb-sqlalchemy/pull/235)
- The `motherduck` extra installs a DuckDB version that MotherDuck accepts: `pip install "duckdb-sqlalchemy[motherduck]"` requires `duckdb>=1.4.1,<2`. [#235](https://github.com/leonardovida/duckdb-sqlalchemy/pull/235)
- On DuckDB 2.0, statements executed with `duckdb_arrow=True` run as DuckDB relations, so `result.arrow` and `result.batches()` read Arrow data without the extra copy and the warning that DuckDB 2.0 adds to DB-API results. `result.batches()` streams again instead of reading the whole result before the first batch. DuckDB 1.x is unaffected. [#234](https://github.com/leonardovida/duckdb-sqlalchemy/pull/234)

### Compatibility

- A plain installation on Python 3.11 or newer now resolves DuckDB 2.x where it previously resolved DuckDB 1.5.x. MotherDuck does not accept DuckDB 2.x clients and rejects their connections with an error that asks for a downgrade. Applications that connect to MotherDuck should install `duckdb-sqlalchemy[motherduck]` or keep their own `duckdb<2` pin. See the [MotherDuck guide](https://leonardovida.github.io/duckdb-sqlalchemy/motherduck.html#duckdb-versions). [#235](https://github.com/leonardovida/duckdb-sqlalchemy/pull/235)
- On DuckDB 2.0, Arrow methods called on a DBAPI cursor without `duckdb_arrow=True`, such as `result.cursor.to_arrow_table()`, emit DuckDB's warning about an extra copy of the rows. Execute the statement with `duckdb_arrow=True` to avoid the copy. [#235](https://github.com/leonardovida/duckdb-sqlalchemy/pull/235)
- On DuckDB 2.0, a statement that only reads and is executed with `duckdb_arrow=True` runs when its result is first read. Runtime errors such as a failed conversion are raised by `result.arrow` or `result.batches()` as the SQLAlchemy error that `execute()` raises on DuckDB 1.x, and opt-in transient-error retries do not cover that read. A result that is never read does not run its statement. Fetching rows from such a result reads the whole result into Python rows first, and `fetch_df_chunk()` on its DBAPI cursor raises `NotImplementedError`. Applications should set `duckdb_arrow` on the statements that are read as Arrow and not on the whole engine when other results are large. See [breaking and behavior changes](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/docs/breaking-changes.md). [#234](https://github.com/leonardovida/duckdb-sqlalchemy/pull/234)

### Maintenance

- Hosted CI runs every test job on the latest DuckDB 1.x and 2.x, and the `nox` matrix adds DuckDB 2.0.0 and Python 3.15. The weekly MotherDuck workflow installs the `motherduck` extra. [#235](https://github.com/leonardovida/duckdb-sqlalchemy/pull/235)
- The documentation describes the supported DuckDB range, the `motherduck` extra and the behavior of DuckDB 2.0 that applications can notice. [#235](https://github.com/leonardovida/duckdb-sqlalchemy/pull/235)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.11...v2.0.0

## [1.5.6.11](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.10...v1.5.6.11) (2026-11-17)

### Highlights

- A column can name the sequence behind its autoincrement primary key with `duckdb_sequence_name`, so a model shared with PostgreSQL keeps one sequence name on both databases. [#229](https://github.com/leonardovida/duckdb-sqlalchemy/pull/229)
- A raw call on a DBAPI cursor no longer cuts short a SQLAlchemy result that is still being read on the same connection. [#230](https://github.com/leonardovida/duckdb-sqlalchemy/pull/230)
- The dialect handles results that were closed or dropped before they were fully read on DuckDB 2.0. The package still requires `duckdb<2`. [#230](https://github.com/leonardovida/duckdb-sqlalchemy/pull/230)

### Upgrading from 1.5.6.10

1.5.6.11 is a maintenance release on the 1.5.6 line, so constraints such as `duckdb-sqlalchemy~=1.5.6.10` select it. Dependency requirements are unchanged.

1. Upgrade with `pip install -U duckdb-sqlalchemy` or update the lock file.
2. Review the Compatibility item below if the application calls methods on a DBAPI cursor directly. See [breaking and behavior changes](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/docs/breaking-changes.md) for the full entry.

### Features

- `Column(..., duckdb_sequence_name="seq_users")` names the sequence the dialect creates for an autoincrement integer primary key, including one declared with `Identity()`, instead of `<table>_<column>_seq`. A model can therefore use the same sequence name on DuckDB as the `SEQUENCE NAME` of its PostgreSQL identity column. [#229](https://github.com/leonardovida/duckdb-sqlalchemy/pull/229)
  - The sequence is created in the schema of the table and dropped with the table. Inserts without `RETURNING` draw from it.
  - It is created without `IF NOT EXISTS`, so creating the table fails if a sequence of that name exists, instead of adopting one that another table may use.
  - The name is a plain sequence name. A dotted value such as `app.seq_users` is not split into a schema and a name.
  - Alembic batch recreates with `copy_from` keep it. Alembic's `op.drop_table` cannot tell which sequence to drop, so a downgrade must drop it with `op.execute`.
  - The option raises `CompileError` on a column that is not an autoincrement integer primary key.
  - The [types and caveats guide](https://leonardovida.github.io/duckdb-sqlalchemy/types-and-caveats.html) describes the option, including its use on reflected tables. [#232](https://github.com/leonardovida/duckdb-sqlalchemy/pull/232)

### Bug Fixes

- A raw call on a DBAPI cursor, such as `connection.connection.cursor().register(...)`, no longer cuts short a SQLAlchemy result that is still being read on the same connection. On DuckDB 1.x the open result silently lost every row after its current 2048-row vector. The unread rows are now buffered first, as they already are for calls on `connection.driver_connection`. [#230](https://github.com/leonardovida/duckdb-sqlalchemy/pull/230) [#232](https://github.com/leonardovida/duckdb-sqlalchemy/pull/232)
- On DuckDB 2.0, `exec_driver_sql("register", ...)`, a large `executemany` INSERT, `insert_from_arrow` and `register()` or `sql()` calls on `connection.driver_connection` failed with "connection has an unfinished result" when an earlier result on the same connection had been closed or dropped after only part of it was read. The dialect now discards a result that no cursor can read any more before these calls. DuckDB 2.0 remains outside the supported range of this package until the `duckdb<2` requirement is lifted. [#230](https://github.com/leonardovida/duckdb-sqlalchemy/pull/230)

### Compatibility

- Raw calls on a DBAPI cursor that can run SQL, such as `register()`, `sql()` or `read_parquet()`, now count as a statement in the current transaction, as calls on `connection.driver_connection` already do. A later transient-error retry in that transaction is declined and raises the original error. `commit()`, `rollback()` and `begin()` on a DBAPI cursor are unchanged. No change is required. See [breaking and behavior changes](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/docs/breaking-changes.md). [#230](https://github.com/leonardovida/duckdb-sqlalchemy/pull/230) [#232](https://github.com/leonardovida/duckdb-sqlalchemy/pull/232)
- The `duckdb>=1.3.0,<2` requirement is unchanged, so DuckDB 2.0 is still not installed with this release. [#228](https://github.com/leonardovida/duckdb-sqlalchemy/issues/228)

### Maintenance

- Hosted CI runs the full test suite on DuckDB 2.0.0 in a required job, in addition to the supported DuckDB 1.x versions. [#230](https://github.com/leonardovida/duckdb-sqlalchemy/pull/230)
- The weekly MotherDuck integration workflow fails when the `MOTHERDUCK_TOKEN` secret is not configured. It previously passed without running any test. It installs a DuckDB version that MotherDuck accepts unless `MOTHERDUCK_DUCKDB_VERSION` selects one. [#231](https://github.com/leonardovida/duckdb-sqlalchemy/pull/231)
- The `nox` test matrix uses SQLAlchemy 2.0.58 and 2.1.9 in place of 2.0.52 and 2.1.1. [#231](https://github.com/leonardovida/duckdb-sqlalchemy/pull/231)
- The benchmark job adds a table of timings and peak memory against the baseline commit to its run summary. The table is informational and does not fail the job. [#231](https://github.com/leonardovida/duckdb-sqlalchemy/pull/231)
- The configuration guide states that a plain `:memory:` database is private to the thread that opened it, and recommends a named in-memory database or a file when threads share data. It previously said every connection sees the same database. [#226](https://github.com/leonardovida/duckdb-sqlalchemy/pull/226)
- The documentation lists every execution option in one table, every case in which a large INSERT uses the ordinary insert path, and the `Inspector` cache. The documentation index and `llms.txt` describe each guide. [#226](https://github.com/leonardovida/duckdb-sqlalchemy/pull/226)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.10...v1.5.6.11

## [1.5.6.10](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.9...v1.5.6.10) (2026-11-09)

### Highlights

- Large INSERTs no longer store booleans as `1.0` or `0.0` in text columns that also receive floats. [#225](https://github.com/leonardovida/duckdb-sqlalchemy/pull/225)
- Reflection sends fewer catalog queries, which shortens `MetaData.reflect()` on MotherDuck and on databases with many attached catalogs. [#225](https://github.com/leonardovida/duckdb-sqlalchemy/pull/225)

### Features

- Reflection resolves the tables and views of a schema once per `Inspector` instead of once for each kind of metadata. `MetaData.reflect()` on 20 tables takes 10 statements instead of 24. [#225](https://github.com/leonardovida/duckdb-sqlalchemy/pull/225)
- `FixedArray` columns whose items need no conversion, such as `FixedArray(Float, n)` embeddings, are read without converting each item in Python. [#225](https://github.com/leonardovida/duckdb-sqlalchemy/pull/225)

### Bug Fixes

- An `executemany` INSERT that reached `duckdb_copy_threshold` and stored both `float` and `bool` values in a text column wrote the booleans as `1.0` or `0.0`. Such batches now use the ordinary insert path and store `true` or `false`, as smaller batches do. [#225](https://github.com/leonardovida/duckdb-sqlalchemy/pull/225)

### Compatibility

- Batches that mix `float` and `bool` values in a non-numeric column may insert more slowly. Existing rows are not rewritten. Applications that wrote such batches with earlier versions should review the stored text values. See [breaking and behavior changes](docs/breaking-changes.md). [#225](https://github.com/leonardovida/duckdb-sqlalchemy/pull/225)
- An `Inspector` keeps the tables and views it resolved, so it can still report a table or view that was dropped or replaced while it was in use. Applications should call `Inspector.clear_cache()` or create a new `Inspector` after DDL, as SQLAlchemy already requires for its own cached methods. [#225](https://github.com/leonardovida/duckdb-sqlalchemy/pull/225)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.9...v1.5.6.10

## [1.5.6.9](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.8...v1.5.6.9) (2026-11-09)

### Highlights

- The README and the MotherDuck guide state which DuckDB versions MotherDuck accepts. MotherDuck no longer accepts connections from DuckDB 1.3 clients. [#224](https://github.com/leonardovida/duckdb-sqlalchemy/pull/224)
- The publishing workflow waits for PyPI to list a new release before it verifies the release and creates the GitHub release. [#224](https://github.com/leonardovida/duckdb-sqlalchemy/pull/224)

### Compatibility

- MotherDuck has ended support for DuckDB 1.3 clients and rejects their connections. duckdb-sqlalchemy still supports DuckDB 1.3 for local databases. Applications that connect to MotherDuck should install DuckDB 1.4.1 or newer, up to 1.5.6, for example with `pip install -U "duckdb>=1.4.1,<2"`. The [MotherDuck guide](https://leonardovida.github.io/duckdb-sqlalchemy/motherduck.html#duckdb-versions) links to the supported range for each region. [#224](https://github.com/leonardovida/duckdb-sqlalchemy/pull/224)
- DuckDB 2.0.0, released on October 21, 2026, is not supported by MotherDuck or by this release. The `duckdb<2` requirement is unchanged. [#224](https://github.com/leonardovida/duckdb-sqlalchemy/pull/224)

### Maintenance

- The publishing workflow retries the installation of a newly published wheel for up to five minutes. The 1.5.6.8 check ran before the PyPI index listed the release, so the GitHub release and tag for 1.5.6.8 were created later by rerunning the failed jobs. [#224](https://github.com/leonardovida/duckdb-sqlalchemy/pull/224)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.8...v1.5.6.9

## [1.5.6.8](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.7...v1.5.6.8) (2026-11-02)

### Highlights

- Transactions stay usable on DuckDB 2.0 after a failed `begin_nested()` call or a partly read Arrow reader, so pooled connections no longer lose earlier changes or fail with "connection has an open result". [#220](https://github.com/leonardovida/duckdb-sqlalchemy/pull/220)
- More SQLAlchemy constructs compile to valid DuckDB SQL, including `bitwise_xor`, `tablesample`, `fetch(percent=True)` and named ENUMs inside nested types, and STRUCT fields and MAP keys can be selected with their declared types. [#222](https://github.com/leonardovida/duckdb-sqlalchemy/pull/222)
- The MotherDuck examples and guides cover reader pools, concurrent writer processes and deploying Dives from Python. [#221](https://github.com/leonardovida/duckdb-sqlalchemy/pull/221)

### Upgrading from 1.5.6.7

1.5.6.8 is a maintenance release on the 1.5.6 line, so constraints such as `duckdb-sqlalchemy~=1.5.6.7` select it. It contains behavior changes that some applications notice.

1. Upgrade with `pip install -U duckdb-sqlalchemy` or update the lock file.
2. Read partly consumed Arrow readers to the end before running the next statement on the same connection.
3. Run Alembic autogenerate and review the generated migration before applying it. Unsigned integer columns and named ENUMs inside nested columns no longer produce type changes.
4. Check the Compatibility items below, and see [breaking and behavior changes](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/docs/breaking-changes.md) for the full list.

### Features

- `Struct` columns support `column["field"]` and `Map` columns support `column[key]`. The expression returns the declared field or value type, so result processors such as `Numeric`, `Enum` and `Uuid` apply, and it can be filtered and aggregated. Field names match case-insensitively, as in DuckDB. [#222](https://github.com/leonardovida/duckdb-sqlalchemy/pull/222)
- `copy_to_parquet` accepts a `Table` or a table name such as `"analytics.events"` and exports the whole table. [#222](https://github.com/leonardovida/duckdb-sqlalchemy/pull/222)

### Bug Fixes

- `Connection.begin_nested()` and `Session.begin_nested()` raise `ProgrammingError` without sending `SAVEPOINT` to DuckDB, so the outer transaction keeps its changes. DuckDB 2.0 aborts the whole transaction when a statement fails, so earlier releases lost every change made before the `begin_nested()` call on DuckDB 2.0. [#220](https://github.com/leonardovida/duckdb-sqlalchemy/pull/220)
- A partly read Arrow reader from `result.cursor.to_arrow_reader()` is closed when the connection runs its next statement, commits, rolls back or returns to the pool. On DuckDB 2.0 such a reader previously made every later statement, including the pool's reset rollback, fail with "connection has an open result". [#220](https://github.com/leonardovida/duckdb-sqlalchemy/pull/220)
- `column.bitwise_xor(other)` compiles to DuckDB's `xor(a, b)`. It previously rendered PostgreSQL's `#` operator, which DuckDB rejects with a syntax error. [#222](https://github.com/leonardovida/duckdb-sqlalchemy/pull/222)
- `tablesample(table, n)` samples `n` percent and compiles to `TABLESAMPLE system(n PERCENT)`, with the sample size and `seed` rendered as constants. It previously failed because DuckDB accepts only constants there, and DuckDB reads a bare number as a row count. [#222](https://github.com/leonardovida/duckdb-sqlalchemy/pull/222)
- `select(...).fetch(n, percent=True)` compiles to `LIMIT n PERCENT`. It previously failed with a DuckDB syntax error. `fetch(n, with_ties=True)` raises `CompileError`, because DuckDB has no equivalent. [#222](https://github.com/leonardovida/duckdb-sqlalchemy/pull/222)
- `metadata.create_all()` creates a named `Enum` used inside a `Struct`, `Map`, `Union` or `FixedArray` column, as it already did for `ARRAY(Enum(...))`, and `drop_all()` drops it. Creating such a table previously failed with "Type with name ... does not exist". [#222](https://github.com/leonardovida/duckdb-sqlalchemy/pull/222)
- STRUCT, MAP and UNION columns with an ENUM member reflect as `Struct`, `Map` and `Union` types whose ENUM members carry their labels. They previously reflected as `NullType`, so a reflected table could not be recreated with its nested columns. [#222](https://github.com/leonardovida/duckdb-sqlalchemy/pull/222)
- Alembic autogenerate no longer reports `modify_type` for `UInt8`, `UInt16`, `UInt32`, `UInt64` and `VarInt` columns, which DuckDB stores as `UTINYINT`, `USMALLINT`, `UINTEGER`, `UBIGINT` and `BIGNUM`. It also no longer reports a named `Enum` inside a `Struct`, `Map`, `FixedArray` or `ARRAY` column as changed. A change to the ENUM labels is still detected. [#222](https://github.com/leonardovida/duckdb-sqlalchemy/pull/222)
- Indexing a `FixedArray` column no longer emits an `SADeprecationWarning` about `operator_classes` on SQLAlchemy 2.1. [#222](https://github.com/leonardovida/duckdb-sqlalchemy/pull/222)

### Compatibility

- `select(...).with_for_update()` is ignored, as on SQLite, instead of failing with "SELECT locking clause is not supported". DuckDB has no row locks and reports conflicting writes from concurrent transactions with a `TransactionException`. Applications that relied on the error to detect unsupported locking should check for DuckDB explicitly. [#222](https://github.com/leonardovida/duckdb-sqlalchemy/pull/222)
- Code that checked for `NullType` on reflected STRUCT, MAP or UNION columns with ENUM members receives the nested type instead. [#222](https://github.com/leonardovida/duckdb-sqlalchemy/pull/222)
- Reading a partly read Arrow reader from `result.cursor.to_arrow_reader()` after the connection has run another statement raises `pyarrow.ArrowInvalid` on every DuckDB version. Earlier releases ended such a reader early without an error on DuckDB 1.x. Read the reader to the end, or call `read_all()`, before running the next statement. [#220](https://github.com/leonardovida/duckdb-sqlalchemy/pull/220)

### Maintenance

- The types guide documents that DuckDB binds a `Decimal` that needs more than 38 digits, including a value below 1 with 38 fractional digits, as `DOUBLE`, and shows how to pass such a value exactly. The exact decimal division property test no longer generates such values. [#222](https://github.com/leonardovida/duckdb-sqlalchemy/pull/222)
- The MotherDuck examples cover current workloads. They show reader pools on read scaling replicas, several processes writing one database with retries for conflicting updates, and deploying Dives from Python with versions and a release status. Each example creates and drops its own database. The attach mode, Arrow read, multi-instance pool, queue pool and per-user read scaling scripts are replaced by these examples, and `sqlalchemy_example.py` is now `local_quickstart.py`. [#221](https://github.com/leonardovida/duckdb-sqlalchemy/pull/221)
- A new MotherDuck Dives guide covers the component contract, deployment from Python, versions, embedding and the helper reference. The MotherDuck guide adds a connection pattern chooser and sections on reader pools, fresh reads after a write, multiple writer processes and one Duckling per tenant. It also states that only a read scaling token makes reader connections read-only, since `access_mode=read_only` does not block writes made with a read-write token. [#221](https://github.com/leonardovida/duckdb-sqlalchemy/pull/221)
- Internal planning documents, the roadmap, the SEO checklist and a benchmark snapshot are no longer part of the repository. [#221](https://github.com/leonardovida/duckdb-sqlalchemy/pull/221)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.7...v1.5.6.8

## [1.5.6.7](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.6...v1.5.6.7) (2026-10-30)

### Highlights

- Reflected indexes, foreign keys, generated columns and mixed-case schemas recreate correctly, and Alembic autogenerate stops reporting spurious string default and VARCHAR changes. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- Bulk inserts, COPY helpers and typed binds keep values intact in more cases, including datetimes mixed with dates, positive-exponent Decimals and NumPy arrays. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- Connection errors no longer echo MotherDuck tokens, and several transaction and result lifecycle errors no longer leave pooled connections in a broken state. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)

### Upgrading from 1.5.6.6

1.5.6.7 is a maintenance release on the 1.5.6 line, so constraints such as `duckdb-sqlalchemy~=1.5.6.6` select it. It contains behavior changes that some applications notice.

1. Upgrade with `pip install -U duckdb-sqlalchemy` or update the lock file.
2. Replace DuckDB URLs that contain a host, port, user name or password with `duckdb:///<database>`, and add the `md:` prefix to databases passed to `MotherDuckURL` or `create_motherduck_engine`.
3. Run Alembic autogenerate and review the generated migration before applying it. Reflected index and foreign key names now follow the catalog spelling.
4. Check the Compatibility items below, and see [breaking and behavior changes](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/docs/breaking-changes.md) for the full list.

### Bug Fixes

- Connection `TypeError` messages no longer include config values such as `motherduck_token`. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- Raw Arrow readers taken from `result.cursor` no longer make later statements and commits fail with "result closed". [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- A commit that fails because an Arrow batch reader is still open rolls back, so the next pool checkout no longer fails with "cannot start a transaction within a transaction". [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- Transient-error retries report a fetch error of an earlier partly read result instead of retrying the new statement and truncating the earlier result. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- Write conflicts on tables whose names contain words such as `timeout` no longer invalidate the connection. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- `register` no longer returns the previous statement's rows, and `duckdb_arrow=True` works for executemany `INSERT ... RETURNING`. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- A raw `COMMIT` inside a transaction keeps later writes transactional. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- `preload_extensions` accepts a single extension name, and repeated URL query keys such as `extension_directories` reach DuckDB as lists. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- `read_parquet` and `read_csv` accept any iterable of paths, and `table_function` passes column type mappings to DuckDB. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- Large `executemany` INSERTs no longer truncate datetimes to midnight when a column, LIST item or STRUCT field also contains `date` values. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- Integer and UNION columns store Decimal values with a positive exponent, such as `Decimal("1E+2")`, at their full value. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- `FixedArray` and `ARRAY` columns accept NumPy arrays of any numeric dtype, such as float32 embeddings. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- MAP values with LIST, STRUCT or MAP keys can be inserted in the `{"key": [...], "value": [...]}` shape in which they are fetched. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- `copy_from_rows` stores strings with backslashes or quotes unchanged when `escape` differs from `quote`, stores aware datetimes as a regular INSERT does, and writes pandas `NA` and `NaT` as NULL. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- `insert_from_arrow` loads Arrow columns whose names differ only in case into their own target columns. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- Reflected indexes and foreign keys recreate correctly when the DDL spelled names in a different case than the table definition. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- Reflection finds schemas, attached databases and sequences regardless of case. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- `Computed` columns can be created, and generated columns reflect with their expression. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- Tables reflected with an autoincrement primary key can be created in a new database. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- Decimal literals keep full precision when rendered inline or used as server defaults. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- Alembic autogenerate no longer reports changes for plain string server defaults or for `Text`, `CHAR` and `String(n)` columns. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)

### Compatibility

- DuckDB URLs with a host, port, user name or password raise `ArgumentError`. Use `duckdb:///<database>`. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- `MotherDuckURL` and `create_motherduck_engine` raise `ValueError` for databases without the `md:` or `motherduck:` prefix. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- In `MotherDuckURL`, keyword arguments override `path_query`, `query` and an embedded query string even when they use a deprecated alias. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- `Computed(..., persisted=True)` raises `CompileError`. Use `persisted=False` or leave `persisted` unset. Reflected generated columns have `default=None` and a `computed` entry. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- Reflected index and foreign key names follow the catalog spelling, and schema, database and sequence lookups are case-insensitive. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- Untyped `text()` parameters still bind `Decimal("1E+2")` as 1, which is DuckDB behavior. Use a typed column or `bindparam`, or format the value with `format(value, "f")`. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)

### Maintenance

- The pandas bulk-write examples run as written, and the guides describe the default `duckdb_copy_threshold` of 10,000 rows. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- The documentation index links the performance, adoption and breaking-changes pages, and notes that fsspec filesystems need their implementation package. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)
- The package declares the `Typing :: Typed` classifier, and the DuckDB and SQLAlchemy prerelease CI jobs no longer mark runs on `main` as failed. [#218](https://github.com/leonardovida/duckdb-sqlalchemy/pull/218)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.6...v1.5.6.7

## [1.5.6.6](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.5...v1.5.6.6) (2026-10-28)

### Highlights

- Large bulk INSERTs into text columns store Decimal values exactly as provided. Earlier releases could change the stored text, for example `"1.2"` became `"1.200"`. [#214](https://github.com/leonardovida/duckdb-sqlalchemy/pull/214)

### Upgrading from 1.5.6.5

1.5.6.6 is a maintenance release on the 1.5.6 line, so constraints such as `duckdb-sqlalchemy~=1.5.6.5` select it.

1. Upgrade with `pip install -U duckdb-sqlalchemy` or update the lock file.
2. Review text columns that received large batches of Decimal values through an earlier release. This release does not rewrite existing rows.
3. Check the Compatibility item below, and see [breaking and behavior changes](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/docs/breaking-changes.md) for the full list.

### Bug Fixes

- Bulk INSERTs that reach `duckdb_copy_threshold` preserve each Decimal value's scale and the spelling of integers mixed with Decimal values when the destination is a text or other non-numeric column, including Decimal values inside lists, tuples and mappings. Earlier releases registered these batches as Arrow tables or pandas DataFrames, which inferred one scale per field and stored `Decimal("1.2")` as `"1.200"` next to `Decimal("3.456")`, or the integer `1` as `"1.00"` next to `Decimal("2.50")`. These batches now use ordinary inserts. [#214](https://github.com/leonardovida/duckdb-sqlalchemy/pull/214)

### Compatibility

- Batches that contain Decimal values for non-numeric destinations, and numeric containers that hold Decimal values, now insert through individually bound values and run more slowly than other large batches. Scalar numeric destinations keep the fast path. No change is required. Applications that need the fast path for these batches can convert the Decimal values to strings before insertion. [#214](https://github.com/leonardovida/duckdb-sqlalchemy/pull/214)

### Maintenance

- Reflection builds its temporary-object and constraint filters from the relations it resolves, instead of rewriting shared SQL fragments. Generated SQL, parameters and reflection results are unchanged. New tests cover shadowed tables and views, explicit catalogs, quoted schemas, name casing and foreign keys in same-named tables across schemas. [#215](https://github.com/leonardovida/duckdb-sqlalchemy/pull/215) [#216](https://github.com/leonardovida/duckdb-sqlalchemy/pull/216)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.5...v1.5.6.6

## [1.5.6.5](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.4...v1.5.6.5) (2026-10-22)

### Highlights

- Large bulk inserts, COPY helpers and reflected types keep values and types as written, and MotherDuck tokens no longer appear in engine URLs. [#206](https://github.com/leonardovida/duckdb-sqlalchemy/pull/206) [#207](https://github.com/leonardovida/duckdb-sqlalchemy/pull/207)
- Reflection finds tables case-insensitively and resolves `db.schema`, temp and attached-database names. [#208](https://github.com/leonardovida/duckdb-sqlalchemy/pull/208)
- The package requires `duckdb<2` until DuckDB 2.0 is supported. [#212](https://github.com/leonardovida/duckdb-sqlalchemy/pull/212)

### Upgrading from 1.5.6.4

1.5.6.5 is a maintenance release on the 1.5.6 line, so constraints such as `duckdb-sqlalchemy~=1.5.6.4` select it.

1. Upgrade with `pip install -U duckdb-sqlalchemy` or update your lock file.
2. If your environment has DuckDB 2.0.0, the upgrade moves it to the newest DuckDB 1.5.x. Keep `duckdb<2` wherever you pin DuckDB yourself.
3. Run Alembic autogenerate and review the diff before applying it, since reflected types and index expressions changed.
4. Check the Compatibility items below, and see [breaking and behavior changes](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/docs/breaking-changes.md) for the full list.

### Bug Fixes

- Large `executemany` INSERTs no longer change values on the register fast path. Tz-aware TIME offsets, intervals, naive datetimes mixed with aware ones, STRUCT keys that differ only in case, and ints mixed with floats in text columns now fall back to the ordinary path and are stored as given. UNION columns, decimals wider than 38 digits and integers beyond HUGEINT no longer fail once a batch reaches 10,000 rows. [#206](https://github.com/leonardovida/duckdb-sqlalchemy/pull/206)
- `copy_from_rows` raises `TypeError` for list, dict and interval values instead of writing Python reprs such as `'None'`. `copy_from_csv` and `copy_from_parquet` accept column names that need quoting. [#206](https://github.com/leonardovida/duckdb-sqlalchemy/pull/206)
- MAP columns with LIST or STRUCT keys can be fetched again and return DuckDB's key/value shape. [#206](https://github.com/leonardovida/duckdb-sqlalchemy/pull/206)
- Reflected `VARINT`/`BIGNUM`, `TIMESTAMP_NS` and `TIME_NS` columns recreate with the same type. [#206](https://github.com/leonardovida/duckdb-sqlalchemy/pull/206)
- `checkpoint()` accepts an ORM `Session`. [#206](https://github.com/leonardovida/duckdb-sqlalchemy/pull/206)
- `create_motherduck_engine` and `create_engine_from_paths` no longer put MotherDuck tokens in the engine URL, so `repr(engine)` and logs do not show them. [#207](https://github.com/leonardovida/duckdb-sqlalchemy/pull/207)
- Transient-error retries no longer replay statements that hide a second statement behind a non-ASCII dollar-quote tag, or that call `EXPLAIN ANALYSE`, `ducklake_*` or `*_execute` functions. [#207](https://github.com/leonardovida/duckdb-sqlalchemy/pull/207)
- Alembic table recreates for `drop_column` and `alter_column` keep the table comment. [#207](https://github.com/leonardovida/duckdb-sqlalchemy/pull/207)
- `create_engine_from_paths` parses the query string of bare paths instead of using it as part of the file name. [#207](https://github.com/leonardovida/duckdb-sqlalchemy/pull/207)
- MotherDuck settings such as `motherduck_token` on a local database with `preload_extensions=["motherduck"]` are applied after the extension loads. [#207](https://github.com/leonardovida/duckdb-sqlalchemy/pull/207)
- Relational calls on the raw driver connection, such as `table()`, `from_query()` and `values()`, no longer truncate an open SQLAlchemy result, and their writes stop a transient-error retry from rolling the transaction back. [#208](https://github.com/leonardovida/duckdb-sqlalchemy/pull/208)
- Reflection matches table names case-insensitively, as DuckDB does, so `has_table`, `create_all` and autoload find `CREATE TABLE Users` under `users`. [#208](https://github.com/leonardovida/duckdb-sqlalchemy/pull/208)
- Reflected index expressions recreate correctly, including string literals with commas and quoted column names. [#208](https://github.com/leonardovida/duckdb-sqlalchemy/pull/208)
- `get_view_definition` and `has_type` resolve `db.schema`, temp and attached-database names, so ENUM types in `db.schema` are dropped and recreated by `drop_all`/`create_all`. [#208](https://github.com/leonardovida/duckdb-sqlalchemy/pull/208)
- Creating a DuckDB engine no longer changes the reserved words of the PostgreSQL dialect, and `quoted_name("my.schema", quote=True)` stays one schema identifier. [#208](https://github.com/leonardovida/duckdb-sqlalchemy/pull/208)

### Compatibility

- `copy_from_rows` raises `TypeError` for lists, tuples, dicts and `timedelta` values. Use `insert_from_arrow`, `copy_from_parquet` or a regular INSERT for LIST, STRUCT, MAP and INTERVAL columns. [#206](https://github.com/leonardovida/duckdb-sqlalchemy/pull/206)
- `VARINT`, `TIMESTAMP_NS` and `TIME_NS` columns reflect as `VarInt`, `TimestampNs` and `TimeNs`. Update `isinstance` checks and review Alembic comparisons. [#206](https://github.com/leonardovida/duckdb-sqlalchemy/pull/206)
- `engine.url` from `create_motherduck_engine` and `create_engine_from_paths` no longer contains the token. Read it from your own configuration if you read it from the URL. [#207](https://github.com/leonardovida/duckdb-sqlalchemy/pull/207)
- Transient-error retries skip more statements, such as `EXPLAIN ANALYSE`, `ducklake_*` and `*_execute` calls, and raise the original error instead. Nothing to do unless you relied on those retries. [#207](https://github.com/leonardovida/duckdb-sqlalchemy/pull/207)
- Reflection reports `CREATE TABLE Users` when asked for `users`, and reflected index `expressions` are SQL text such as `(lower("name"))`. Update code that expected the table to be missing or stripped quotes itself. [#208](https://github.com/leonardovida/duckdb-sqlalchemy/pull/208)
- `duckdb-sqlalchemy` now requires `duckdb<2`. DuckDB 2.0.0 changes savepoint and open-result behavior the dialect does not handle yet, and MotherDuck does not support DuckDB 2.0 yet. Installs that resolved DuckDB 2.0 get DuckDB 1.5.x instead. Pin `duckdb<2` yourself if you install it separately. [#212](https://github.com/leonardovida/duckdb-sqlalchemy/pull/212)
- URL path parameters such as `session_name` now win over the same keys in `connect_args["config"]`, as documented for other settings. Path parameters are sorted in the database string, so equal parameters share one DuckDB instance. [#207](https://github.com/leonardovida/duckdb-sqlalchemy/pull/207)

### Maintenance

- The MotherDuck guides document the `prompt_jev` `multiple_choice` and `box` arguments and image input, which the helper already passes through, and note that `attach_mode=single` needs a database name. A credential-gated test binds both new `prompt_jev` forms against MotherDuck. [#211](https://github.com/leonardovida/duckdb-sqlalchemy/pull/211)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.4...v1.5.6.5

## [1.5.6.4](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.3...v1.5.6.4) (2026-10-16)

### Highlights

- STRUCT floating-array fields accept integer ndarrays again while retaining declared field conversion hooks. [#203](https://github.com/leonardovida/duckdb-sqlalchemy/pull/203)

### Bug Fixes

- Preserve integer ndarray inputs for STRUCT fields declared as floating LIST or fixed ARRAY, including multidimensional LISTs. The 1.5.6.3 field conversion fix could turn these arrays into unsupported NumPy scalar lists. Field conversion hooks still run. [#203](https://github.com/leonardovida/duckdb-sqlalchemy/pull/203)

### Tooling and Release

- Publish the corrective maintenance version through the checked build, trusted PyPI publication, artifact hash verification and fresh-install workflow. [Release diff](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.3...v1.5.6.4)

### Compatibility

- Restores ndarray binding rejected by 1.5.6.3 for floating LIST and fixed ARRAY fields. Standard array hooks receive native Python scalars, while custom array bind overrides retain their input representation. Dependency floors and stored rows are unchanged. [#203](https://github.com/leonardovida/duckdb-sqlalchemy/pull/203)

### Verification

- Six regression cases fail on unchanged 1.5.6.3, while three Arrow controls already pass. All 18 STRUCT cases and 716 full tests pass after the fix, with floor-version, SQLAlchemy 2.1, lint, type and hosted stable gates. A fresh immutable 1.5.6.3 wheel independently reproduces the regression. [#203](https://github.com/leonardovida/duckdb-sqlalchemy/pull/203)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.3...v1.5.6.4

## [1.5.6.3](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.2...v1.5.6.3) (2026-10-16)

### Highlights

- STRUCT fields honor declared SQLAlchemy conversions, preventing skipped decorators, Enum insertion errors and incorrect Decimal storage. [#201](https://github.com/leonardovida/duckdb-sqlalchemy/pull/201)
- MotherDuck settings and helper columns follow the installed extension's supported behavior, fixing ignored server-side temporary-table settings and binder errors. [#200](https://github.com/leonardovida/duckdb-sqlalchemy/pull/200)

### Features

- Set a MotherDuck connect timeout with `connection_timeout`, for example `duckdb:///md:analytics?connection_timeout=30s` or `create_motherduck_engine(..., connection_timeout=timedelta(seconds=30))`. It moves into the `md:` database string, where the MotherDuck extension for DuckDB 1.5.6 reads it. Before, the key reached DuckDB as an unknown config option. `motherduck_connection_timeout` is accepted too. See [Connection timeout](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/docs/motherduck.md#connection-timeout). [#200](https://github.com/leonardovida/duckdb-sqlalchemy/pull/200)
- Pass `datetime.timedelta` for the MotherDuck interval parameters `connection_timeout` and `dbinstance_inactivity_ttl`, and for settings the dialect applies with `SET`, in URL helpers or `connect_args["config"]`. Values render as DuckDB interval strings such as `30s` or `1500ms`. [#200](https://github.com/leonardovida/duckdb-sqlalchemy/pull/200)

### Bug Fixes

- Apply declared SQLAlchemy bind and result processors to STRUCT fields, including nested STRUCT, LIST, fixed ARRAY and MAP members. Field decorators, Enum and JSON conversion now run, and positive-exponent Decimal values retain their magnitude in ordinary and pandas-fallback inserts. Existing rows are not rewritten. [#201](https://github.com/leonardovida/duckdb-sqlalchemy/pull/201)
- `motherduck_enable_server_side_temp_tables=True` now enables server-side temporary tables. Before, the dialect put it in the `md:` database string, which the MotherDuck extension ignores, so temporary tables stayed local. The dialect now runs `SET motherduck_enable_server_side_temp_tables` on each new connection. [#200](https://github.com/leonardovida/duckdb-sqlalchemy/pull/200)
- The MotherDuck table-function helpers select only the columns that the extension for your DuckDB version returns. Before, several default queries failed with a binder error: [#200](https://github.com/leonardovida/duckdb-sqlalchemy/pull/200)
  - `md_list_flight_versions()` and `md_job_versions()` on DuckDB 1.5.5 and newer, which no longer return `source_code` and `requirements_txt`.
  - `md_update_dive_metadata()` and `md_update_dive_status()` on every version, which never return `required_resources`.
  - `md_get_dive()` and `md_create_dive()`, which do not return `required_resources`.
  - Flight version helpers on DuckDB 1.5.3 (no `max_runtime_sec`), `md_get_flight_logs()` on DuckDB 1.5.3 and 1.5.4 (a single `logs` column), and Dive helpers before DuckDB 1.5.4 (no status columns).
- The helpers also return the newer columns: `owner_name` from the Flight summary helpers on DuckDB 1.5.5 and newer, and `instance_type` from the Flight version helpers on DuckDB 1.5.6. See [Columns by DuckDB version](https://github.com/leonardovida/duckdb-sqlalchemy/blob/main/docs/olap.md#columns-by-duckdb-version). [#200](https://github.com/leonardovida/duckdb-sqlalchemy/pull/200)

### Tooling and Release

- Publish the next maintenance version on the 1.5.6 line through the checked build, PyPI hash-verification and fresh-install workflow. [Release diff](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.2...v1.5.6.3)

### Compatibility

- Accessing a column that the installed extension does not return, for example `md_list_flight_versions().c.source_code` on DuckDB 1.5.5, now raises `AttributeError` when you build the statement instead of a binder error when it runs. Read source columns with `md_get_flight_version()`, or pass `columns=` to name columns yourself. [#200](https://github.com/leonardovida/duckdb-sqlalchemy/pull/200)
- `motherduck_enable_server_side_temp_tables` is no longer part of the `md:` database string, so it no longer changes the client instance cache key. [#200](https://github.com/leonardovida/duckdb-sqlalchemy/pull/200)
- STRUCT field `TypeDecorator`, Enum, JSON and Numeric Python hooks now run recursively. Existing rows are not rewritten, so review stored values if your application compensated for skipped conversion. Dependency floors and cache identity are unchanged. [#201](https://github.com/leonardovida/duckdb-sqlalchemy/pull/201)

### Verification

- Nine new STRUCT execution cases pass, including eight regressions demonstrated on unchanged main. The locked full suite passed 707 tests, with minimum-version and SQLAlchemy 2.1 checks, remote datatype tests, lint, types, strict distributions and fresh wheel smokes. Hosted stable, optional-floor, platform and distribution gates passed. [#201](https://github.com/leonardovida/duckdb-sqlalchemy/pull/201)
- MotherDuck settings readback and helper binding across client versions are documented with the included compatibility fixes. [#200](https://github.com/leonardovida/duckdb-sqlalchemy/pull/200)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.2...v1.5.6.3

## [1.5.6.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.1...v1.5.6.2) (2026-10-16)

### Highlights

- MAP keys and values honor their declared SQLAlchemy conversions, preventing skipped decorators, Enum insertion errors and incorrect Decimal storage. [#198](https://github.com/leonardovida/duckdb-sqlalchemy/pull/198)

### Bug Fixes

- Apply member bind and result processors to MAP keys and values, including nested MAP/LIST members, JSON and Numeric conversions. A positive-exponent Decimal such as `1E+5` now stores `100000.00` instead of `1.00`. SQL NULL and empty maps remain distinct. [#198](https://github.com/leonardovida/duckdb-sqlalchemy/pull/198)

### Tooling and Release

- Publish the next maintenance version on the 1.5.6 line using the repository's checked build and PyPI workflow. [Release diff](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.1...v1.5.6.2)

### Compatibility

- MAP columns with member `TypeDecorator`, `Enum`, JSON or Numeric conversion now run their declared Python conversion hooks. Existing rows are not rewritten. Review stored data if your application compensated for previously skipped conversion. Dependency floors and ordinary versus registered insert routing are unchanged. [#198](https://github.com/leonardovida/duckdb-sqlalchemy/pull/198)

### Verification

- Six new real-file execution cases fail before the fix and pass afterward. The full locked suite passed 620 tests, with minimum-version and SQLAlchemy 2.1 checks, lint, types, strict distribution checks and fresh wheel smoke coverage. All hosted stable, platform and distribution gates passed. [#198](https://github.com/leonardovida/duckdb-sqlalchemy/pull/198)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6.1...v1.5.6.2

## [1.5.6.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6...v1.5.6.1) (2026-10-11)

### Highlights

- Alembic migrations that drop, rename or retype a column on an indexed table now run. Autogenerated downgrades of indexed columns no longer fail with "an index depends on it". [#195](https://github.com/leonardovida/duckdb-sqlalchemy/pull/195)
- Opt-in exact `Numeric` division with `create_engine(..., exact_decimal_division=True)`. DuckDB otherwise divides `DECIMAL` values in `DOUBLE`, so 7 could come back as `7.00000000000000088818`. [#196](https://github.com/leonardovida/duckdb-sqlalchemy/pull/196)
- Tables and columns named `at`, `by` and other DuckDB type-function keywords now work. [#195](https://github.com/leonardovida/duckdb-sqlalchemy/pull/195)

### Upgrading from 1.5.6

This is a patch release on the 1.5.6 line. Constraints such as `duckdb-sqlalchemy~=1.5.6` or `>=1.5.6,<1.6` pick it up. A pin such as `==1.5.6` does not.

1. Change the pin to `duckdb-sqlalchemy==1.5.6.1`, or keep a compatible range.
2. Upgrade with `pip install -U duckdb-sqlalchemy` (or `uv lock --upgrade-package duckdb-sqlalchemy`).
3. If you use Alembic, run `alembic check` or autogenerate against your database and review the diff before applying migrations.
4. Review the behavior changes listed under [Compatibility](#compatibility).

### Features

- Add `create_engine(..., exact_decimal_division=True)` for exact `Numeric` division. Columns and casts with a declared precision and scale divide exactly to at least 16 decimal places, rounded half away from zero. Dividing by zero returns `NULL` instead of infinity or NaN. It is off by default because it is much slower. See [Decimal division](https://github.com/leonardovida/duckdb-sqlalchemy/blob/v1.5.6.1/docs/types-and-caveats.md#decimal-division). [#196](https://github.com/leonardovida/duckdb-sqlalchemy/pull/196)

### Bug Fixes

- Alembic table renames and batch recreation work in named schemas and attached catalogs. Before, DuckDB rejected the schema-qualified name after `RENAME TO`. [#194](https://github.com/leonardovida/duckdb-sqlalchemy/pull/194)
- Identifiers that match DuckDB type-function keywords such as `at`, `by`, `semi` and `asof` are quoted. Before, `CREATE TABLE` and queries using these names failed with a syntax error. [#195](https://github.com/leonardovida/duckdb-sqlalchemy/pull/195)
- `op.drop_column()` and `op.alter_column()` renames, type and nullability changes recreate tables that have an index. Before, DuckDB rejected them, even after `op.drop_index()` in the same migration. Dropping a column also drops its indexes. [#195](https://github.com/leonardovida/duckdb-sqlalchemy/pull/195)
- Reflected ENUM columns and unnamed `Enum` types compile to inline `ENUM(...)`. Before, recreating a reflected table with an ENUM column raised "ENUM type requires a name". [#195](https://github.com/leonardovida/duckdb-sqlalchemy/pull/195)
- 4-byte `FLOAT` and `REAL` columns reflect as `REAL`. Before, a reflected table created again widened them to `DOUBLE`. [#195](https://github.com/leonardovida/duckdb-sqlalchemy/pull/195)
- Alembic autogenerate no longer reports `Float(24)`, `REAL` or named `Enum` columns as changed when they match the database. [#195](https://github.com/leonardovida/duckdb-sqlalchemy/pull/195)
- `pragma_storage_info()` works on DuckDB 2.0 prereleases. Before, it named a `segment_info` column those builds only return with `include_segment_info=True`. [#195](https://github.com/leonardovida/duckdb-sqlalchemy/pull/195)

### Compatibility

- Generated SQL now double-quotes identifiers that match DuckDB type-function keywords. Update tests that compare SQL text. [#195](https://github.com/leonardovida/duckdb-sqlalchemy/pull/195)
- Reflection returns `REAL` instead of `FLOAT` for 4-byte float columns. Use `isinstance(column.type, Float)` instead of exact type checks. [#195](https://github.com/leonardovida/duckdb-sqlalchemy/pull/195)
- Alembic recreates indexed tables for blocked column changes. Tables referenced by another table's foreign key still cannot be recreated. [#195](https://github.com/leonardovida/duckdb-sqlalchemy/pull/195)
- Known limitations:
  - DuckDB does not report a column's named ENUM type, so reflection returns an unnamed ENUM.
  - Renaming a table that has an index still fails. Drop its indexes first, rename, then create them again.
  - DuckDB rejects foreign keys that reference a table in an attached database.
- See [breaking and behavior changes](https://github.com/leonardovida/duckdb-sqlalchemy/blob/v1.5.6.1/docs/breaking-changes.md) for the full index by version.

### Maintenance

- Add an end-to-end test suite that runs ORM applications on reopened file databases, transactions and pools across threads, bulk inserts at the 10,000-row threshold, Parquet and CSV round trips, pandas and Arrow, Alembic's command API, attached catalogs, reflection round trips of every type and the runnable examples. [#195](https://github.com/leonardovida/duckdb-sqlalchemy/pull/195)
- Remove 63 unit tests that asserted nothing, tested the `duckdb` package alone, pinned mock calls or duplicated other tests. [#195](https://github.com/leonardovida/duckdb-sqlalchemy/pull/195)
- Add [docs/breaking-changes.md](https://github.com/leonardovida/duckdb-sqlalchemy/blob/v1.5.6.1/docs/breaking-changes.md), an index of every breaking or behavior change by version, and point `AGENTS.md` and `CLAUDE.md` at it and at the release notes. [#195](https://github.com/leonardovida/duckdb-sqlalchemy/pull/195)
- Skip the two SQLAlchemy 2.1.4 upstream `numeric_many_decimals` division cases, which require exact division by default. [#194](https://github.com/leonardovida/duckdb-sqlalchemy/pull/194)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.6...v1.5.6.1

## [1.5.6](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.16...v1.5.6) (2026-10-06)

### Highlights

- Support DuckDB 1.5.6. The package version now follows DuckDB 1.5.6, and the full test suite passes on DuckDB 1.5.6 with SQLAlchemy 2.0.0, 2.0.52 and 2.1.1. See the [DuckDB 1.5.6 release notes](https://github.com/duckdb/duckdb/releases/tag/v1.5.6) for the engine fixes it brings. [#193](https://github.com/leonardovida/duckdb-sqlalchemy/pull/193)

### Compatibility

- Runtime requirements are unchanged. DuckDB 1.3.0 or newer, SQLAlchemy 2.0 or newer and Python 3.10 or newer are still supported, so you do not need to upgrade DuckDB to install this release. MotherDuck connections still need a DuckDB version that the service supports. [#193](https://github.com/leonardovida/duckdb-sqlalchemy/pull/193)

### Maintenance

- Lock DuckDB 1.5.6 for development and refresh the documented tested versions for Parquet export and the partitioned Parquet example. [#193](https://github.com/leonardovida/duckdb-sqlalchemy/pull/193)
- Report 1.5.6 as the version fallback when the package is imported from a source tree without installed metadata. [#193](https://github.com/leonardovida/duckdb-sqlalchemy/pull/193)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.16...v1.5.6

## [1.5.5.16](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.15...v1.5.5.16) (2026-10-06)

### Highlights

- Document how to join a partitioned Parquet snapshot to a live DuckDB table with SQLAlchemy, with a runnable example. See [Join a snapshot to a live table](https://github.com/leonardovida/duckdb-sqlalchemy/blob/v1.5.5.16/docs/olap.md#join-a-snapshot-to-a-live-table). [#181](https://github.com/leonardovida/duckdb-sqlalchemy/pull/181)

### Maintenance

- Add integration coverage for snapshot joins, including string partition keys kept as text through `hive_types`, NULL partition keys and bound report filters. [#181](https://github.com/leonardovida/duckdb-sqlalchemy/pull/181)
- Simplify repeated query parameter grouping in the MotherDuck URL helpers. The URLs and query values they produce are unchanged. [a1a4ffd](https://github.com/leonardovida/duckdb-sqlalchemy/commit/a1a4ffd40a74fe04b45ca6e1ef33eaeabddcf6dc)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.15...v1.5.5.16

## [1.5.5.15](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.14...v1.5.5.15) (2026-10-02)

### Highlights

- Preserve values, transaction writes and generated IDs across bulk inserts, retries and migrations. [#189](https://github.com/leonardovida/duckdb-sqlalchemy/pull/189)

### Features

- Model and reflect fixed-size arrays with `FixedArray`, including nested shapes, cache identity and Alembic rendering. [#189](https://github.com/leonardovida/duckdb-sqlalchemy/pull/189)
- Add opt-in strict CSV mapping validation and native Arrow ignore/replace conflict modes. [#189](https://github.com/leonardovida/duckdb-sqlalchemy/pull/189)

### Bug Fixes

- Keep SQL-side bind expressions and MAP values on their correct insertion path regardless of batch size. [#189](https://github.com/leonardovida/duckdb-sqlalchemy/pull/189)
- Preserve large integers during nested STRUCT inference and retain Python list results for fixed arrays. [#190](https://github.com/leonardovida/duckdb-sqlalchemy/pull/190)
- Prevent retries from discarding raw-driver writes or replaying side effects hidden in bound query SQL. [#189](https://github.com/leonardovida/duckdb-sqlalchemy/pull/189)
- Preserve sequences in reflected, model, offline and renamed-key Alembic batches, and avoid unsupported SERIAL DDL. [#189](https://github.com/leonardovida/duckdb-sqlalchemy/pull/189)
- Preserve quoted catalog paths and clean up temporary CSV files after failures without hiding the original error. [#189](https://github.com/leonardovida/duckdb-sqlalchemy/pull/189)

### Maintenance

- Avoid unnecessary Arrow numeric scans and duplicate RETURNING tuple copies. The same-environment measured workloads improved 53.4% and 90.3% in elapsed time, with full result equality and recorded sample variation. These are workload-specific results. [#189](https://github.com/leonardovida/duckdb-sqlalchemy/pull/189)

### Tooling and Release

- Add Arrow/pandas installation extras and a required optional-dependency floor CI lane while retaining existing distribution checks. [#189](https://github.com/leonardovida/duckdb-sqlalchemy/pull/189)

### Compatibility

- Runtime version requirements are unchanged. Sparse CSV mappings retain their NULL default unless strict mode is selected. Fixed arrays now reflect as `FixedArray` rather than variable-length `ARRAY`, so update type checks when needed. Existing copies already created as LIST require an explicit migration to recover a fixed-size contract. [#189](https://github.com/leonardovida/duckdb-sqlalchemy/pull/189)

### Verification

- The implementation passed 589 local tests, 82 optional-floor cases, all 30 hosted checks, and installed-wheel smokes. Release preparation passed 595 local tests and 88 optional-floor cases. The public 1.5.5.14 package failed 16 selected regressions that pass on the fix. Real MotherDuck credentialed coverage was unavailable. [#189](https://github.com/leonardovida/duckdb-sqlalchemy/pull/189)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.14...v1.5.5.15

## [1.5.5.14](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.13...v1.5.5.14) (2026-10-02)

### Highlights

- Prevent transient retries from replaying sequence or MotherDuck function calls when comments separate the function name from its arguments. [#187](https://github.com/leonardovida/duckdb-sqlalchemy/pull/187)

### Bug Fixes

- Commented `nextval`, `setval`, and `md_*` calls now execute once and preserve the original failure. Ordinary commented reads remain eligible for retries. The guard stops at comment openers to avoid repeated scanning of long comments. [#187](https://github.com/leonardovida/duckdb-sqlalchemy/pull/187)

### Maintenance

- Record the previous release's publication evidence and clarify its upgrade guidance. [#185](https://github.com/leonardovida/duckdb-sqlalchemy/pull/185) [#186](https://github.com/leonardovida/duckdb-sqlalchemy/pull/186)

### Compatibility

- Python 3.10+, DuckDB 1.3.0+ and existing SQLAlchemy version requirements are unchanged. Sensitive names followed by comments conservatively disable retries even when the occurrence is ambiguous. [#187](https://github.com/leonardovida/duckdb-sqlalchemy/pull/187)

### Verification

- Reproduced repeated sequence advancement on the published 1.5.5.13 wheel. The fixed source passes 555 tests, 29 focused current/floor checks, pre-commit, types, build, strict Twine and an isolated wheel reproduction. [#187](https://github.com/leonardovida/duckdb-sqlalchemy/pull/187)

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.13...v1.5.5.14

## [1.5.5.13](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.12...v1.5.5.13) (2026-09-30)

### Highlights

- Preserve float precision, large integers, NaN versus NULL, and Decimal return scales.
- Add typed Arrow ingestion with `insert_from_arrow()` and bounded Arrow reads with `result.batches()`.
- Batch multi-table existence checks: the measured reflection workload drops from 201 catalog queries to 2.
- Reflect native STRUCT, MAP, UNION and ENUM types and provide built-in Alembic integration.

### Upgrading from 1.5.5.12

Upgrade with `pip install -U duckdb-sqlalchemy`, then run your application tests. Python 3.10+, DuckDB 1.3.0+ and SQLAlchemy 2.0+ remain required.

- **Float precision:** generic `Float()` and precision above 24 now compile as `DOUBLE`. Use `REAL` or `Float(24)` for 32-bit values. Existing FLOAT columns require an explicit type migration to gain precision.
- **DML results:** non-returning SQLAlchemy DML expressions no longer expose DuckDB's Count acknowledgement as result rows. Use `rowcount`. Textual SQL keeps its Count row contract. Structured RETURNING writes materialize returned rows to provide exact counts for ORM version checks.
- **Identity:** plain `Identity()` uses the sequence fallback. Unsupported Identity modifiers raise a compilation error. Use an explicit `Sequence` for custom starts and increments.
- **Reflection and Alembic:** sequence defaults retain `autoincrement=True`, nested types reflect as native types, and unsupported identity columns and constraint comments are no longer advertised. A custom DuckDB Alembic implementation defined in `env.py` keeps precedence. Remove it to use the built-in implementation. Nested ENUM members still reflect as `NullType`.

### Features and performance

- `insert_from_arrow(conn, table, data, columns=None)` accepts Arrow Table, RecordBatch and RecordBatchReader inputs, honors schema translation, and cleans up registration. Inputs must already be typed. This helper does not apply SQLAlchemy bind processors or client defaults.
- Arrow results expose `.batches(batch_size=65536)` with bounded reads and explicit connection ownership.
- Bulk inserts reuse successful conversion and avoid unnecessary positional Arrow copies.
- SQLAlchemy 2.1 multi-table existence checks use batched catalog queries. Two CI benchmark samples measured about 17 times faster reflection for the documented workload. Timings depend on the environment.
- Alembic registers its DuckDB implementation automatically, renders and compares nested types, compares defaults and generated constraint names, and supports column comment changes.

### Bug fixes

- Prevent exhausted cursors from consuming another cursor's rows and propagate unread-result fetch failures.
- Preserve large integers in mixed numeric batches and NaN versus NULL in pandas fallback. Honor `Numeric.decimal_return_scale`.
- Respect reflection object kind, scope, inspector caches, sequence schemas and foreign-key targets resolved through the search path.
- Compile DuckDB-native JSON indexing, nested paths and scalar casts. Preserve SQL literal and comment backslashes.
- Preserve quoted field names, literal defaults and type-changing casts in Alembic comparisons.
- Count DML with leading comments or CTEs and support exact RETURNING row counts.
- Serialize COPY row streams using the requested delimiter, quote, escape and newline options.
- Fix temporary autoincrement sequence cleanup, reflected ENUM labels, and offline Alembic/mock-engine DDL.

### Verification

The implementation passed 547 regular tests and 2,864 SQLAlchemy upstream cases, plus required Python 3.10–3.14, dependency-floor, Windows/macOS, isolated wheel/sdist, lint and type checks. Release validation checks the exact merged commit before publication.

**Changes:** [#180](https://github.com/leonardovida/duckdb-sqlalchemy/pull/180), [#183](https://github.com/leonardovida/duckdb-sqlalchemy/pull/183).

**Full diff:** https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.12...v1.5.5.13

## [1.5.5.12](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.11...v1.5.5.12) (2026-09-28)

### Compatibility

- `regexp_match()` compiles to `regexp_matches()` and matches anywhere in the string, like PostgreSQL. It used DuckDB's `~` operator, which only matches the whole string; anchor the pattern with `^...$` to keep full-string matching ([#176](https://github.com/leonardovida/duckdb-sqlalchemy/pull/176))
- `CursorResult.rowcount` reports the rows an INSERT, UPDATE, DELETE, or MERGE changed instead of `-1`, and the dialect sets `supports_sane_rowcount`, so ORM version counters raise `StaleDataError` on a mismatch instead of skipping the check ([#176](https://github.com/leonardovida/duckdb-sqlalchemy/pull/176))
- reflected foreign key and check constraint names are DuckDB's constraint names (`child_parent_id_id_fkey`, `parent_n_check`) instead of the constraint SQL text ([#176](https://github.com/leonardovida/duckdb-sqlalchemy/pull/176))

### Bug Fixes

- `regexp_match(..., flags="i")` works instead of failing with "Scalar Function with name ~* does not exist" ([#176](https://github.com/leonardovida/duckdb-sqlalchemy/pull/176))
- `get_unique_constraints` returns the table's UNIQUE constraints instead of an empty list ([#176](https://github.com/leonardovida/duckdb-sqlalchemy/pull/176))
- `get_foreign_keys` no longer returns an empty list when a table with the same name exists in another schema, and foreign key, unique, check, and comment reflection is scoped to the requested database and schema ([#176](https://github.com/leonardovida/duckdb-sqlalchemy/pull/176))
- a temp table that shadows a table of the same name no longer reflects that table's primary key and indexes ([#176](https://github.com/leonardovida/duckdb-sqlalchemy/pull/176))
- `get_table_comment` returns the comment of the requested table instead of a same-named table in another schema or attached database ([#176](https://github.com/leonardovida/duckdb-sqlalchemy/pull/176))
- `get_temp_table_names` and `get_temp_view_names` list temporary tables and views instead of returning an empty list ([#176](https://github.com/leonardovida/duckdb-sqlalchemy/pull/176))
- `has_schema` accepts `database.schema` names, as returned by `get_schema_names` ([#176](https://github.com/leonardovida/duckdb-sqlalchemy/pull/176))
- `duckdb_retry_on_transient` retries HTTP 429, 502, 503, and 504 errors in the format httpfs reports them (`... (HTTP 503)`), including `504 Gateway Timeout` ([#176](https://github.com/leonardovida/duckdb-sqlalchemy/pull/176))

### Maintenance

- stop SQLAlchemy and DuckDB prerelease jobs from blocking merges, test SQLAlchemy 2.0 on Python 3.13 and 3.14 in CI, keep Codecov upload failures from failing Dependabot PRs, and add DuckDB 1.5.6 to the nox matrix ([#177](https://github.com/leonardovida/duckdb-sqlalchemy/pull/177))
- document that pandas 3 needs SQLAlchemy 2.0.36+ and DuckDB 1.4.4+ ([#177](https://github.com/leonardovida/duckdb-sqlalchemy/pull/177))

## [1.5.5.11](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.10...v1.5.5.11) (2026-09-28)

### Compatibility

- require Python 3.10+ and DuckDB 1.3.0+. Python 3.9 is end-of-life and DuckDB releases before 1.3 were untested (0.5.0 failed on connect); installs on those versions keep resolving 1.5.5.10
- reflection without a schema (`get_table_names`, `has_table`, `create_all`) is limited to the current database and schema instead of every schema and attached database; pass `schema=` to reach others
- `duckdb://` with no database uses `SingletonThreadPool` like `:memory:`, so all connections share one in-memory database
- MotherDuck path keys such as `access_mode` are only moved into `md:`/`motherduck:` database strings; for local files they are DuckDB config, so unknown path keys on local files now raise DuckDB's "unrecognized configuration" error
- `MotherDuckURL` keeps routing params in `URL.query` (they still move into the `md:` string on connect), so `str(url)` round-trips
- only `AUTOCOMMIT` and `READ COMMITTED` isolation levels are accepted; other levels raise `ArgumentError`
- `Numeric(asdecimal=False)` returns floats
- reading `.arrow` after fetching rows from a `duckdb_arrow` result raises `InvalidRequestError`

### Deprecations

- `duckdb_sqlalchemy.make_url` emits `DeprecationWarning`; use `duckdb_sqlalchemy.URL` to build URLs or `sqlalchemy.engine.make_url` to parse strings

### Features

- expose MotherDuck Guide SQL functions and named `prompt_jev` arguments through SQLAlchemy helpers
- support `isolation_level="AUTOCOMMIT"`
- register the `duckdb+duckdb_sqlalchemy://` driver name
- accept `queuepool` as a pool override and warn on unknown pool override values
- pass SQLAlchemy engine kwargs (`pool_size`, `max_overflow`, `echo`, ...) through `create_motherduck_engine` and `create_engine_from_paths`, selecting `QueuePool` when pool sizing is requested
- accept `os.PathLike` paths in `read_parquet`, `read_csv`, and `read_csv_auto`, and pass a `columns` mapping to DuckDB as column types

### Bug Fixes

- expose the `md_user_info` region column by default only on DuckDB clients that support it
- keep full `Numeric`/`DECIMAL` precision instead of round-tripping through float
- opening `duckdb:///file.db?access_mode=read_only` opens the existing file read-only instead of creating a new file named after the query string
- stop DuckDB I/O and HTTP errors from invalidating the connection, which wiped `:memory:` databases
- `create_all` no longer skips a table because a table with the same name exists in another schema or attached database, and explicit schemas that exist in several catalogs are found
- running a statement while an earlier result is unread no longer truncates that result (for example ORM lazy loads in a loop)
- `duckdb_retry_count` no longer masks the original error with "Current transaction is aborted", and never retries `md_*` functions, `nextval`, or `setval`
- the `duckdb_copy_threshold` bulk insert path runs with default engine settings, prefers Arrow, and keeps large integers in columns with NULLs
- only inject `MOTHERDUCK_TOKEN` for MotherDuck databases without explicit credentials
- close the DuckDB connection when connection setup fails, releasing the file lock
- the `create_motherduck_engine` and `create_engine_from_paths` examples work with pool sizing
- `copy_from_rows` writes UTF-8, keeps empty strings distinct from NULL, and rejects binary values
- COPY helpers honor `schema_translate_map`, render mapping options such as `kv_metadata` as struct literals, and reject non-finite floats
- implicit autoincrement sequences honor `schema_translate_map`
- `duckdb_arraysize` sets the `fetchmany()` default size
- `get_check_constraints` raises `NoSuchTableError` for missing tables
- `format_schema` no longer double-quotes an already quoted schema

### Maintenance

- run CI on `main`, add a minimum-versions job and a dependency-aware `ty` job, restrict workflow tokens, and check the tag, distributions, and wheel before publishing
- exclude tests from the wheel and repository tooling files from the sdist
- replace the unused Renovate config with Dependabot (`uv`, GitHub Actions, pre-commit)
- remove dead SQLAlchemy 1.x code paths
- fix stale docs and keep internal planning pages off the documentation site

## [1.5.5.10](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.9...v1.5.5.10) (2026-09-26)

### Bug Fixes

- preserve schema translation during register-backed bulk inserts, retaining the optimized path for mapped schemas ([#172](https://github.com/leonardovida/duckdb-sqlalchemy/pull/172))

## [1.5.5.9](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.8...v1.5.5.9) (2026-09-24)

### Bug Fixes

- reflect primary keys on DuckDB 0.10 and 1.0, whose constraint catalog does not expose names. Generated names remain available on DuckDB 1.1 and newer ([#171](https://github.com/leonardovida/duckdb-sqlalchemy/pull/171))
- stop a cached `copy_to_parquet` statement from writing a later export to an earlier destination or with earlier COPY options, and keep string partition keys when reading snapshots back ([#170](https://github.com/leonardovida/duckdb-sqlalchemy/pull/170))

### Documentation

- add a partitioned Parquet snapshot recipe ([#169](https://github.com/leonardovida/duckdb-sqlalchemy/pull/169))

## [1.5.5.8](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.7...v1.5.5.8) (2026-09-18)

### Bug Fixes

- preserve SQL defaults, explicit VALUES expressions, and aliased column keys by using ordinary executemany when the bulk register optimization cannot preserve the compiled statement ([#166](https://github.com/leonardovida/duckdb-sqlalchemy/pull/166))

### Features

- add `copy_to_parquet` to export SQLAlchemy selects directly through DuckDB while preserving bound parameters and custom bind conversions ([commit](https://github.com/leonardovida/duckdb-sqlalchemy/commit/d519231e2c5f964a9e51149b6cb1409457240c54))

### Documentation

- clarify the README and surface task-based documentation links ([#164](https://github.com/leonardovida/duckdb-sqlalchemy/pull/164))

## [1.5.5.7](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.6...v1.5.5.7) (2026-09-14)

### Bug Fixes

- conservatively exclude dollar strings, escape strings, multiple block comments, and EXPLAIN ANALYZE from automatic transient retries to prevent duplicated side effects ([#163](https://github.com/leonardovida/duckdb-sqlalchemy/pull/163))
- preserve SQL NULL MAP values as None on legacy DuckDB instead of converting them to empty dictionaries ([#163](https://github.com/leonardovida/duckdb-sqlalchemy/pull/163))

## [1.5.5.6](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.5...v1.5.5.6) (2026-09-14)

### Bug Fixes

- prevent opt-in transient retries from repeating mutations hidden after a read-only first statement in multi-statement SQL ([#162](https://github.com/leonardovida/duckdb-sqlalchemy/pull/162))

## [1.5.5.5](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.4...v1.5.5.5) (2026-09-10)

### Bug Fixes

- preserve compiled positional column order in bulk inserts so the register fast path cannot write values into the wrong columns ([#161](https://github.com/leonardovida/duckdb-sqlalchemy/pull/161))

### Features

- add `md_get_flight_run` for retrieving one MotherDuck Flight run with typed SQLAlchemy columns ([#157](https://github.com/leonardovida/duckdb-sqlalchemy/pull/157))

### Maintenance

- centralize ordered register parameter alias lookup while preserving accepted aliases and precedence ([#158](https://github.com/leonardovida/duckdb-sqlalchemy/pull/158))
- extract pool-selection policy and checkpoint transaction handling into focused private modules without changing public behavior ([#159](https://github.com/leonardovida/duckdb-sqlalchemy/pull/159), [#160](https://github.com/leonardovida/duckdb-sqlalchemy/pull/160))

### Tooling

- test SQLAlchemy 2.1.0rc2, update `ty` to 0.0.80 and Ruff to 0.16.6, and refresh compatible locked development dependencies ([#157](https://github.com/leonardovida/duckdb-sqlalchemy/pull/157), [#161](https://github.com/leonardovida/duckdb-sqlalchemy/pull/161))

## [1.5.5.4](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.3...v1.5.5.4) (2026-08-28)

### Bug Fixes

- return empty constraint and index metadata when reflecting regular or temporary views instead of reporting that the existing view is missing ([#156](https://github.com/leonardovida/duckdb-sqlalchemy/pull/156))

### Tooling

- update `ty` to 0.0.75, Ruff to 0.16.5, current first-party GitHub Actions majors, and compatible locked development dependencies ([#156](https://github.com/leonardovida/duckdb-sqlalchemy/pull/156))

## [1.5.5.3](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.2...v1.5.5.3) (2026-08-26)

### Bug Fixes

- align `md_get_flight_logs` with MotherDuck's tabular `line_number`, `reported_at`, and `line` result while preserving the deprecated log helpers' historical `logs` accessor ([#155](https://github.com/leonardovida/duckdb-sqlalchemy/pull/155))
- declare the runtime timezone dependency needed to materialize `TIMESTAMPTZ` values such as Flight log timestamps in minimal installations ([#155](https://github.com/leonardovida/duckdb-sqlalchemy/pull/155))

### Maintenance

- centralize visible DuckDB reflection row execution and filtering without changing reflection behavior ([#154](https://github.com/leonardovida/duckdb-sqlalchemy/pull/154))

### Tooling

- update `ty` to 0.0.74 and refresh compatible locked development dependencies ([#155](https://github.com/leonardovida/duckdb-sqlalchemy/pull/155))

## [1.5.5.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5.1...v1.5.5.2) (2026-08-21)

### Bug Fixes

- resolve unqualified table reflection with DuckDB's temp-table and schema search-path precedence, preventing SQLAlchemy autoload from merging columns and constraints from same-named tables in attached catalogs

### Tooling

- update `ty` to 0.0.73 and Ruff to 0.16.4, and refresh compatible locked development dependencies

## [1.5.5.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.5...v1.5.5.1) (2026-08-18)

### Bug Fixes

- preserve timezone semantics when reflecting DuckDB `TIMESTAMPTZ` and `TIMETZ` columns so copied SQLAlchemy metadata does not recreate them without time zones ([#152](https://github.com/leonardovida/duckdb-sqlalchemy/pull/152))

### Compatibility

- support DuckDB 1.6 prerelease `TIMESTAMPTZ_NS`, unnamed `TUPLE`, and empty `STRUCT` catalog types without failed reflection or unexpected warnings ([#151](https://github.com/leonardovida/duckdb-sqlalchemy/pull/151))

### Tooling

- update the stable SQLAlchemy matrix to 2.0.52, `ty` to 0.0.72, Ruff to 0.16.3, and Codecov Action to v7 ([#150](https://github.com/leonardovida/duckdb-sqlalchemy/pull/150))
- restore local and hosted DuckDB prerelease coverage on supported Python versions ([#151](https://github.com/leonardovida/duckdb-sqlalchemy/pull/151))

## [1.5.5](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.4.7...v1.5.5) (2026-08-09)

### Maintenance

- simplify reflection list parsing while preserving quoted commas, escaped identifiers, and nested type expressions ([#147](https://github.com/leonardovida/duckdb-sqlalchemy/pull/147))

### Compatibility

- align the package version with DuckDB and MotherDuck 1.5.5 after validating SQLAlchemy Core, ORM, transaction, and reflection behavior without changing the supported DuckDB, SQLAlchemy, or Python ranges

### Tooling

- update `ty` to 0.0.69 and Ruff to 0.16.2, and refresh locked development dependencies within existing version constraints

## [1.5.4.7](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.4.6...v1.5.4.7) (2026-07-31)

### Bug Fixes

- reflect valid quoted DuckDB schema names containing dots without crashing or splitting quoted identifier components

### Tooling

- update Ruff to 0.16.1 and refresh locked development dependencies within existing version constraints

## [1.5.4.6](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.4.5...v1.5.4.6) (2026-07-30)

### Bug Fixes

- serialize the first DuckDB reserved-word catalog load so concurrently created engines do not repeat the query or race during DuckDB initialization

### Tooling

- update `ty` to 0.0.65 and refresh locked development dependencies within existing version constraints

## [1.5.4.5](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.4.4...v1.5.4.5) (2026-07-24)

### Bug Fixes

- adapt SQLAlchemy 2.1 execution-context and PostgreSQL reflection API changes so statement execution and table reflection keep working ([#142](https://github.com/leonardovida/duckdb-sqlalchemy/issues/142))

### Tooling

- validate DuckDB 1.5.5 and SQLAlchemy 2.1.0b3, update `ty` to 0.0.63 and Ruff to 0.16.0, and refresh locked development dependencies

## [1.5.4.4](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.4.3...v1.5.4.4) (2026-07-17)

### Bug Fixes

- preserve healthy pooled connections when DuckDB query errors contain words such as `timeout` or `socket` instead of misclassifying those programming errors as disconnects, while recognizing DuckDB's actual `Connection already closed` error

### Tooling

- update `ty` to `0.0.60` and refresh locked development dependencies within existing version constraints

## [1.5.4.3](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.4.2...v1.5.4.3) (2026-07-10)

### Features

- expose the supported verb-style MotherDuck Flight helpers and the `max_runtime_sec` Flight version column
- add `md_update_dive_status()` for updating public Dive status metadata through SQLAlchemy

### Bug Fixes

- compile Flight list, run-list, log, and version helpers to the released MotherDuck table-function names while keeping the older Python helper names as deprecated compatibility aliases

### Tooling

- extend the validated compatibility matrix to DuckDB 1.4.5, update `ty` to `0.0.58`, and refresh locked development dependencies within existing version constraints

## [1.5.4.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.4.1...v1.5.4.2) (2026-07-03)

### Features

- expose MotherDuck Dive status metadata columns on `md_list_dives()`, `md_create_dive()`, `md_get_dive()`, and other summary-returning Dive helpers

### Bug Fixes

- reject `copy_from_rows(..., include_header=True)` for sequence rows without explicit `columns` instead of letting DuckDB treat the first data row as the header

### Maintenance

- centralize reflection result default handling for multi-reflection methods without changing public behavior

### Tooling

- refresh the locked development dependency set to the latest non-breaking transitive releases within existing version caps

## [1.5.4.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.4...v1.5.4.1) (2026-07-01)

### Bug Fixes

- render autoincrement integer primary keys with an implicit DuckDB sequence (`DEFAULT nextval(...)`) instead of PostgreSQL's unsupported `SERIAL`, so `Column(Integer, primary_key=True)` works without an explicit `Sequence` ([#128](https://github.com/leonardovida/duckdb-sqlalchemy/issues/128))

## [1.5.4](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.3...v1.5.4) (2026-06-26)

### Features

- expose MotherDuck `md_user_info().c.region` and Flight run `config` columns in the SQLAlchemy table-function helpers
- document one-off `md_run_flight(config=...)` overrides and selecting effective Flight run config
- route `motherduck_enable_server_side_temp_tables` through the MotherDuck startup URL parameter bucket

### Bug Fixes

- restore SQLAlchemy 2.0.0+ compatibility by using a reflection fallback on early 2.0 releases
- reject empty MotherDuck Flight config keys before compiling Flight helper calls
- reject invalid MotherDuck Flight config map keys and NUL-containing values before compiling Flight helper calls

### Tooling

- extend the validated compatibility matrix to DuckDB 1.5.4 and SQLAlchemy 2.0.51
- bump the local `ty` pin to `0.0.54` and the Ruff pre-commit hook to `0.15.20` after validating the current checks against the latest non-breaking releases
- refresh the locked development dependency set to the latest non-breaking transitive releases within existing version caps

## [1.5.3](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.2.2...v1.5.3) (2026-06-02)

### Features

- add `quack_query()` for stateless DuckDB Quack remote queries on DuckDB 1.5.3+
- add `pragma_storage_info()` for SQLAlchemy access to DuckDB storage metadata
- add MotherDuck job table-function helpers for job metadata, versions, runs, logs, and job lifecycle operations
- add MotherDuck Dive table-function helpers for Dives-as-code create, update, fetch, versioning, and cleanup workflows

### Bug Fixes

- quote validated table-function named parameters so reserved names such as `limit` and `offset` work with SQLAlchemy helpers

### Tooling

- focus the nox compatibility matrix on active DuckDB release lines while keeping the runtime dependency floor unchanged
- extend the DuckDB compatibility test matrix to include DuckDB 1.5.3
- update the SQLAlchemy compatibility matrix to include SQLAlchemy 2.0.50
- refresh the locked development dependency set to the latest non-breaking releases within existing version caps
- bump the local `ty` pin to `0.0.38` after validating the current checks against the latest non-breaking release

## [1.5.2.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.2.1...v1.5.2.2) (2026-05-11)

### Features

- add `md_user_info()` for querying MotherDuck user and organization metadata through SQLAlchemy table-valued functions

### Bug Fixes

- prefer the documented `MOTHERDUCK_TOKEN` environment variable over the lowercase fallback when both are set
- reject MotherDuck database names containing commas before building SQLAlchemy URLs
- ignore common PostgreSQL session setup statements and transaction isolation declarations emitted by PostgreSQL-oriented clients

### Tooling

- extract bulk insert builder logic into a focused helper module without changing the public execution option behavior
- revert unreleased PostgreSQL compatibility-mode aliases before publishing them
- bump the local `ty` pin to `0.0.34` after validating the current checks against the latest non-breaking release
- refresh the locked development dependency set to the latest non-breaking releases within existing version caps
- deduplicate reflection fallback wrapper handling

## [1.5.2.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.2...v1.5.2.1) (2026-04-25)

### Bug Fixes

- treat MotherDuck transport overrides such as `host`, `region_host`, `port`, `tls`, and `grpc_local_subchannel_pool` as startup URL parameters so SQLAlchemy URLs and `connect_args["config"]` keep working with current MotherDuck routing behavior
- derive `duckdb_sqlalchemy.__version__` from installed package metadata so the runtime version matches published package metadata and generated user agents
- normalize legacy MotherDuck transport aliases such as `motherduck_host`, `motherduck_port`, `motherduck_use_tls`, `motherduck_region_host`, and `motherduck_grpc_local_subchannel_pool` into the startup URL parameters the current extension expects, while emitting deprecation warnings
- restore the exported package version to `1.5.2` so the runtime version matches published package metadata

### Tooling

- bump the local `ty` pin to `0.0.32` after validating the current checks against the latest non-breaking release
- allow `pre-commit` 4.6.x in the devtools extra
- refresh validated dev minimums for `nox` and `pytest-cov`

## [1.5.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.1.4...v1.5.2) (2026-04-17)

### Features

- prefer MotherDuck's new `session_name` connection parameter while keeping `session_hint`, `motherduck_session_hint`, and `motherduck_session_name` as deprecated aliases
- add `stable_session_name()` and keep `stable_session_hint()` as a deprecated compatibility wrapper
- reflect DuckDB `GEOMETRY` columns as a concrete dialect type on DuckDB 1.5.2+

### Tooling

- extend the DuckDB compatibility test matrix to include DuckDB 1.5.2
- refresh the locked development environment and update local `ty`/Ruff pre-commit pins after validation

## [1.5.1.4](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.1.3...v1.5.1.4) (2026-04-10)

### Versioning

- release 1.5.1.4 with no runtime code changes; this cut only updates package metadata and triggers the GitHub release workflow

## [1.5.1.3](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.1.2...v1.5.1.3) (2026-04-10)

### Bug Fixes

- keep `motherduck_oauth_token` in the initial `duckdb.connect(..., config=...)` call so MotherDuck OAuth connections keep working after the upstream extension started requiring the registered startup option on DuckDB 1.5.1+

### Tooling

- validate the current development dependency set against Python 3.14 and refresh the lockfile to the latest non-breaking packages within the existing version caps

## [1.5.1.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.1.1...v1.5.1.2) (2026-04-08)

### Bug Fixes

- default URLs without an explicit database back to `:memory:` before applying DuckDB path query parameters, so `duckdb://?access_mode=read_only` no longer opens a file named from the query string
- normalize older MotherDuck startup aliases such as `motherduck_session_hint`, `motherduck_attach_mode`, `motherduck_saas_mode`, and `cachebust` into the canonical URL path-query keys so connection routing and cache isolation keep working

### Tooling

- test SQLAlchemy 2.0.49 in CI, update the `ty` dev dependency to 0.0.29, and refresh the locked development environment to the latest non-breaking versions within the existing constraints

## [1.5.1.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.5.1...v1.5.1.1) (2026-04-03)

### Bug Fixes

* require SQLAlchemy 2.0.45+ in package metadata and the test matrix to match the reflection API used by the dialect
* default local file-backed DuckDB engines to `QueuePool` while keeping MotherDuck on `NullPool`
* treat read-only `WITH` statements and comment-prefixed queries as idempotent for transient retry handling

### Tooling

* install `nox` with the `dev` and `devtools` extras so the documented `nox -s ...` workflow works after standard development installs and in fresh repo checkouts
* refresh the locked dev toolchain and bump `ty` to 0.0.28 after validating the current suite against the latest allowed package set

## [1.5.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.4.4.8...v1.5.1) (2026-03-26)

### Versioning

* align package version with supported DuckDB version (1.5.1)
* extend the compatibility matrix and lockfile to include DuckDB 1.5.1

### Features

* add a native `VARIANT` SQLAlchemy type and reflect DuckDB `VARIANT` columns without degrading them to `NullType`

### Notes

* DuckDB 1.5.1 is a bugfix release; no dialect-level changes were required beyond validation and metadata updates
* DuckDB 1.5.0 also introduced `GEOMETRY`, but the Python binding still raises `Unsupported type: "GEOMETRY"` on fetch, so this release does not claim first-class geometry value support yet

## [1.4.4.8](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.4.4.7...v1.4.4.8) (2026-03-24)

### Bug Fixes

* stop probing the default isolation level during connection setup to match `duckdb_engine`
* add an explicit `checkpoint()` helper that commits around DuckDB checkpoints on SQLAlchemy connections

## [1.4.4.7](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.4.4.6...v1.4.4.7) (2026-03-22)

### Bug Fixes

* reflect `JSON` columns as `JSON` during single-table autoload and `MetaData.reflect()`
* reflect array/list columns from DuckDB metadata instead of degrading them to `NullType`
* populate reflected enum labels from DuckDB type metadata
* populate reflected primary key columns from `duckdb_constraints()`
* reflect indexes from `duckdb_indexes()` instead of returning an empty list

## [1.4.4.6](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.4.4.5...v1.4.4.6) (2026-03-22)

### Bug Fixes

* reflect DuckDB `DOUBLE`/`FLOAT8` columns as SQLAlchemy `DOUBLE` on SQLAlchemy 2.x

## [1.4.4.5](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.4.4.3...v1.4.4.5) (2026-03-22)

### Bug Fixes

* preserve empty `MAP` values as empty dicts instead of coercing them to `NULL`
* refresh Arrow compatibility and package constraints across supported environments

### Performance

* refactor bulk insert preparation and `copy_from_rows` chunk handling to reduce duplication

### Refactoring

* simplify MotherDuck config, query, URL, path, connect-arg, and TTL normalization helpers

### Tooling

* update local lint/type-check tool pins and CI matrix versions
* add repo architecture and execution-plan guidance docs

## [1.4.4.3](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.4.4.2...v1.4.4.3) (2026-02-21)

### Bug Fixes

* fix `USMALLINT` max range handling to cover the full `0..65535` domain
* preserve `NULL` MAP values as `None` in Python instead of coercing to an empty dict

### Tooling

* add `.codex/environments/environment.toml` with local test/lint/type-check actions

## [1.4.4.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.4.4...v1.4.4.2) (2026-02-05)

### Security

* validate config keys before `SET` statements to block SQL injection payloads
* validate preload extension names before `LOAD`
* validate COPY helper table/column/option identifiers and reject SQL fragments

### Testing

* gate pandas tests on supported pandas/SQLAlchemy combinations
* pin `pandas<2.2` in `nox` SQLAlchemy 1.x sessions for stable matrix runs

### Typing

* align SQLAlchemy compatibility shims and test typing to satisfy `ty`

## [1.4.4.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.4.4...v1.4.4.1) (2026-02-05)

### Documentation

* document DuckDB multiprocessing fork-safety caveat and `spawn`/`forkserver` workaround

## [1.4.4](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v1.4.3...v1.4.4) (2026-02-03)

### Versioning

* align package version with supported DuckDB version (1.4.4)
* update test matrix and lockfile to DuckDB 1.4.4
* this release contains no functional changes from 1.4.3

## [1.4.3](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.19.3...v1.4.3) (2026-01-15)

### Versioning

* align package version with supported DuckDB version (1.4.x)
* this release contains no functional changes from 0.19.3

## [0.19.3](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.19.2...v0.19.3) (2025-12-28)

### Documentation

* publish GitHub Pages docs site with Jekyll config and navigation
* add overview, getting started, migration guide, and SEO checklist
* add llms.txt and strengthen README/docs discoverability links

### Metadata

* expand PyPI metadata (keywords, classifiers, documentation URL)

## [0.19.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.19.0...v0.19.2) (2025-12-28)

### Documentation

* expand docs guides with additional examples and configuration notes
* refine README wording for a more professional tone

### Bug Fixes

* default empty database URLs to `:memory:` for DuckDB connections

### Miscellaneous Chores

* bump package version to 0.19.2

## [0.19.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.18.0...v0.19.0) (2025-12-24)

### Documentation

* overhaul README with long-term support positioning, expanded quick starts, and URL/pooling guidance
* add CI and license badges plus clearer compatibility and support policy sections
* reorganize docs/examples pointers for faster onboarding

### Miscellaneous Chores

* bump package version to 0.19.0 for the documentation release

### Notes

* no runtime code changes in this release

## [0.18.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.17.0...v0.18.0) (2025-12-24)

### ⚠ BREAKING CHANGES

* rename package to `duckdb-sqlalchemy` and module to `duckdb_sqlalchemy` ([#2](https://github.com/leonardovida/duckdb-sqlalchemy/pull/2))

### Documentation

* refresh README branding and fork attribution ([#2](https://github.com/leonardovida/duckdb-sqlalchemy/pull/2))

### Miscellaneous Chores

* update release/publish tooling and metadata for new package name ([#2](https://github.com/leonardovida/duckdb-sqlalchemy/pull/2))

## Upstream history (from Mause/duckdb_engine)

## [0.17.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.16.0...v0.17.0) (2025-03-29)


### Features

* register filesystems ([9f7c796](https://github.com/leonardovida/duckdb-sqlalchemy/commit/9f7c79675345ddad0a3691a40c104fb8229eabfc))

## [0.16.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.15.1...v0.16.0) (2025-03-29)


### ⚠ BREAKING CHANGES

* drop python 3.8

### Bug Fixes

* drop python 3.8 ([1acd720](https://github.com/leonardovida/duckdb-sqlalchemy/commit/1acd720ca91d1438405f848c80425d5cbc715762))

## [0.15.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.15.0...v0.15.1) (2025-03-29)


### Bug Fixes

* panics in multi-threaded environments ([694d227](https://github.com/leonardovida/duckdb-sqlalchemy/commit/694d2276a619256643b045ba9568d00ac0e6f9ef))
* panics in multi-threaded environments ([d42c977](https://github.com/leonardovida/duckdb-sqlalchemy/commit/d42c977c5db98a023984c7aed986b702e4228035)), closes [#1190](https://github.com/leonardovida/duckdb-sqlalchemy/issues/1190)

## [0.15.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.14.2...v0.15.0) (2025-01-16)


### Features

* Add supported MotherDuck connection string parameters ([c57f024](https://github.com/leonardovida/duckdb-sqlalchemy/commit/c57f0249573abe65d15e93a605299e3d453e1d11))

## [0.14.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.14.1...v0.14.2) (2025-01-10)


### Bug Fixes

* use full list of reserved words ([6dbadf1](https://github.com/leonardovida/duckdb-sqlalchemy/commit/6dbadf1edfe6fd6f0c698b6dc12debb654dde8bc))

## [0.14.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.14.0...v0.14.1) (2025-01-10)


### Bug Fixes

* set div_is_floordiv to False to avoid bad casts ([dfbed6d](https://github.com/leonardovida/duckdb-sqlalchemy/commit/dfbed6df21470192551636cefa6ff7386d2cf6ae))

## [0.14.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.13.7-pre0...v0.14.0) (2024-12-16)


### Features

* reexport postgresql insert function ([51dbb18](https://github.com/leonardovida/duckdb-sqlalchemy/commit/51dbb186cff25c340c8395ef660cd6485923ec04))


### Miscellaneous Chores

* release 0.14.0 ([b07a965](https://github.com/leonardovida/duckdb-sqlalchemy/commit/b07a9650f698001fa5a845d193402fddddefceb3))

## [0.13.7-pre0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.13.6...v0.13.7-pre0) (2024-11-24)


### Miscellaneous Chores

* release 0.13.7-pre0 ([b31083b](https://github.com/leonardovida/duckdb-sqlalchemy/commit/b31083b094065f874e58fe7709a83a7f492f982b))

## [0.13.6](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.13.5...v0.13.6) (2024-11-24)


### Bug Fixes

* avoid mutating caller's connect args (don't accumulate user_agents) ([8f39aca](https://github.com/leonardovida/duckdb-sqlalchemy/commit/8f39aca57a3f64ac02dc2766a48f74ec37201203))
* **deps:** update dependency packaging to v24.2 ([f5daa5a](https://github.com/leonardovida/duckdb-sqlalchemy/commit/f5daa5a0599bfb7e00702bf29cae2fcc8f8f3aa8))

## [0.13.5](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.13.4...v0.13.5) (2024-11-07)


### Bug Fixes

* **deps:** update dependency duckdb to v1.1.3 ([3152ddb](https://github.com/leonardovida/duckdb-sqlalchemy/commit/3152ddbf02c16cfb4bcdc1f56174be0473dc5bbd))
* **nightly:** fix default connection references for nightly ([c0848d2](https://github.com/leonardovida/duckdb-sqlalchemy/commit/c0848d270a08981a2bdcae8bddd1ecafafd9b6ca))
* **reflection bug:** Fixed bug causing TypeError when using metadata.reflect() ([b96c1d2](https://github.com/leonardovida/duckdb-sqlalchemy/commit/b96c1d2eccf362f12b67adde6203d49214ee47f3))
* **sqlalchemy versions:** Added statement to apply changes only for sqlalchemy version 2.0.36 and above ([d6fcd32](https://github.com/leonardovida/duckdb-sqlalchemy/commit/d6fcd32461f69d348a55401cc3b8d5c737eb54ab))

## [0.13.4](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.13.3...v0.13.4) (2024-10-22)


### Bug Fixes

* **deps:** update dependency duckdb to v1.1.2 ([d363897](https://github.com/leonardovida/duckdb-sqlalchemy/commit/d363897bc63bb7814f48e454d2afc3c633073205))
* propagate kwargs through compilation nodes ([95d8cef](https://github.com/leonardovida/duckdb-sqlalchemy/commit/95d8cef236629815027b26cbb66a87069a5ccddc))

## [0.13.3](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.13.2...v0.13.3) (2024-10-21)


### Bug Fixes

* add varint type ([220c18f](https://github.com/leonardovida/duckdb-sqlalchemy/commit/220c18f310d113bbfffa9c82379eca6c7cf7f95b))
* restrict varint to supported versions ([ccdbc06](https://github.com/leonardovida/duckdb-sqlalchemy/commit/ccdbc06c7fd07eba02e91cecdefe54b4ea6ea44b))
* update Map type for 1.0+ ([7574837](https://github.com/leonardovida/duckdb-sqlalchemy/commit/757483786a1eba7a606de90c665dcd86dd00dcec))

## [0.13.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.13.1...v0.13.2) (2024-09-04)


### Bug Fixes

* **get_view_names:** Use proper schema ([#1082](https://github.com/leonardovida/duckdb-sqlalchemy/issues/1082)) ([d5319c8](https://github.com/leonardovida/duckdb-sqlalchemy/commit/d5319c80d3883425734062640ebd8562cf8525fb))


### Documentation

* use `read_only=False` so that example doesn't raise an exception. ([#1079](https://github.com/leonardovida/duckdb-sqlalchemy/issues/1079)) ([d0688b4](https://github.com/leonardovida/duckdb-sqlalchemy/commit/d0688b4b3e740fb357b6862ebe1ac698506f6488))

## [0.13.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.13.0...v0.13.1) (2024-07-29)


### Bug Fixes

* fix: Pass user config option via database name #1064

## [0.13.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.12.1...v0.13.0) (2024-06-02)


### Features

* first class interval support ([286abb5](https://github.com/leonardovida/duckdb-sqlalchemy/commit/286abb585227455b4237147327cdfb5a8e90f938))


### Bug Fixes

* **deps:** update dependency duckdb to v0.10.3 ([7b5249a](https://github.com/leonardovida/duckdb-sqlalchemy/commit/7b5249a8a22e748614ab24d91f0ed8124345591a))

## [0.12.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.12.0...v0.12.1) (2024-05-24)


### Bug Fixes

* add new types names for 0.10.3 ([8e0ca8e](https://github.com/leonardovida/duckdb-sqlalchemy/commit/8e0ca8ee2f6d8341ea8274b465259ac4b54d312c))

## [0.12.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.12.0-rc0...v0.12.0) (2024-04-21)


### Miscellaneous Chores

* release 0.12.0 (same as rc0) ([7842f2c](https://github.com/leonardovida/duckdb-sqlalchemy/commit/7842f2c0ad12ae9dadbbc8145ef910cb4c4d1fee))

## [0.12.0-rc0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.11.5...v0.12.0-rc0) (2024-04-18)


### Bug Fixes

* allow connections to be properly closed ([0e57a64](https://github.com/leonardovida/duckdb-sqlalchemy/commit/0e57a645f4dbdddde6ffc9a274ba104ea0070147))

### Miscellaneous Chores

* release 0.12.0-rc0 ([dc71073](https://github.com/leonardovida/duckdb-sqlalchemy/commit/dc7107338c6b212ca6cccc7bcec398c378bd1a15))

## [0.11.5](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.11.4...v0.11.5) (2024-04-16)


### Miscellaneous Chores

* loosen packaging pin

## [0.11.4](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.11.3...v0.11.4) (2024-04-09)


### Bug Fixes

* drop python 3.7 support ([9acdd66](https://github.com/leonardovida/duckdb-sqlalchemy/commit/9acdd660f9f50f120393128f06c12da7e89dfefd))

## [0.11.3](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.11.2...v0.11.3) (2024-04-07)


### Bug Fixes

* _loads_domains in SQLA2 ([4c67e26](https://github.com/leonardovida/duckdb-sqlalchemy/commit/4c67e2616a1b5e1d86eac895ad188bafbbd1a190))
* allow parsing json in dynamic queries ([895685e](https://github.com/leonardovida/duckdb-sqlalchemy/commit/895685e95cab1e9c5f6d3b9cd5f5f763bac9d8d1))

## [0.11.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.11.1...v0.11.2) (2024-03-01)


### Bug Fixes

* support views in has_table ([52d6a43](https://github.com/leonardovida/duckdb-sqlalchemy/commit/52d6a43146518af85d5513c4d663ec3a8bc59bda))

## [0.11.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.11.0...v0.11.1) (2024-02-06)


### Miscellaneous Chores

* Add duckdb-sqlalchemy/sqlalchemy version info to DuckDB user_agent

## [0.11.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.10.0...v0.11.0) (2024-02-04)


### Features

* comment support ([6a00ec0](https://github.com/leonardovida/duckdb-sqlalchemy/commit/6a00ec0614e02191ee5a2d104f1fe288ea6b0d27))

## [0.10.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.9.5...v0.10.0) (2023-12-24)


### Features

* add new uhugeint type ([4e01db8](https://github.com/leonardovida/duckdb-sqlalchemy/commit/4e01db8101121c6ee3909949ff4dcace91385e51))


### Bug Fixes

* remove packaging requirement ([5b9cafb](https://github.com/leonardovida/duckdb-sqlalchemy/commit/5b9cafb289ad7bc391e3bac3f31fe276618deddf))

## [0.9.5](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.9.4...v0.9.5) (2023-12-21)


### Bug Fixes

* fix: support getting table properties using schema with db name prefix ([#848](https://github.com/leonardovida/duckdb-sqlalchemy/pull/848))

## [0.9.4](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.9.3...v0.9.4) (2023-12-09)


### Bug Fixes

* fix: Support fetching multiple databases and schemas and their associated tables

## [0.9.3](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.9.2...v0.9.3) (2023-12-05)


### Bug Fixes

* use numeric_dollar where available ([f51ee7f](https://github.com/leonardovida/duckdb-sqlalchemy/commit/f51ee7fb481f6e41e9d6636356edb81ee5e424cd))


### Documentation

* add directions for `alembic` support ([d549ba4](https://github.com/leonardovida/duckdb-sqlalchemy/commit/d549ba497b1830b73b54dda4cd983ddb3114c150))
* update autoloading docs ([b782994](https://github.com/leonardovida/duckdb-sqlalchemy/commit/b7829948114fb391918795a932564da2bbbb16db))
* update register docs ([9081ef7](https://github.com/leonardovida/duckdb-sqlalchemy/commit/9081ef76cac0dd80b3922cc2b290724db17aa28e))
* update toc ([abcb158](https://github.com/leonardovida/duckdb-sqlalchemy/commit/abcb158c42b734514028fbb9741c7c7dfa04f985))
* update toc ([#785](https://github.com/leonardovida/duckdb-sqlalchemy/issues/785)) ([234a8b8](https://github.com/leonardovida/duckdb-sqlalchemy/commit/234a8b801ffe4d236c8a790b880bc81207f37266))

## [0.9.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.9.1...v0.9.2) (2023-07-23)


### Bug Fixes

* **types:** map `uinteger` to correct type ([405769a](https://github.com/leonardovida/duckdb-sqlalchemy/commit/405769a3b4146cb751e64d4965e94c760934b974))

## [0.9.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.9.0...v0.9.1) (2023-07-14)


### Bug Fixes

* move numpy to dev dependencies ([368c55c](https://github.com/leonardovida/duckdb-sqlalchemy/commit/368c55cd41ceb97d4e8dc2971a100b088d2305da))

## [0.9.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.8.0...v0.9.0) (2023-06-21)


### Features

* added support for try_cast operator ([c4318ef](https://github.com/leonardovida/duckdb-sqlalchemy/commit/c4318ef636b5a88a1cb8eccef827183884022a7b)) (see [SQLAlchemy docs](https://docs.sqlalchemy.org/en/20/core/sqlelement.html#sqlalchemy.sql.expression.try_cast) for more information)

## [0.8.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.7.3...v0.8.0) (2023-06-20)


### Features

* nested types (Struct, Map, Union) ([5c16863](https://github.com/leonardovida/duckdb-sqlalchemy/commit/5c16863fce86a11f5bef64449f453dd8b0ef8167))
* passing config via query parameters in the url ([6907041](https://github.com/leonardovida/duckdb-sqlalchemy/pull/675/commits/690704175dc5d61530dc3fd74b0526a638010ba6)

### Bug Fixes

* allow passing motherduck_token as a config parameter ([b944405](https://github.com/leonardovida/duckdb-sqlalchemy/commit/b9444054260eb10c7d473dc55cb7cd7e8a0e84b6))

## [0.7.3](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.7.2...v0.7.3) (2023-05-19)


### Bug Fixes

* don't reflect nested types for now ([3a01f9d](https://github.com/leonardovida/duckdb-sqlalchemy/commit/3a01f9d9d8d459c7b185b8c95f0eabe6ae21c56e))

## [0.7.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.7.1...v0.7.2) (2023-05-17)


### Bug Fixes

* add missing ischema_names entries ([20e30cf](https://github.com/leonardovida/duckdb-sqlalchemy/commit/20e30cf4062cf3927b6dab86b0e609ca1e3d4d68))

## [0.7.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.7.0...v0.7.1) (2023-05-09)


### Bug Fixes

* reuse base dialect colspecs ([faba775](https://github.com/leonardovida/duckdb-sqlalchemy/commit/faba77590690cd026384a1e310373661554b903a)), closes [#632](https://github.com/leonardovida/duckdb-sqlalchemy/issues/632)


### Dependencies

* raise sqlalchemy lower bound to fix [#609](https://github.com/leonardovida/duckdb-sqlalchemy/issues/609) ([16cc7d8](https://github.com/leonardovida/duckdb-sqlalchemy/commit/16cc7d88f6982d572648c142a25a9e8681bb46f2))

## [0.7.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.7.0-rc1...v0.7.0) (2023-03-16)


### Miscellaneous Chores

* release 0.7.0 ([c790424](https://github.com/leonardovida/duckdb-sqlalchemy/commit/c790424aee5f2bfcfe589ad7f27b4f2e18b4d1e2))

## [0.7.0-rc1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.6.9...v0.7.0-rc1) (2023-03-07)


### Features

* support sqlalchemy 2.0 ([fe6be80](https://github.com/leonardovida/duckdb-sqlalchemy/commit/fe6be8034aa0d3cdfce03f67cf885eafe3dd9d64))


### Miscellaneous Chores

* release 0.7.0-rc1 ([691fdf9](https://github.com/leonardovida/duckdb-sqlalchemy/commit/691fdf918ff3caee21395ab35a1a7840a8a7f833))

## [0.6.9](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.6.8...v0.6.9) (2023-03-01)


### Bug Fixes

* properly support UUID type ([b138b85](https://github.com/leonardovida/duckdb-sqlalchemy/commit/b138b8512b972c8b8ec9c229d86ae18706c8b18e)), closes [#530](https://github.com/leonardovida/duckdb-sqlalchemy/issues/530)


### Documentation

* update README toc ([42a0192](https://github.com/leonardovida/duckdb-sqlalchemy/commit/42a0192b8f948b610303a63f1a490c4ffe1ead95))
* update readme with link to duckdb's docs ([4fcb730](https://github.com/leonardovida/duckdb-sqlalchemy/commit/4fcb730c9f87d2d3ebd383717fb90b329fd50708))

## [0.6.8](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.6.7...v0.6.8) (2023-01-08)


### Bug Fixes

* correct json type mapping ([7bf8753](https://github.com/leonardovida/duckdb-sqlalchemy/commit/7bf8753f79aac22e2e133fd1b916950c32b0facf))

## [0.6.7](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.6.6...v0.6.7) (2023-01-07)


### Bug Fixes

* correct attribute reference ([d2a2577](https://github.com/leonardovida/duckdb-sqlalchemy/commit/d2a2577cded6e6e9282efab5370b15bbe4423a40))

## [0.6.6](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.6.5...v0.6.6) (2022-12-17)


### Bug Fixes

* add missing data types ([92cef1b](https://github.com/leonardovida/duckdb-sqlalchemy/commit/92cef1bf8f7fb12786675c450f8d134f9ed9104b))
* add missing integer data types ([c7e9ccf](https://github.com/leonardovida/duckdb-sqlalchemy/commit/c7e9ccf70a3f6baeca40909e18dfc628fa2401b1))
* disable server side cursors ([bae0a1c](https://github.com/leonardovida/duckdb-sqlalchemy/commit/bae0a1c23879fac3d6bf910979a2923531128f83))

## [0.6.5](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.6.4...v0.6.5) (2022-11-22)


### ⚠ BREAKING CHANGES

* drop python 3.6 support

### Documentation

* add note regarding fetchmany support in duckdb=&gt;0.5.0 ([7ccbaa9](https://github.com/leonardovida/duckdb-sqlalchemy/commit/7ccbaa9873d14a21e2fb54a20931c29fe991b370))


### Dependencies

* add snapshottest ([0b18f47](https://github.com/leonardovida/duckdb-sqlalchemy/commit/0b18f47b43fd5e34689a555b6f7706fbe6162d21))
* bump tested duckdb to 0.5.1 in tox.ini ([da71828](https://github.com/leonardovida/duckdb-sqlalchemy/commit/da718286e99be27f754ddc467d2b9bc137e88f8a))
* declare shared test dependencies ([e43823c](https://github.com/leonardovida/duckdb-sqlalchemy/commit/e43823ca29c9c75772612bf59812335ddb721790))
* fix requirement declaration ([e3923ee](https://github.com/leonardovida/duckdb-sqlalchemy/commit/e3923ee693a2bba455708787666652985b972b9f))
* test against 0.5.1 ([0aca52e](https://github.com/leonardovida/duckdb-sqlalchemy/commit/0aca52e21f2f2d4d2e5e847b5002a715b83dd5d2))


### Code Refactoring

* drop python 3.6 support ([0d81998](https://github.com/leonardovida/duckdb-sqlalchemy/commit/0d81998caafee51d86f1692cd73867561b0ce576))


### Miscellaneous Chores

* release 0.6.5 ([52eca6f](https://github.com/leonardovida/duckdb-sqlalchemy/commit/52eca6fce78319893dd6ba9de1e193d920e03c78))

## [0.6.4](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.6.3...v0.6.4) (2022-09-11)


### Bug Fixes

* stub out Dialect#get_indexes for now ([1d450ab](https://github.com/leonardovida/duckdb-sqlalchemy/commit/1d450abd21afeff61f355ac2b94b0d7d80adac36))
* use real fetchmany now it's available ([06400b4](https://github.com/leonardovida/duckdb-sqlalchemy/commit/06400b464c100dedf43960b9e89470f8f53b7f70))


### Dependencies

* bump locked duckdb version ([1a83643](https://github.com/leonardovida/duckdb-sqlalchemy/commit/1a8364309ee89db614d3dd7caafda5ba1ca51786))

## [0.6.3](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.6.2...v0.6.3) (2022-09-08)


### Bug Fixes

* add schema support to get_view_names ([b58bf32](https://github.com/leonardovida/duckdb-sqlalchemy/commit/b58bf3234b77e26871fb4373358d4b55627eae8b))
* correct get_view_names for older sqlalchemy ([b58bf32](https://github.com/leonardovida/duckdb-sqlalchemy/commit/b58bf3234b77e26871fb4373358d4b55627eae8b))
* repin duckdb & poetry ([#400](https://github.com/leonardovida/duckdb-sqlalchemy/issues/400)) ([4586852](https://github.com/leonardovida/duckdb-sqlalchemy/commit/4586852eae2b49241e32b02a40d16eefa7d809c1))

## [0.6.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.6.1...v0.6.2) (2022-08-25)


### Bug Fixes

* fix bleeding edge duckdb for exceptions changes ([f955264](https://github.com/leonardovida/duckdb-sqlalchemy/commit/f9552642fe212d114a3670068dc73243594a0cec))

## [0.6.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.6.0...v0.6.1) (2022-08-23)


### Bug Fixes

* support boolean and integer config values ([4a2c639](https://github.com/leonardovida/duckdb-sqlalchemy/commit/4a2c6399175fc35e071319b193f3b5de0c3c0878))

## [0.6.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.5.0...v0.6.0) (2022-08-21)


### Features

* allow preloading of extensions ([13a92e1](https://github.com/leonardovida/duckdb-sqlalchemy/commit/13a92e1fa7d6bdb5777b46c234cb00a150978e9c))


### Documentation

* document preload_extensions config parameter ([c0f2a99](https://github.com/leonardovida/duckdb-sqlalchemy/commit/c0f2a993ee826fa91cab2add7321c52e437bb5a8))
* link to example of IPython-SQL usage ([96e8bdf](https://github.com/leonardovida/duckdb-sqlalchemy/commit/96e8bdf3aa8e0d645534bd19188d086d234e606e))

## [0.5.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.4.0...v0.5.0) (2022-08-19)


### Features

* support unsigned integer types ([a69a35b](https://github.com/leonardovida/duckdb-sqlalchemy/commit/a69a35bdfbfc9b992bc31dfb0f31f1097458d741))


### Bug Fixes

* try to fix poetry installation in workflow ([db21892](https://github.com/leonardovida/duckdb-sqlalchemy/commit/db2189296782ecee0c83d9b2e8a91f6a4c0dd3bb))


### Documentation

* mention unsigned integer support in README ([4e403cb](https://github.com/leonardovida/duckdb-sqlalchemy/commit/4e403cb89c32031c5966725427d14162b4ceceab))

## [0.4.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.3.4...v0.4.0) (2022-08-15)


### Features

* switch to first party sqlalchemy stubs ([cf9f626](https://github.com/leonardovida/duckdb-sqlalchemy/commit/cf9f6268bc1da8418e7188e37fe6c0c20cb2a05e))


### Bug Fixes

* support ping on latest sqlalchemy ([bd63122](https://github.com/leonardovida/duckdb-sqlalchemy/commit/bd631226f03f28c5fa2532b9ddd20a69c70a49e0))

## [0.3.4](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.3.3...v0.3.4) (2022-08-12)


### Bug Fixes

* disable comments in dialect ([96cca1c](https://github.com/leonardovida/duckdb-sqlalchemy/commit/96cca1c6bd4c10a0c8f70fbd695fa8434c94358f))
* restore mypy checking to github builds ([b252679](https://github.com/leonardovida/duckdb-sqlalchemy/commit/b252679ed4da3477cd39bd37825639f03d5ded5a))

## [0.3.3](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.3.2...v0.3.3) (2022-08-06)


### Bug Fixes

* add code coverage reporting ([019b61c](https://github.com/leonardovida/duckdb-sqlalchemy/commit/019b61ca21a9f47467b2f01acdecf275fe658aec))
* add documentation and test for duckdb config ([f3e577a](https://github.com/leonardovida/duckdb-sqlalchemy/commit/f3e577a8fcdd9b00db0e0ea8002bc3d574003e02))
* correct dialect error lookup for bleeding edge ([0e04d02](https://github.com/leonardovida/duckdb-sqlalchemy/commit/0e04d02d86c4f3e8d4ff3cf8d147e0707faedff9))

## [0.3.2](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.3.1...v0.3.2) (2022-08-05)


### Bug Fixes

* unpin numpy for python 3.6 ([3e87509](https://github.com/leonardovida/duckdb-sqlalchemy/commit/3e875091164c018db6ccfa4e1dd2fd5e6238979c))

## [0.3.1](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.3.0...v0.3.1) (2022-08-05)


### Bug Fixes

* add py.typed file ([99e39e4](https://github.com/leonardovida/duckdb-sqlalchemy/commit/99e39e4184d3ec5a48cf1eac65641035f5fb79a8))
* update test for bleeding edge ([ec63594](https://github.com/leonardovida/duckdb-sqlalchemy/commit/ec63594dbe99c58ac88870de8d3daea847970302))

## [0.3.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.2.0...v0.3.0) (2022-08-02)


### Features

* use SingletonThreadPool for :memory: connections ([58ef77a](https://github.com/leonardovida/duckdb-sqlalchemy/commit/58ef77acb55f3bfbe8be511f79a151a25f54a374))

## [0.2.0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.1.12...v0.2.0) (2022-07-03)


### Features

* add missing apilevel and threadsafety attributes on duckdb DBAPI ([bc413a3](https://github.com/leonardovida/duckdb-sqlalchemy/commit/bc413a3df1579f32dbff48069da8ae338f21854c))
* add release-please config ([6e9a2d7](https://github.com/leonardovida/duckdb-sqlalchemy/commit/6e9a2d70ae666f6c488afa984f72b8a8a1528f75))
* add support for Binary ([8235377](https://github.com/leonardovida/duckdb-sqlalchemy/commit/82353778ab8c50804e42b21049eb58c626c51b8f))
* enable relationship integrity ([f41bd10](https://github.com/leonardovida/duckdb-sqlalchemy/commit/f41bd1030c0c9e5406ff76da7f9a3ef716c311c7))
* improve release script ([bcb17bf](https://github.com/leonardovida/duckdb-sqlalchemy/commit/bcb17bf05667b539e56fa83ece9bdf57dde9918a))
* override driver name ([1a7bb4e](https://github.com/leonardovida/duckdb-sqlalchemy/commit/1a7bb4e4b558dac6bf5f0e07d697789b1f83b0dc))
* strip comments from generated sql ([66265a2](https://github.com/leonardovida/duckdb-sqlalchemy/commit/66265a2a0755fabb7d2e847d5a75ac182fc81714))
* warn when we find comments in the ddl ([5b27a7f](https://github.com/leonardovida/duckdb-sqlalchemy/commit/5b27a7f374bf58023629c0576b85ae4323ec5fb2))


### Bug Fixes

* enable updating of existing models ([14a4d5f](https://github.com/leonardovida/duckdb-sqlalchemy/commit/14a4d5f68ed60e4fa81c9ba60c1c906ffb538998))

## [0.1.12a0](https://github.com/leonardovida/duckdb-sqlalchemy/compare/v0.1.11...v0.1.12a0) (2022-06-23)


### Features
* feat: enable interval support by @Mause in https://github.com/leonardovida/duckdb-sqlalchemy/pull/278
* fix: use modern dialect registration by @Mause in https://github.com/leonardovida/duckdb-sqlalchemy/pull/280

### Chores
* chore: add release script by @Mause in https://github.com/leonardovida/duckdb-sqlalchemy/pull/276
* Update and rename release.ps1 to release.sh by @Mause in https://github.com/leonardovida/duckdb-sqlalchemy/pull/287
* feat: add duckdb_version test decorator by @Mause in https://github.com/leonardovida/duckdb-sqlalchemy/pull/272
* chore: add links to bug tracker and changelog by @Mause in https://github.com/leonardovida/duckdb-sqlalchemy/pull/282
* feature/bug report template by @Mause in https://github.com/leonardovida/duckdb-sqlalchemy/pull/285
* feat: Create CODE_OF_CONDUCT.md by @Mause in https://github.com/leonardovida/duckdb-sqlalchemy/pull/284

### Version bumps
* chore(deps): bump duckdb from 0.3.4 to 0.4.0 by @dependabot in https://github.com/leonardovida/duckdb-sqlalchemy/pull/273
* chore(deps): update github/codeql-action action to v1.1.13 by @renovate in https://github.com/leonardovida/duckdb-sqlalchemy/pull/279
* chore(deps): update github/codeql-action action to v1.1.14 by @renovate in https://github.com/leonardovida/duckdb-sqlalchemy/pull/286
