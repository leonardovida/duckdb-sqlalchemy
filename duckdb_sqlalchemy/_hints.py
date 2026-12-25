"""Next steps attached to DuckDB errors that newcomers and agents run into.

The hint is a PEP 678 note, so tracebacks show it under DuckDB's own message
while the exception type and ``str(exc)`` stay unchanged. Python 3.10 has no
exception notes and keeps the plain error.
"""

import re

DOCS_URL = "https://leonardovida.github.io/duckdb-sqlalchemy/"

# (pattern in DuckDB's message, what to do, documentation page)
_HINTS = tuple(
    (re.compile(pattern, re.IGNORECASE), advice, page)
    for pattern, advice, page in (
        (
            r"type with name (?:small|big)?serial does not exist",
            "DuckDB has no SERIAL type. Declare Column(Integer, primary_key=True) "
            "and let the dialect create a sequence, or write "
            "DEFAULT nextval('my_sequence') in hand-written SQL.",
            "types-and-caveats.html#auto-increment-columns",
        ),
        (
            r"still referenced by a foreign key",
            "DuckDB checks foreign keys on every statement and against rows "
            "deleted earlier in the same transaction. Commit the child deletes "
            "before deleting the parent, or leave the constraint out on DuckDB.",
            "orm.html#foreign-keys",
        ),
        (
            r"foreign key constraints cannot use cascade",
            "DuckDB has no ON DELETE or ON UPDATE actions. Remove "
            "ondelete/onupdate and delete child rows from the application.",
            "orm.html#foreign-keys",
        ),
        (
            r"is a table function but it was used as a scalar function",
            "Name the columns to select, for example "
            'read_parquet(path, columns=["id"]), or use '
            'select(text("*")).select_from(read_parquet(path)).',
            "olap.html#query-files-and-choose-a-result-format",
        ),
        (
            r"argument types '(?:@>|<@)\(JSON",
            "DuckDB has no containment operator for JSON. Compare the members "
            'you need, for example column["status"].as_string() == "open", or call '
            "func.json_contains(column, value), which also finds the value in "
            "nested levels.",
            "types-and-caveats.html#unsupported-statements",
        ),
        (
            r"unexpected prepared parameter",
            "DuckDB takes no parameters in RETURNING and in most DDL. The "
            "dialect inlines values in RETURNING except when it inserts several "
            "rows at once. Write a trusted value into the SQL there, for example "
            'literal_column("5").',
            "types-and-caveats.html#statements-the-dialect-adapts",
        ),
        (
            r"same database file with a different configuration",
            "This process already has the file open with other settings. Reuse "
            "that engine, give both engines the same config and read_only "
            "value, or call engine.dispose() on the first one. A plain "
            "duckdb.connect() conflicts too. Use engine.raw_connection().",
            "troubleshooting.html#the-file-is-open-with-a-different-configuration",
        ),
        (
            r"could not set lock on file",
            "Another process has the file open. Close it there, or open the "
            "file with ?read_only=true in every process.",
            "troubleshooting.html#another-process-holds-a-file-lock",
        ),
        (
            r"catalog write-write conflict|has been (?:altered|dropped) by a different",
            "Another transaction created, altered or dropped the same table, view "
            "or schema. Roll back and run the whole transaction again, and avoid "
            "changing one object from several transactions at once.",
            "troubleshooting.html#two-transactions-changed-the-same-rows",
        ),
        (
            r"conflict on (?:update|tuple deletion)|write-write conflict",
            "Another transaction changed the same rows. Roll back and run the "
            "whole transaction again.",
            "troubleshooting.html#two-transactions-changed-the-same-rows",
        ),
    )
)
# Hints for a plain :memory: database, which has one connection per thread.
_PRIVATE_MEMORY_HINTS = tuple(
    (re.compile(pattern, re.IGNORECASE), advice, page)
    for pattern, advice, page in (
        (
            r"table with name .* does not exist",
            "Each thread gets its own :memory: database. If another thread created this "
            "table, use a file or a named database such as duckdb:///:memory:shared.",
            "troubleshooting.html#my-table-is-missing",
        ),
        (
            r"cannot start a transaction within a transaction",
            "A :memory: database has one connection per thread, and another "
            "Connection or Session of this thread has a transaction open. Pass that "
            "one along instead of the engine, or use a file or a named database "
            "such as duckdb:///:memory:shared.",
            "troubleshooting.html#a-second-connection-to-an-in-memory-database-fails",
        ),
    )
)


def add_hint(exc: BaseException, *, private_memory: bool = False) -> None:
    """Attach the matching hint to ``exc``, at most once."""
    add_note = getattr(exc, "add_note", None)
    if add_note is None or getattr(exc, "__notes__", None):
        return
    message = str(exc)
    hints = _HINTS + _PRIVATE_MEMORY_HINTS if private_memory else _HINTS
    for pattern, advice, page in hints:
        if pattern.search(message):
            add_note(f"Hint: {advice}\nDocs: {DOCS_URL}{page}")
            return
