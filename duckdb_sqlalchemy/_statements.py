import re

DISCONNECT_ERROR_PATTERNS = (
    "connection already closed",
    "connection closed",
    "connection reset",
    "connection refused",
    "broken pipe",
    "socket",
    "network is unreachable",
    "timed out",
    "timeout",
    "could not connect",
    "failed to connect",
)

TRANSIENT_ERROR_PATTERNS = (
    "temporarily unavailable",
    "service unavailable",
    "rate limit",
)
# Transient HTTP statuses, as "HTTP Error: 503 ..." or as httpfs reports them:
# "HTTP Error: HTTP GET error on '<url>' (HTTP 503)".
HTTP_TRANSIENT_STATUS_PATTERN = re.compile(
    r"(?:\(http |http error: )(?:429|502|503|504)\b"
)

IDEMPOTENT_STATEMENT_PREFIXES = (
    "select",
    "show",
    "describe",
    "pragma",
    "explain",
    "values",
)
MUTATING_STATEMENT_PATTERN = re.compile(
    r"\b("
    r"insert|update|delete|merge|copy|create|alter|drop|grant|revoke|truncate|"
    r"call|attach|detach"
    r")\b"
)
# Functions with side effects that a read-shaped statement can still call:
# sequence advancement and MotherDuck md_* functions such as md_run_job().
# A comment after the name is enough to decline a retry conservatively.
# Do not scan across it: repeated candidate names in a long line comment
# would otherwise repeatedly scan the remaining comment text.
# DuckLake functions and the *_execute functions of attached databases
# write as well.
SIDE_EFFECT_FUNCTION_PATTERN = re.compile(
    r"\b(?:nextval|setval|md_\w*|ducklake_\w*|\w*_execute|query|quack_query|postgres_query|mysql_query|sqlite_query)\"?\s*(?:\(|/\*|--)"
)
# DuckDB dollar-quote tags follow identifier rules, non-ASCII letters included.
DOLLAR_QUOTE_PATTERN = re.compile(r"\$(?:[^\W\d]\w*)?\$")


_LINE_END = re.compile(r"[\r\n]")


def _skip_sql_space(sql: str, index: int, *, separators: bool = False) -> int:
    """Skip whitespace and comments, returning -1 for an unclosed block."""
    while index < len(sql):
        if sql[index].isspace() or (separators and sql[index] == ";"):
            index += 1
        elif sql.startswith("--", index):
            end = _LINE_END.search(sql, index + 2)
            if end is None:
                return len(sql)
            index = end.end()
        elif sql.startswith("/*", index):
            nesting = 1
            index += 2
            while index < len(sql) and nesting:
                if sql.startswith("/*", index):
                    nesting += 1
                    index += 2
                elif sql.startswith("*/", index):
                    nesting -= 1
                    index += 2
                else:
                    index += 1
            if nesting:
                return -1
        else:
            break
    return index


def _strip_leading_sql_comments(statement: str) -> str:
    index = _skip_sql_space(statement, 0)
    return statement[index:] if index >= 0 else ""


_TRANSACTION_END = re.compile(r"(commit|end|rollback|abort)\b")
_TRANSACTION_QUALIFIER = re.compile(r"(?:work|transaction)\b")


def _transaction_end(sql: str) -> str | None:
    """Recognize only a standalone transaction end in normalized SQL."""
    if not sql.startswith(("commit", "end", "rollback", "abort", "--", "/*", ";")):
        return None
    index = _skip_sql_space(sql, 0, separators=True)
    if index < 0 or not (command := _TRANSACTION_END.match(sql, index)):
        return None
    index = _skip_sql_space(sql, command.end())
    if index >= 0 and (qualifier := _TRANSACTION_QUALIFIER.match(sql, index)):
        index = _skip_sql_space(sql, qualifier.end())
    if index >= 0 and sql.startswith(";", index):
        index = _skip_sql_space(sql, index, separators=True)
    return command[1] if index == len(sql) else None


def _has_additional_sql_statement(statement: str) -> bool:
    index = 0
    while index < len(statement):
        char = statement[index]
        if char in {"'", '"'}:
            quote = char
            index += 1
            while index < len(statement):
                if statement[index] != quote:
                    index += 1
                    continue
                if index + 1 < len(statement) and statement[index + 1] == quote:
                    index += 2
                    continue
                index += 1
                break
            continue
        if statement.startswith(("--", "/*"), index):
            index = _skip_sql_space(statement, index)
            if index < 0:
                return True
            continue
        if char == ";":
            return _skip_sql_space(statement, index, separators=True) != len(statement)
        index += 1
    return False


def _is_idempotent_statement(statement: str) -> bool:
    # Fail closed for lexical forms this lightweight scanner does not parse.
    # Dollar strings, escape strings, and nested comments can conceal a
    # statement separator from the ordinary quote/comment handling below.
    # Any "$" other than a $1 placeholder may open a dollar string.
    if (
        re.search(r"\$(?!\d)", statement)
        or "\\" in statement
        or statement.count("/*") > 1
    ):
        return False
    normalized = _strip_leading_sql_comments(statement)
    if not normalized or _has_additional_sql_statement(normalized):
        return False
    normalized = normalized.lower()
    # ANALYZE (or ANALYSE) executes its argument, including INSERT/UPDATE/DELETE.
    if normalized.startswith("explain") and re.search(r"\banaly[sz]e\b", normalized):
        return False
    if SIDE_EFFECT_FUNCTION_PATTERN.search(normalized):
        return False
    if normalized.startswith(IDEMPOTENT_STATEMENT_PREFIXES):
        return True
    if not normalized.startswith("with"):
        return False
    return MUTATING_STATEMENT_PATTERN.search(normalized) is None


def _is_transient_error(error: BaseException) -> bool:
    if getattr(error, "_duckdb_transient", False) is True:
        return True
    message = str(error).lower()
    # A "504 Gateway Timeout" is a response from the server, not a lost
    # connection, so it does not match the "timeout" disconnect pattern.
    connection_message = message.replace("gateway timeout", "")
    if any(pattern in connection_message for pattern in DISCONNECT_ERROR_PATTERNS):
        return False
    return (
        any(pattern in message for pattern in TRANSIENT_ERROR_PATTERNS)
        or HTTP_TRANSIENT_STATUS_PATTERN.search(message) is not None
    )


def _is_aborted_transaction_error(error: BaseException) -> bool:
    return "current transaction is aborted" in str(error).lower()


def _top_level_sql_words(statement: str) -> list[str]:
    """Read operation keywords without entering literals, comments or CTE bodies."""
    words: list[str] = []
    depth = 0
    index = 0
    while index < len(statement):
        if statement.startswith(("--", "/*"), index):
            index = _skip_sql_space(statement, index)
            if index < 0:
                return []
        elif statement[index] in "'\"":
            quote = statement[index]
            index += 1
            while index < len(statement):
                if statement[index] == quote:
                    if statement[index : index + 2] == quote * 2:
                        index += 2
                        continue
                    index += 1
                    break
                index += 1
        elif statement[index] == "$":
            match = DOLLAR_QUOTE_PATTERN.match(statement, index)
            if match:
                delimiter = match.group()
                end = statement.find(delimiter, index + len(delimiter))
                if end < 0:
                    return []
                index = end + len(delimiter)
            else:
                index += 1
        elif statement[index] == "(":
            depth += 1
            index += 1
        elif statement[index] == ")":
            depth -= 1
            index += 1
        elif statement[index] == ";" and depth == 0:
            if _skip_sql_space(statement, index, separators=True) != len(statement):
                return []
            break
        elif statement[index].isalpha() or statement[index] == "_":
            end = index + 1
            while end < len(statement) and (
                statement[end].isalnum() or statement[end] in "_$"
            ):
                end += 1
            if depth == 0:
                words.append(statement[index:end].lower())
            index = end
        else:
            index += 1
    return words if depth == 0 else []


_DML_ROWCOUNT_PREFIXES = ("insert", "update", "delete", "merge")


def _dml_count_operation(statement: str) -> str | None:
    """Return the DML operation whose result is DuckDB's "Count" row, if any.

    INSERT, UPDATE, DELETE and MERGE without RETURNING, including after a
    WITH clause, report the affected rows as a single "Count" result.
    """
    start = _skip_sql_space(statement, 0, separators=True)
    if start < 0:
        return None
    normalized = statement[start:]
    # A SELECT can be arbitrarily large. Only DML or a leading CTE can
    # produce a DML count, even when the query names a column "Count".
    match = re.match(r"(insert|update|delete|merge|with)\b", normalized, re.IGNORECASE)
    if match is None:
        return None
    # Common generated DML has neither RETURNING nor separators. Avoid
    # scanning every placeholder in a large multi-values INSERT.
    if (
        match.group(1).lower() != "with"
        and ";" not in normalized
        and "returning" not in normalized.lower()
        and statement.count("/*") <= 1
    ):
        return match.group(1).lower()
    words = _top_level_sql_words(normalized)
    if not words or "returning" in words:
        return None
    operation = words[0]
    if operation == "with":
        operation = next(
            (word for word in words[1:] if word in (*_DML_ROWCOUNT_PREFIXES, "select")),
            "",
        )
    return operation if operation in _DML_ROWCOUNT_PREFIXES else None
