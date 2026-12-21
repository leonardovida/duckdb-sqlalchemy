"""Run the Python examples in the README and the local guides as written."""

import re
from pathlib import Path
from typing import Any, Dict

import duckdb
import pytest

from ..._supports import SQLALCHEMY_2

ROOT = Path(__file__).resolve().parents[3]
PAGES = [
    "README.md",
    "llms.txt",
    "docs/index.md",
    "docs/getting-started.md",
    "docs/orm.md",
    "docs/parquet.md",
    "docs/pandas-jupyter.md",
]
# These examples need an account, a server or a notebook.
REMOTE = re.compile(r"\bmd:|motherduck|quack|^%", re.IGNORECASE | re.MULTILINE)

pytestmark = [
    pytest.mark.skipif(
        not (ROOT / "docs").is_dir(), reason="the sdist has no documentation"
    ),
    pytest.mark.skipif(not SQLALCHEMY_2, reason="the guides use SQLAlchemy 2"),
]


@pytest.mark.parametrize("page", PAGES)
def test_examples_run_in_reading_order(
    page: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if page == "docs/pandas-jupyter.md":
        pytest.importorskip("pandas")
        pytest.importorskip("pyarrow")
    connect = duckdb.connect

    def connect_locally(database: Any = ":memory:", *args: Any, **kwargs: Any) -> Any:
        # A MotherDuck connection without a token opens a browser login.
        assert not str(database).startswith(("md:", "motherduck:"))
        return connect(database, *args, **kwargs)

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(duckdb, "connect", connect_locally)
    with connect() as conn:
        # The README reads an existing file.
        conn.execute("COPY (SELECT 'East' AS region, 12 AS amount) TO 'orders.parquet'")

    source = (ROOT / page).read_text(encoding="utf-8")
    examples = list(re.finditer(r"^```python\n(.*?)^```$", source, re.M | re.S))
    local = [match for match in examples if not REMOTE.search(match[1])]
    assert local, f"{page} has no local example"
    namespace: Dict[str, Any] = {"__name__": "documentation"}
    try:
        for match in local:
            line = source.count("\n", 0, match.start(1))
            # Pad so a traceback points at the line in the page.
            exec(compile("\n" * line + match[1], page, "exec"), namespace)
    finally:
        for value in namespace.values():
            if hasattr(value, "dispose"):
                value.dispose()
