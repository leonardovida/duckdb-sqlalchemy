"""``python -m duckdb_sqlalchemy``: report the environment and check the engine."""

import argparse
import json
import os
import platform
import sys
from importlib.metadata import PackageNotFoundError, version
from typing import Any, Dict, List, Optional, Sequence

from ._hints import DOCS_URL

_PACKAGES = ("duckdb-sqlalchemy", "duckdb", "sqlalchemy")
_OPTIONAL_PACKAGES = ("pyarrow", "pandas", "alembic")


def _version(package: str) -> Optional[str]:
    try:
        return version(package)
    except PackageNotFoundError:
        return None


def _check_engine() -> None:
    from sqlalchemy import create_engine, text

    engine = create_engine("duckdb:///:memory:")
    try:
        if engine.dialect.driver != "duckdb_sqlalchemy":
            raise RuntimeError(
                f"duckdb:// is handled by {type(engine.dialect).__module__}"
            )
        with engine.connect() as connection:
            connection.execute(text("SELECT 42")).scalar_one()
    finally:
        engine.dispose()


def collect() -> Dict[str, Any]:
    """Describe the environment. Never includes token values or paths to data."""
    problems: List[str] = []
    try:
        _check_engine()
    except Exception as exc:
        problems.append(
            f"The duckdb:// engine check failed: {type(exc).__name__}: {exc}"
        )
    if _version("duckdb-engine") is not None:
        problems.append(
            "duckdb-engine is also installed and registers the same duckdb:// URL. "
            "Run: python -m pip uninstall duckdb-engine"
        )
    return {
        "python": platform.python_version(),
        "executable": sys.executable,
        "platform": platform.platform(),
        "packages": {name: _version(name) for name in _PACKAGES},
        "optional_packages": {name: _version(name) for name in _OPTIONAL_PACKAGES},
        "motherduck_token_set": bool(
            os.getenv("MOTHERDUCK_TOKEN") or os.getenv("motherduck_token")
        ),
        "problems": problems,
        "docs": DOCS_URL,
        "docs_for_agents": f"{DOCS_URL}llms.txt",
    }


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m duckdb_sqlalchemy",
        description="Report package versions and check that duckdb:// works.",
    )
    parser.add_argument("--json", action="store_true", help="print a JSON object")
    args = parser.parse_args(argv)
    report = collect()
    problems = report["problems"]
    if args.json:
        print(json.dumps(report, indent=2))
        return 1 if problems else 0

    rows = {"python": report["python"], "platform": report["platform"]}
    rows.update(report["packages"])
    rows.update(report["optional_packages"])
    rows["MotherDuck token"] = "set" if report["motherduck_token_set"] else "not set"
    rows["duckdb:// engine"] = "see problems" if problems else "ok"
    for label, value in rows.items():
        print(f"{label:<18} {value or 'not installed'}")
    for problem in problems:
        print(f"\nProblem: {problem}")
    print(f"\nDocs: {report['docs']}\nFor agents: {report['docs_for_agents']}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
