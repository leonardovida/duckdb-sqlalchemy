from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("duckdb-sqlalchemy")
except PackageNotFoundError:  # pragma: no cover - source tree import fallback
    __version__ = "2.0.1.10"
