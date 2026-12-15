"""Check an installed wheel with Superset's REST API and a real Quack server.

Run in a dedicated environment with python -I scripts/verify_superset.py.
The test client never listens for HTTP requests. All data is disposable.
"""

from __future__ import annotations

import json
import logging
import os
import secrets
import subprocess
import sys
import tempfile
from importlib.metadata import version
from pathlib import Path
from typing import Any

from packaging.version import Version


def initialize(home: Path) -> None:
    config = home / "superset_config.py"
    config.write_text(
        """import os
TESTING = True
WTF_CSRF_ENABLED = False
TALISMAN_ENABLED = False
LOG_LEVEL = 'ERROR'
CACHE_CONFIG = {'CACHE_TYPE': 'SimpleCache'}
DATA_CACHE_CONFIG = {'CACHE_TYPE': 'SimpleCache'}
SQLALCHEMY_DATABASE_URI = 'sqlite:///' + os.path.join(os.environ['SUPERSET_HOME'], 'metadata.db')
""",
        encoding="utf-8",
    )
    os.environ.clear()
    os.environ.update(
        HOME=str(home),
        TMPDIR=str(home),
        PATH=os.pathsep.join([str(Path(sys.executable).parent), os.defpath]),
        LANG="C.UTF-8",
        FLASK_APP="superset",
        SUPERSET_HOME=str(home),
        SUPERSET_CONFIG_PATH=str(config),
        SUPERSET_SECRET_KEY=secrets.token_urlsafe(48),
    )
    # Use this interpreter for the CLI as well, even with multiple virtualenvs.
    for command in (["db", "upgrade"], ["init"]):
        subprocess.run(
            [
                sys.executable,
                "-I",
                "-c",
                "from superset.cli.main import superset; superset()",
                *command,
            ],
            cwd=home,
            check=True,
            timeout=180,
        )


def exercise_api(app: Any, client: Any, server: Any, uri: str, token: str) -> None:
    from sqlalchemy import text
    from superset import db, security_manager  # ty: ignore[unresolved-import]
    from superset.models.core import Database  # ty: ignore[unresolved-import]

    from duckdb_sqlalchemy import QuackDialect

    password = secrets.token_urlsafe(32)
    user = security_manager.add_user(
        "tester",
        "Local",
        "Tester",
        "test@example.invalid",
        security_manager.find_role("Admin"),
        password,
    )
    assert user is not None
    login = client.post("/login/", data={"username": "tester", "password": password})
    assert login.status_code == 302

    def request(
        path: str, data: dict[str, Any] | None = None, status: int = 200
    ) -> dict[str, Any]:
        url = "/api/v1/" + path
        response = client.get(url) if data is None else client.post(url, json=data)
        # Never include the request, response or URI in assertion diagnostics.
        assert token not in response.get_data(as_text=True), (
            f"{path} exposed a credential"
        )
        assert response.status_code == status, (
            f"{path} returned {response.status_code}, expected {status}"
        )
        print(f"{path} {status}", flush=True)
        return response.get_json()

    payload = {"database_name": "Quack test", "sqlalchemy_uri": uri}
    assert app.config["PREVENT_UNSAFE_DB_CONNECTIONS"]
    if Version(version("apache-superset")).major == 7:
        # The RC rejects all DuckDB URLs. Check the real policy first, then
        # exercise the driver only inside this disposable Flask test app.
        rejected = request("database/", payload, 422)
        assert "security reasons" in str(rejected["message"]["sqlalchemy_uri"])
        app.config["PREVENT_UNSAFE_DB_CONNECTIONS"] = False

    request("database/test_connection/", payload)
    db_id = request("database/", payload, 201)["id"]
    database = db.session.get(Database, db_id)
    assert database.password == token and token not in database.sqlalchemy_uri
    request(f"database/{db_id}/connection")
    with database.get_sqla_engine() as engine:
        assert type(engine.dialect) is QuackDialect
        with engine.connect() as conn:
            query = text(
                "SELECT current_database(), sum(amount) FROM orders WHERE region=:region"
            )
            assert conn.execute(query, {"region": "West"}).one() == ("shop", 30)

    assert "shop.main" in request(f"database/{db_id}/schemas/")["result"]
    tables = request(f"database/{db_id}/tables/?q=(schema_name:shop.main)")["result"]
    assert any(row["value"] == "orders" for row in tables)
    meta = request(f"database/{db_id}/table_metadata/?name=orders&schema=shop.main")
    assert [col["name"] for col in meta["columns"]] == ["id", "region", "amount"]

    def sql_lab(sql: str, client_id: str) -> list[dict[str, Any]]:
        return request(
            "sqllab/execute/",
            {
                "database_id": db_id,
                "client_id": client_id,
                "schema": "shop.main",
                "sql": sql,
                "runAsync": False,
            },
        )["data"]

    assert sorted(row["id"] for row in sql_lab(meta["selectStar"], "preview")) == [
        1,
        2,
        3,
    ]
    assert sql_lab(
        "SELECT region, sum(amount) AS total FROM main.orders GROUP BY region ORDER BY region",
        "totals",
    ) == [{"region": "East", "total": 9}, {"region": "West", "total": 30}]

    dataset = request(
        "dataset/",
        {"database": db_id, "schema": "shop.main", "table_name": "orders"},
        201,
    )
    dashboard = request("dashboard/", {"dashboard_title": "Quack test"}, 201)
    datasource_id = dataset["id"]
    metric = {
        "expressionType": "SIMPLE",
        "column": {"column_name": "amount", "type": "INTEGER"},
        "aggregate": "SUM",
        "label": "total",
    }
    filters = [{"col": "amount", "op": ">", "val": 10}]
    chart = request(
        "chart/",
        {
            "slice_name": "Sales",
            "viz_type": "table",
            "datasource_id": datasource_id,
            "datasource_type": "table",
            "params": json.dumps(
                {
                    "datasource": f"{datasource_id}__table",
                    "viz_type": "table",
                    "groupby": ["region"],
                    "metrics": [metric],
                }
            ),
            "dashboards": [dashboard["id"]],
        },
        201,
    )
    assert chart["id"]
    query = {
        "datasource": {"id": datasource_id, "type": "table"},
        "queries": [
            {
                "columns": ["region"],
                "metrics": [metric],
                "filters": filters,
                "row_limit": 10,
            }
        ],
        "result_format": "json",
        "result_type": "full",
        "force": True,
    }

    def check_chart(total: int) -> None:
        result = request("chart/data", query)["result"][0]
        assert result["data"] == [{"region": "West", "total": total}]

    check_chart(30)
    server.execute("UPDATE shop.orders SET amount=17 WHERE id=1")
    check_chart(35)


def main() -> None:
    if not __debug__:
        raise RuntimeError("Run with assertions enabled")
    with tempfile.TemporaryDirectory(prefix="duckdb-superset-") as directory:
        initialize(Path(directory))
        logging.disable(logging.CRITICAL)
        import duckdb
        from sqlalchemy.engine import URL
        from superset import create_app  # ty: ignore[unresolved-import]

        app = create_app()
        # Superset builds the 7.0.0rc3 source tag with 7.0.0 wheel metadata.
        print(
            "Superset package version",
            version("apache-superset"),
            "SQLAlchemy",
            version("sqlalchemy"),
            "DuckDB",
            duckdb.__version__,
        )
        with duckdb.connect() as server, app.app_context(), app.test_client() as client:
            server.execute("ATTACH ':memory:' AS shop")
            server.execute(
                "CREATE TABLE shop.orders(id INTEGER PRIMARY KEY, region VARCHAR, amount INTEGER)"
            )
            server.execute(
                "INSERT INTO shop.orders VALUES (1,'West',12), (2,'West',18), (3,'East',9)"
            )
            token = secrets.token_urlsafe(27)
            served = server.execute(
                "CALL quack_serve(?,token=?)", ["quack:127.0.0.1:0", token]
            ).fetchone()
            assert served is not None
            address = served[0]
            try:
                url = URL.create(
                    "duckdb+quack",
                    username="",
                    password=token,
                    host="127.0.0.1",
                    port=int(address.rsplit(":", 1)[1]),
                    database="shop",
                )
                exercise_api(
                    app,
                    client,
                    server,
                    url.render_as_string(hide_password=False),
                    token,
                )
            finally:
                server.execute("CALL quack_stop(?)", [address])
    print("Superset API checks passed, including a chart refresh from 30 to 35.")


if __name__ == "__main__":
    main()
