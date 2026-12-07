"""Talks to ClickHouse over its HTTP interface (requests only, no extra driver).

Connection settings come from the environment (set in docker-compose.yaml / .env):
CLICKHOUSE_HOST, CLICKHOUSE_HTTP_PORT, CLICKHOUSE_USER, CLICKHOUSE_PASSWORD.
"""
from __future__ import annotations

import os
from datetime import date

import weather_rows
import weather_settings as cfg


def clickhouse_request(sql: str, *, body: str | None = None, params: dict | None = None, timeout: int = 120) -> str:
    """Run one statement. `params` fill {name:Type} placeholders, so values never get pasted into the query text.

    For an INSERT, the statement goes in the URL and the data in `body`.
    """
    import requests

    url, headers = _connection()
    query_params = {f"param_{name}": value for name, value in (params or {}).items()}
    if body is None:
        response = requests.post(url, params=query_params, data=sql.encode("utf-8"), headers=headers, timeout=timeout)
    else:
        response = requests.post(
            url,
            params={**query_params, "query": sql},
            data=body.encode("utf-8"),
            headers=headers,
            timeout=timeout,
        )
    if response.status_code != 200:
        raise RuntimeError(f"ClickHouse HTTP {response.status_code}: {response.text[:500]}")
    return response.text


def _connection() -> tuple[str, dict]:
    """The ClickHouse URL and the login headers, read from the environment."""
    port = os.environ.get("CLICKHOUSE_HTTP_PORT", "8123")
    headers = {
        "X-ClickHouse-User": os.environ["CLICKHOUSE_USER"],
        "X-ClickHouse-Key": os.environ["CLICKHOUSE_PASSWORD"],
    }
    return f"http://{os.environ['CLICKHOUSE_HOST']}:{port}/", headers


def create_bronze_table() -> None:
    clickhouse_request(cfg.CREATE_BRONZE_TABLE_SQL)


def get_last_loaded_date(city_name: str) -> date | None:
    """Day of the newest row already in bronze for this city, or None when there is none."""
    output = clickhouse_request(
        f"SELECT count(), toString(toDate(max(observed_at))) FROM {cfg.BRONZE_TABLE} "
        "WHERE city = {city:String} FORMAT TSV",
        params={"city": city_name},
    )
    count, day = output.strip().split("\t")
    return None if int(count) == 0 else date.fromisoformat(day)


def insert_rows(rows: list[dict]) -> int:
    """Insert bronze rows. Returns how many were sent."""
    if not rows:
        return 0
    columns = ", ".join(cfg.INSERT_COLUMNS)
    clickhouse_request(
        f"INSERT INTO {cfg.BRONZE_TABLE} ({columns}) FORMAT JSONEachRow",
        body=weather_rows.to_json_each_row(rows),
    )
    return len(rows)
