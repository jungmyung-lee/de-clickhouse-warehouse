"""Helpers for the Open-Meteo -> ClickHouse bronze load.

Nothing in this file imports Airflow, so the logic can be unit tested on its own.
The DAG (weather_bronze_dag.py) only wires these functions together.
"""
from __future__ import annotations

import csv
import json
import logging
import os
import subprocess
import time
from datetime import date, datetime, timedelta

log = logging.getLogger(__name__)

ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
BRONZE_TABLE = "bronze.weather_hourly_raw"

# Up to 10 variables count as one call per 2 weeks of data (Open-Meteo call weighting).
HOURLY_VARIABLES = (
    "temperature_2m",
    "relative_humidity_2m",
    "apparent_temperature",
    "precipitation",
    "pressure_msl",
    "cloud_cover",
    "wind_speed_10m",
    "weather_code",
)

INSERT_COLUMNS = (
    "city",
    "country",
    "latitude",
    "longitude",
    "observed_at",
    *HOURLY_VARIABLES,
    "_batch_id",
)

# The ERA5 archive is about 5 days behind real time.
ARCHIVE_LAG_DAYS = 5
# Every run re-fetches the last few days, because the newest ERA5 values can still be revised.
OVERLAP_DAYS = 3
# One request covers at most this many days (keeps responses small and retries cheap).
CHUNK_DAYS = 31

# Open-Meteo sometimes answers with HTTP 500/502/503/504, HTTP 429, an empty body or a timeout.
# These are temporary, so one request is tried up to FETCH_ATTEMPTS times before the task fails.
FETCH_ATTEMPTS = 5
RETRY_STATUS_CODES = frozenset({429, 500, 502, 503, 504})
BACKOFF_BASE_SECONDS = 5
BACKOFF_MAX_SECONDS = 60
RETRY_AFTER_MAX_SECONDS = 120

# dbt lives in its own virtualenv inside the Airflow image (see Dockerfile).
DBT_BIN = "/opt/dbt_venv/bin/dbt"
DBT_PROJECT_DIR = "/opt/airflow/dbt"
DBT_TIMEOUT_SECONDS = 30 * 60

# Bronze = the data as it arrived, plus ingestion metadata (_source, _batch_id, _ingested_at).
# ReplacingMergeTree keeps one row per (city, observed_at); the newest _ingested_at wins.
# That is what makes a re-load of the same days safe (idempotent).
CREATE_BRONZE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS bronze.weather_hourly_raw
(
    city                  String,
    country               String,
    latitude              Float64,
    longitude             Float64,
    observed_at           DateTime('UTC'),
    temperature_2m        Nullable(Float32),
    relative_humidity_2m  Nullable(Float32),
    apparent_temperature  Nullable(Float32),
    precipitation         Nullable(Float32),
    pressure_msl          Nullable(Float32),
    cloud_cover           Nullable(Float32),
    wind_speed_10m        Nullable(Float32),
    weather_code          Nullable(Int16),
    _source               LowCardinality(String) DEFAULT 'open-meteo-archive',
    _batch_id             String,
    _ingested_at          DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(_ingested_at)
PARTITION BY toYYYYMM(observed_at)
ORDER BY (city, observed_at)
"""


# --------------------------------------------------------------------------- pure logic


def read_cities(path: str) -> list[dict]:
    """Read cities.csv (city,country,latitude,longitude)."""
    with open(path, newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    cities = [
        {
            "city": row["city"].strip(),
            "country": row["country"].strip(),
            "latitude": float(row["latitude"]),
            "longitude": float(row["longitude"]),
        }
        for row in rows
    ]
    if not cities:
        raise ValueError(f"No cities found in {path}")
    return cities


def archive_end_date(today: date, lag_days: int = ARCHIVE_LAG_DAYS) -> date:
    """Newest day the archive can be asked for."""
    return today - timedelta(days=lag_days)


def plan_run(cities: list[dict], today: date, lag_days: int = ARCHIVE_LAG_DAYS) -> list[dict]:
    """Give every city the same end date, so one DAG run loads all cities up to the same day."""
    end = archive_end_date(today, lag_days).isoformat()
    return [{**city, "end_date": end} for city in cities]


def plan_window(
    last_loaded: date | None,
    backfill_start: date,
    end: date,
    overlap_days: int = OVERLAP_DAYS,
) -> tuple[date, date] | None:
    """Which days to fetch for one city, or None when there is nothing to do.

    First run (nothing in bronze): backfill from `backfill_start`.
    Later runs: start `overlap_days` days back from the last loaded day.
    """
    if last_loaded is None:
        start = backfill_start
    else:
        start = max(backfill_start, last_loaded - timedelta(days=overlap_days - 1))
    if start > end:
        return None
    return start, end


def chunk_dates(start: date, end: date, chunk_days: int = CHUNK_DAYS) -> list[tuple[date, date]]:
    """Split [start, end] into consecutive chunks of at most `chunk_days` days."""
    chunks = []
    current = start
    while current <= end:
        chunk_end = min(current + timedelta(days=chunk_days - 1), end)
        chunks.append((current, chunk_end))
        current = chunk_end + timedelta(days=1)
    return chunks


def build_params(city: dict, start: date, end: date) -> dict:
    return {
        "latitude": city["latitude"],
        "longitude": city["longitude"],
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "hourly": ",".join(HOURLY_VARIABLES),
        "timezone": "UTC",
    }


def to_clickhouse_datetime(value: str) -> str:
    """'2026-01-01T00:00' -> '2026-01-01 00:00:00'."""
    return datetime.strptime(value, "%Y-%m-%dT%H:%M").strftime("%Y-%m-%d %H:%M:%S")


def rows_from_response(city: dict, payload: dict, batch_id: str) -> list[dict]:
    """Turn one Open-Meteo response into bronze rows. Raises ValueError on a malformed response."""
    hourly = payload.get("hourly") if isinstance(payload, dict) else None
    if not hourly or "time" not in hourly:
        raise ValueError("Open-Meteo response has no hourly.time")
    times = hourly["time"]
    for variable in HOURLY_VARIABLES:
        if variable not in hourly:
            raise ValueError(f"Open-Meteo response is missing hourly.{variable}")
        if len(hourly[variable]) != len(times):
            raise ValueError(f"hourly.{variable} has {len(hourly[variable])} values for {len(times)} timestamps")

    rows = []
    for index, stamp in enumerate(times):
        values = {variable: hourly[variable][index] for variable in HOURLY_VARIABLES}
        # Hours the archive does not have yet come back as all-null: skip them.
        if all(value is None for value in values.values()):
            continue
        if values["weather_code"] is not None:
            values["weather_code"] = int(round(values["weather_code"]))
        rows.append(
            {
                "city": city["city"],
                "country": city["country"],
                "latitude": city["latitude"],
                "longitude": city["longitude"],
                "observed_at": to_clickhouse_datetime(stamp),
                **values,
                "_batch_id": batch_id,
            }
        )
    return rows


def to_json_each_row(rows: list[dict]) -> str:
    return "\n".join(json.dumps(row, separators=(",", ":")) for row in rows)


# --------------------------------------------------------------------------- I/O


class FatalFetchError(RuntimeError):
    """A request that trying again cannot fix (for example HTTP 400: the parameters are wrong)."""


def retry_delay_seconds(attempt: int, retry_after: float | None = None) -> float:
    """Seconds to wait after failed attempt number `attempt` (1, 2, 3, ...).

    The server's Retry-After header wins (capped); otherwise the wait doubles each time: 5, 10, 20, 40 ... up to 60.
    """
    if retry_after is not None:
        return min(max(retry_after, 0), RETRY_AFTER_MAX_SECONDS)
    return min(BACKOFF_BASE_SECONDS * 2 ** (attempt - 1), BACKOFF_MAX_SECONDS)


def parse_retry_after(value: str | None) -> float | None:
    """Retry-After as seconds, or None when it is missing or not a plain number."""
    try:
        return float(value) if value is not None else None
    except ValueError:
        return None


def fetch_archive(
    city: dict,
    start: date,
    end: date,
    timeout: int = 60,
    attempts: int = FETCH_ATTEMPTS,
    sleep=time.sleep,
) -> dict:
    """Call the Open-Meteo archive API for one city and one date range.

    Temporary problems (HTTP 429/5xx, timeouts, connection errors, an empty or non-JSON body)
    are retried with a growing wait. Other HTTP errors raise FatalFetchError at once.
    """
    import requests  # imported here so the pure functions above need no extra package

    last_error: Exception | None = None
    for attempt in range(1, attempts + 1):
        retry_after = None
        try:
            response = requests.get(ARCHIVE_URL, params=build_params(city, start, end), timeout=timeout)
            if response.status_code == 200:
                return response.json()  # ValueError when the body is empty or not JSON
            message = f"Open-Meteo HTTP {response.status_code}: {response.text[:300]}"
            if response.status_code not in RETRY_STATUS_CODES:
                raise FatalFetchError(message)
            retry_after = parse_retry_after(response.headers.get("Retry-After"))
            last_error = RuntimeError(message)
        except FatalFetchError:
            raise
        except (requests.exceptions.RequestException, ValueError) as error:
            last_error = error

        if attempt < attempts:
            wait = retry_delay_seconds(attempt, retry_after)
            log.warning(
                "%s %s..%s: attempt %d/%d failed (%s); retrying in %.0f s",
                city["city"], start, end, attempt, attempts, last_error, wait,
            )
            sleep(wait)

    raise RuntimeError(
        f"Open-Meteo still failing for {city['city']} {start}..{end} after {attempts} attempts: {last_error}"
    ) from last_error


def clickhouse_request(sql: str, *, body: str | None = None, params: dict | None = None, timeout: int = 120) -> str:
    """Run one statement through the ClickHouse HTTP interface.

    Connection settings come from the environment (set in docker-compose.yaml / .env).
    `params` fill {name:Type} placeholders in the SQL, so values never get pasted into the query text.
    """
    import requests

    url = f"http://{os.environ['CLICKHOUSE_HOST']}:{os.environ.get('CLICKHOUSE_HTTP_PORT', '8123')}/"
    headers = {
        "X-ClickHouse-User": os.environ["CLICKHOUSE_USER"],
        "X-ClickHouse-Key": os.environ["CLICKHOUSE_PASSWORD"],
    }
    query_params = {f"param_{name}": value for name, value in (params or {}).items()}
    if body is None:
        response = requests.post(url, params=query_params, data=sql.encode("utf-8"), headers=headers, timeout=timeout)
    else:
        # INSERT: the statement goes in the URL, the data in the body.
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


def create_bronze_table() -> None:
    clickhouse_request(CREATE_BRONZE_TABLE_SQL)


def get_last_loaded_date(city_name: str) -> date | None:
    """Day of the newest row already in bronze for this city, or None when there is none."""
    output = clickhouse_request(
        f"SELECT count(), toString(toDate(max(observed_at))) FROM {BRONZE_TABLE} "
        "WHERE city = {city:String} FORMAT TSV",
        params={"city": city_name},
    )
    count, day = output.strip().split("\t")
    return None if int(count) == 0 else date.fromisoformat(day)


def insert_rows(rows: list[dict]) -> int:
    if not rows:
        return 0
    columns = ", ".join(INSERT_COLUMNS)
    clickhouse_request(
        f"INSERT INTO {BRONZE_TABLE} ({columns}) FORMAT JSONEachRow",
        body=to_json_each_row(rows),
    )
    return len(rows)


# --------------------------------------------------------------------------- dbt


def dbt_command(subcommand: str = "build", dbt_bin: str = DBT_BIN, project_dir: str = DBT_PROJECT_DIR) -> list[str]:
    return [dbt_bin, "--no-use-colors", subcommand, "--project-dir", project_dir, "--profiles-dir", project_dir]


def run_dbt(
    subcommand: str = "build",
    dbt_bin: str = DBT_BIN,
    project_dir: str = DBT_PROJECT_DIR,
    runner=subprocess.run,
) -> str:
    """Run dbt, write its output to the task log and raise when it fails (a failed model or test counts)."""
    result = runner(
        dbt_command(subcommand, dbt_bin, project_dir),
        cwd=project_dir,
        capture_output=True,
        text=True,
        timeout=DBT_TIMEOUT_SECONDS,
        check=False,
    )
    output = (result.stdout or "") + (result.stderr or "")
    log.info("dbt %s output:\n%s", subcommand, output)
    if result.returncode != 0:
        raise RuntimeError(f"dbt {subcommand} failed with exit code {result.returncode}. Last lines:\n{output[-3000:]}")
    return output
