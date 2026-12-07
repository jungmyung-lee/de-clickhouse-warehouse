"""Fixed settings of the weather batch pipeline: URLs, table names, limits and the bronze table SQL.

Nothing here runs anything. Every other weather_*.py module imports its numbers and names from this file,
so a limit or a table name is changed in exactly one place.
"""
from __future__ import annotations

# --- where the data comes from and goes to
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
BRONZE_TABLE = "bronze.weather_hourly_raw"
CITIES_FILE = "/opt/airflow/data/cities.csv"
DEFAULT_BACKFILL_START = "2026-01-01"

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

# --- which days to load
# The ERA5 archive is about 5 days behind real time.
ARCHIVE_LAG_DAYS = 5
# Every run re-fetches the last few days, because the newest ERA5 values can still be revised.
OVERLAP_DAYS = 3
# One request covers at most this many days (keeps responses small and retries cheap).
CHUNK_DAYS = 31
# Pause between API calls: far below the free limit (600/min), but polite.
THROTTLE_SECONDS = 0.5

# --- retries for temporary Open-Meteo errors (HTTP 429/5xx, timeouts, empty answers)
FETCH_ATTEMPTS = 5
RETRY_STATUS_CODES = frozenset({429, 500, 502, 503, 504})
BACKOFF_BASE_SECONDS = 5
BACKOFF_MAX_SECONDS = 60
RETRY_AFTER_MAX_SECONDS = 120
REQUEST_TIMEOUT_SECONDS = 60

# --- dbt lives in its own virtualenv inside the Airflow image (see Dockerfile)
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
