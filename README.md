# de-clickhouse-warehouse

Stage 3-6: realtime (NiFi) and batch (Airflow + dbt) pipelines into a ClickHouse medallion warehouse.

> Work in progress. This README grows with every step. Sections marked *(coming)* are not built yet.

## Overview

Two public data sources are loaded into one ClickHouse warehouse with **ELT**: the raw data is loaded first,
then transformed inside ClickHouse into a **Medallion Architecture**.

| Layer | ClickHouse database | Content |
|---|---|---|
| Bronze | `bronze` | Raw data exactly as ingested |
| Silver | `silver` | Cleaned and conformed data |
| Gold | `gold` | Business-ready aggregates |

| Pipeline | Source | Tooling | Status |
|---|---|---|---|
| Batch | Open-Meteo weather (historical + daily) | Airflow + dbt | done: Airflow loads bronze, then runs dbt for silver and gold |
| Realtime | Binance public trade stream (websocket) | Apache NiFi | working: flow runs end to end and is saved in `realtime/nifi/` ([details](realtime/README.md)) |

Weather data by [Open-Meteo.com](https://open-meteo.com/) (licence CC BY 4.0), used for non-commercial learning purposes.

## Repository layout

```text
.
├── docker-compose.yaml        # ClickHouse + Airflow + NiFi
├── Dockerfile                 # Airflow image with dbt in its own virtualenv
├── .env.example               # placeholders only, copy to .env
├── clickhouse/init/           # SQL that creates the medallion databases and the realtime trade tables
├── realtime/                  # realtime pipeline guide, saved NiFi flow (nifi/) and sample messages
└── batch/weather/
    ├── cities.csv             # the 10 cities to fetch
    ├── dags/                  # Airflow DAG weather_bronze_dag.py and the weather_*.py modules it uses
    ├── dbt/                   # dbt project: silver and gold models, tests
    └── tests/                 # unit tests for the helpers (no Airflow, no network needed)
```

## Prerequisites

- Docker and Docker Compose
- About 4 GB of memory available to Docker

## Quick start

1. Copy the settings file and fill in the values:

   ```bash
   cp .env.example .env
   ```

   - `CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD`: choose any values.
   - `FERNET_KEY`: generate one with
     `python3 -c "import base64,os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"`
   - `_AIRFLOW_WWW_USER_USERNAME` / `_AIRFLOW_WWW_USER_PASSWORD`: the Airflow web login.
   - `NIFI_USER` / `NIFI_PASSWORD` / `NIFI_SENSITIVE_PROPS_KEY`: the NiFi web login (password and key: at least 12 characters).

2. Start the stack (the first build takes a few minutes):

   ```bash
   docker compose up -d --build
   docker compose ps
   ```

   Every service should become `healthy` (the one-shot `airflow-init` exits after it finishes).

3. Check the warehouse. All three medallion databases must exist:

   ```bash
   docker compose exec clickhouse sh -c 'clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -q "SHOW DATABASES"'
   ```

   The output must contain `bronze`, `silver` and `gold`.

4. Open the Airflow UI at <http://localhost:8081> and sign in with the credentials from `.env`.

5. Check that dbt is available inside the Airflow image:

   ```bash
   docker compose exec airflow-scheduler /opt/dbt_venv/bin/dbt --version
   ```

Stop the stack with `docker compose down`. Do not add `-v` unless you want to delete the stored data.

## Batch pipeline: bronze load

The DAG `weather_bronze_load` loads hourly weather for the 10 cities in `batch/weather/cities.csv`
from the [Open-Meteo historical API](https://open-meteo.com/en/docs/historical-weather-api)
into `bronze.weather_hourly_raw`.

- **Backfill:** the first run loads every city from 2026-01-01 (change it with `WEATHER_BACKFILL_START`).
- **Daily incremental:** later runs (02:00 UTC) load everything newer and re-fetch the last 3 days,
  because the newest ERA5 values can still be revised. The archive is about 5 days behind real time.
- **Idempotent:** the table is a `ReplacingMergeTree` ordered by `(city, observed_at)`. Loading the same
  hour twice keeps the newest copy. Until ClickHouse merges the parts, read with `FINAL`.
- **Metadata:** every row carries `_source`, `_batch_id` and `_ingested_at`.
- **Same end date for every city:** the end date of each load is computed once per DAG run and shared by all
  city tasks, so every city is loaded up to the same day.
- **Retries for temporary API errors:** each request is tried up to 5 times with a growing wait
  (5, 10, 20, 40 s; the `Retry-After` header is used for HTTP 429). HTTP 429/500/502/503/504, timeouts, connection
  errors and empty answers count as temporary. Other errors (for example HTTP 400) fail at once. If a city still
  fails, Airflow retries the task 3 more times (1 to 10 minutes apart).
- **Friendly to the free API:** one request covers up to 31 days of one city, with a short pause between
  requests and at most 2 cities at a time (about 250 weighted calls for the full backfill, the free limit is
  10,000 per day).

Run it:

```bash
docker compose exec airflow-scheduler airflow dags unpause weather_bronze_load
docker compose exec airflow-scheduler airflow dags trigger weather_bronze_load
```

Watch the run in the Airflow UI (<http://localhost:8081>), then check the data:

```bash
docker compose exec clickhouse sh -c 'clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -q "SELECT city, count() AS hours, min(observed_at), max(observed_at) FROM bronze.weather_hourly_raw FINAL GROUP BY city ORDER BY city"'
```

Run the DAG again and the counts stay the same.

### What went wrong once, and the fix

On 2026-12-02 the scheduled run failed for 7 of 10 cities while the other 3 loaded. The task logs showed that
Open-Meteo itself was unstable for a few minutes: HTTP 500 (`Something went wrong`), answers that were not JSON,
60-second read timeouts and a few HTTP 429. The DAG had two weaknesses:

1. A single failed request failed the whole city task, so only the slow Airflow retries (1 to 10 minutes) could help.
   Now each request retries on its own (see above).
2. Every city task worked out its own end date from the clock. A task that started after midnight UTC could load
   one day more than the others. Now one `plan_run` task computes the end date once and hands it to all cities.

The cities that failed caught up by themselves on the next successful run, because the start date is derived from
what bronze already holds. Nothing was lost or duplicated.

## Batch pipeline: silver and gold (dbt)

The dbt project in `batch/weather/dbt` turns the raw bronze rows into the two upper layers.
dbt runs inside the Airflow image (`/opt/dbt_venv/bin/dbt`) and reads the ClickHouse settings from
the environment, so no secrets are stored in the project.

| Layer | Table | What it holds |
|---|---|---|
| Silver | `silver.weather_hourly` | One row per city and hour. Re-loaded duplicates removed (`FINAL`), clear column names with units, implausible values set to NULL, readable weather condition |
| Gold | `gold.weather_daily` | One row per city and day: average, minimum and maximum temperature, rain total, rainy-day flag, humidity, wind, pressure, dominant condition |
| Gold | `gold.weather_monthly` | One row per city and month, built from the daily table: averages, hottest and coldest day (`argMax` / `argMin`), rainy days |

Build the models and run all tests:

```bash
docker compose exec -w /opt/airflow/dbt airflow-scheduler /opt/dbt_venv/bin/dbt debug
docker compose exec -w /opt/airflow/dbt airflow-scheduler /opt/dbt_venv/bin/dbt build
```

`dbt debug` checks the connection. `dbt build` creates the tables in order (silver, then gold) and runs the
tests right after each model.

Tests:

- Generic: `not_null` on the key columns, `accepted_values` for the rainy-day flag.
- Singular (`tests/`): one row per city and hour in silver, values in plausible ranges, silver row count equals the
  distinct bronze hours, daily hours between 1 and 24, daily min <= avg <= max, and the daily hours add up to the
  silver rows.

Look at the result:

```bash
docker compose exec clickhouse sh -c 'clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --param_city=Seoul -q "SELECT city, month_start, avg_temperature_c, rainy_days, hottest_day FROM gold.weather_monthly WHERE city = {city:String} ORDER BY month_start"'
```

## Batch pipeline: Airflow runs dbt

The same DAG, `weather_bronze_load`, runs dbt after the load, so one run refreshes all three layers:

```text
create_bronze_table -> plan_run -> load_city (one task per city) -> summarize -> dbt_build
```

- `plan_run` reads `cities.csv` and fixes the end date for the whole run.
- `load_city` is a dynamic task mapping: one task per city, at most 2 at a time.
- `dbt_build` runs `dbt build` (silver, gold and all tests) with `/opt/dbt_venv/bin/dbt`. It starts only when
  **every** city loaded, so silver and gold never mix fresh and stale cities. If one city fails, `dbt_build` is
  skipped (shown as `upstream_failed` in the UI); fix the cause and clear the failed task, and dbt follows.
- A failed dbt model or test fails the task and the task log shows dbt's own output. dbt is retried once.
- The DAG is called `weather_bronze_load` for historical reasons; it now covers the whole batch flow.

Run it and check the last task:

```bash
docker compose exec airflow-scheduler airflow dags trigger weather_bronze_load
docker compose exec airflow-scheduler airflow dags list-runs weather_bronze_load
```

A run is `success` only when every task, including `dbt_build`, succeeded. The Grid view in the UI shows each task.

## Code layout of the batch pipeline

The DAG file only wires tasks together. The work is split into small modules, one job each, in `batch/weather/dags/`:

| File | Job |
|---|---|
| `weather_bronze_dag.py` | The Airflow DAG: tasks and their order, nothing else |
| `weather_settings.py` | Every fixed value: URLs, table names, limits, retry numbers, the bronze table SQL |
| `weather_planning.py` | Which cities and which days to load (pure date logic) |
| `weather_api.py` | The Open-Meteo request, with retries for temporary errors |
| `weather_rows.py` | Open-Meteo answer -> bronze rows (pure functions) |
| `weather_clickhouse.py` | ClickHouse over HTTP: create the table, last loaded day, insert |
| `weather_load.py` | Loads one city: pick the days, fetch chunk by chunk, insert |
| `weather_dbt.py` | Runs `dbt build` |

## Tests

Each module has its own test file in `batch/weather/tests/` (date planning, retries, response parsing, one-city
load, dbt call). They need neither Airflow nor the network. From the repository root, with `requests` installed:

```bash
python3 -m unittest discover -s batch/weather/tests -v
```

dbt has its own tests, run by `dbt build` (see above).

## Realtime pipeline: NiFi

Trades from the public Binance stream are read by Apache NiFi and loaded raw into `bronze.trades_raw`.
ClickHouse materialized views turn them into `silver.trades` (one row per trade) and `gold.trades_1m`
(one-minute candles) while the data arrives. The NiFi UI is at <https://localhost:8443/nifi>.
Setup, the flow (build it by hand or import `realtime/nifi/binance-trades-to-clickhouse.json`), checks and known limits are in [realtime/README.md](realtime/README.md).

## Troubleshooting

- **`silver` or `gold` is missing:** the init SQL only runs when ClickHouse starts with an empty data volume.
  If the volume already existed, create the databases by hand:

  ```bash
  docker compose exec -T clickhouse sh -c 'clickhouse-client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery' < clickhouse/init/01_create_medallion_databases.sql
  ```

- **A new or changed DAG file is not visible in Airflow** (`ls /opt/airflow/dags` is empty inside the container, or `DagNotFound`): the folder was replaced on the host (for example by `git switch` or `git pull`) and the containers still point at the old one. Recreate them; the data is kept in the named volumes:

  ```bash
  docker compose up -d --force-recreate
  ```

- **A city task failed with `Open-Meteo HTTP 5xx`, a timeout or `Expecting value`:** the API was unstable. The request
  already retried 5 times; the Airflow task retries 3 more times. If it still fails, clear the failed task in the UI
  (or trigger the DAG again). The next run loads whatever is missing, nothing is lost or duplicated.

- **Port already in use:** another stack (for example the Stage 1/2 Airflow on 8080 or MinIO on 9000) is running.
  Stop it first with `docker compose down` in that project's folder.

## Next steps

- Finish and verify the NiFi flow, then export it into the repository *(in progress)*
- Final README with both pipelines and demo videos *(coming)*
