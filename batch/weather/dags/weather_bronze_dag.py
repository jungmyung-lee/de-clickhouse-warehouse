"""Open-Meteo hourly weather -> ClickHouse bronze.weather_hourly_raw -> dbt (silver and gold).

* First run: backfills every city from WEATHER_BACKFILL_START (default 2026-01-01).
* Later runs: re-fetch the last few days and add anything newer (daily incremental).
* The end date is computed once per run, so every city is loaded up to the same day.
* Temporary Open-Meteo errors (HTTP 429/5xx, timeouts, empty answers) are retried inside the request.
* Safe to re-run: the bronze table is a ReplacingMergeTree, so a repeated day replaces itself.
* When every city loaded, `dbt build` refreshes silver and gold and runs the dbt tests.
  If one city failed, dbt is skipped, so silver and gold never mix fresh and stale cities.

This file only wires the tasks together. The work itself lives in the weather_*.py modules next to it.

Weather data by Open-Meteo.com (CC BY 4.0), used for non-commercial learning purposes.
"""
from __future__ import annotations

import logging
import os
from datetime import date, datetime, timedelta, timezone

import pendulum
import weather_clickhouse
import weather_dbt
import weather_load
import weather_planning
import weather_settings as cfg
from airflow.sdk import dag, task

log = logging.getLogger(__name__)


def backfill_start() -> date:
    """First day to load for a city that has no data yet (env WEATHER_BACKFILL_START)."""
    return date.fromisoformat(os.environ.get("WEATHER_BACKFILL_START", cfg.DEFAULT_BACKFILL_START))


@dag(
    dag_id="weather_bronze_load",
    description="Open-Meteo hourly weather -> ClickHouse bronze (backfill + daily incremental), then dbt silver and gold",
    schedule="0 2 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=1),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=10),
    },
    tags=["stage3", "weather", "bronze", "dbt"],
    doc_md=__doc__,
)
def weather_bronze_load():
    @task
    def create_bronze_table() -> None:
        weather_clickhouse.create_bronze_table()

    @task
    def plan_run() -> list[dict]:
        """Read the cities and fix the end date ONCE for the whole run (every city task gets the same one)."""
        today = datetime.now(timezone.utc).date()
        jobs = weather_planning.plan_run(weather_planning.read_cities(cfg.CITIES_FILE), today)
        log.info("loading %d cities up to %s", len(jobs), jobs[0]["end_date"])
        return jobs

    @task(max_active_tis_per_dag=2)
    def load_city(job: dict) -> dict:
        return weather_load.load_city(job, backfill_start())

    @task
    def summarize(results: list[dict]) -> None:
        for result in results:
            log.info("loaded: %s", result)
        log.info("total rows inserted: %d", sum(result["rows"] for result in results))

    # A failed dbt test is a data problem, not a temporary one: retry once, then show the failure.
    @task(retries=1, retry_delay=timedelta(minutes=1))
    def dbt_build() -> None:
        weather_dbt.run_dbt("build")

    table_ready = create_bronze_table()
    jobs = plan_run()
    table_ready >> jobs
    # summarize needs every load_city to succeed (default trigger rule), and dbt_build needs summarize.
    summarize(load_city.expand(job=jobs)) >> dbt_build()


weather_bronze_load()
