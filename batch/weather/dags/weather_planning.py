"""Which cities and which days to load. Pure date logic: no network, no database, no Airflow."""
from __future__ import annotations

import csv
from datetime import date, timedelta

import weather_settings as cfg


def read_cities(path: str) -> list[dict]:
    """Read cities.csv (city,country,latitude,longitude)."""
    with open(path, newline="", encoding="utf-8") as handle:
        cities = [_city_from_row(row) for row in csv.DictReader(handle)]
    if not cities:
        raise ValueError(f"No cities found in {path}")
    return cities


def _city_from_row(row: dict) -> dict:
    return {
        "city": row["city"].strip(),
        "country": row["country"].strip(),
        "latitude": float(row["latitude"]),
        "longitude": float(row["longitude"]),
    }


def archive_end_date(today: date, lag_days: int = cfg.ARCHIVE_LAG_DAYS) -> date:
    """Newest day the archive can be asked for."""
    return today - timedelta(days=lag_days)


def plan_run(cities: list[dict], today: date, lag_days: int = cfg.ARCHIVE_LAG_DAYS) -> list[dict]:
    """Give every city the same end date, so one DAG run loads all cities up to the same day."""
    end = archive_end_date(today, lag_days).isoformat()
    return [{**city, "end_date": end} for city in cities]


def city_from_job(job: dict) -> dict:
    """The city fields of a job made by plan_run (without the end date)."""
    return {key: job[key] for key in ("city", "country", "latitude", "longitude")}


def plan_window(
    last_loaded: date | None,
    backfill_start: date,
    end: date,
    overlap_days: int = cfg.OVERLAP_DAYS,
) -> tuple[date, date] | None:
    """Which days to fetch for one city, or None when there is nothing to do.

    First run (nothing in bronze): backfill from `backfill_start`.
    Later runs: start `overlap_days` days back from the last loaded day.
    """
    if last_loaded is None:
        start = backfill_start
    else:
        start = max(backfill_start, last_loaded - timedelta(days=overlap_days - 1))
    return None if start > end else (start, end)


def chunk_dates(start: date, end: date, chunk_days: int = cfg.CHUNK_DAYS) -> list[tuple[date, date]]:
    """Split [start, end] into consecutive chunks of at most `chunk_days` days."""
    chunks = []
    current = start
    while current <= end:
        chunk_end = min(current + timedelta(days=chunk_days - 1), end)
        chunks.append((current, chunk_end))
        current = chunk_end + timedelta(days=1)
    return chunks
