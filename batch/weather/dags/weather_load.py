"""Loads the weather of ONE city into bronze: decide the days, fetch them chunk by chunk, insert the rows."""
from __future__ import annotations

import logging
import time
import uuid
from datetime import date

import weather_api
import weather_clickhouse
import weather_planning
import weather_rows
import weather_settings as cfg

log = logging.getLogger(__name__)


def load_city(job: dict, backfill_start: date, sleep=time.sleep) -> dict:
    """Load everything one city is missing. `job` comes from weather_planning.plan_run (it holds the end date)."""
    city = weather_planning.city_from_job(job)
    window = weather_planning.plan_window(
        weather_clickhouse.get_last_loaded_date(city["city"]),
        backfill_start,
        date.fromisoformat(job["end_date"]),
    )
    if window is None:
        log.info("%s: nothing to load", city["city"])
        return {"city": city["city"], "rows": 0}
    rows = _load_window(city, window, sleep)
    return {"city": city["city"], "from": window[0].isoformat(), "to": window[1].isoformat(), "rows": rows}


def _load_window(city: dict, window: tuple[date, date], sleep) -> int:
    """Load the days of `window` in chunks. Returns the number of rows inserted."""
    batch_id = uuid.uuid4().hex
    total = 0
    for chunk_start, chunk_end in weather_planning.chunk_dates(*window):
        total += _load_chunk(city, chunk_start, chunk_end, batch_id)
        sleep(cfg.THROTTLE_SECONDS)
    return total


def _load_chunk(city: dict, start: date, end: date, batch_id: str) -> int:
    payload = weather_api.fetch_archive(city, start, end)
    rows = weather_rows.rows_from_response(city, payload, batch_id)
    inserted = weather_clickhouse.insert_rows(rows)
    log.info("%s: %s..%s -> %d rows", city["city"], start, end, inserted)
    return inserted
