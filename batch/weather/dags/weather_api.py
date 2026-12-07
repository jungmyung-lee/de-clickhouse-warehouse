"""Calls the Open-Meteo archive API. Temporary errors are retried here, so a hiccup of the API does not fail a task.

Retried (TemporaryFetchError): HTTP 429/500/502/503/504, timeouts, connection errors, an empty or non-JSON answer.
Not retried (FatalFetchError): every other HTTP error, for example 400 (wrong parameters).
"""
from __future__ import annotations

import logging
import time
from datetime import date

import weather_settings as cfg

log = logging.getLogger(__name__)


class FatalFetchError(RuntimeError):
    """A request that trying again cannot fix."""


class TemporaryFetchError(RuntimeError):
    """A request that may work if it is tried again. `retry_after` is the wait the server asked for."""

    def __init__(self, message: str, retry_after: float | None = None):
        super().__init__(message)
        self.retry_after = retry_after


def build_params(city: dict, start: date, end: date) -> dict:
    return {
        "latitude": city["latitude"],
        "longitude": city["longitude"],
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "hourly": ",".join(cfg.HOURLY_VARIABLES),
        "timezone": "UTC",
    }


def retry_delay_seconds(attempt: int, retry_after: float | None = None) -> float:
    """Seconds to wait after failed attempt number `attempt` (1, 2, 3, ...).

    The server's Retry-After wins (capped); otherwise the wait doubles each time: 5, 10, 20, 40 ... up to 60.
    """
    if retry_after is not None:
        return min(max(retry_after, 0), cfg.RETRY_AFTER_MAX_SECONDS)
    return min(cfg.BACKOFF_BASE_SECONDS * 2 ** (attempt - 1), cfg.BACKOFF_MAX_SECONDS)


def parse_retry_after(value: str | None) -> float | None:
    """Retry-After as seconds, or None when it is missing or not a plain number."""
    try:
        return float(value) if value is not None else None
    except ValueError:
        return None


def _request_once(city: dict, start: date, end: date, timeout: int) -> dict:
    """One request. Returns the answer, or raises TemporaryFetchError / FatalFetchError."""
    import requests  # imported here so the other functions need no extra package

    try:
        response = requests.get(cfg.ARCHIVE_URL, params=build_params(city, start, end), timeout=timeout)
    except requests.exceptions.RequestException as error:
        raise TemporaryFetchError(str(error)) from error
    if response.status_code == 200:
        return _json_or_temporary_error(response)
    message = f"Open-Meteo HTTP {response.status_code}: {response.text[:300]}"
    if response.status_code in cfg.RETRY_STATUS_CODES:
        raise TemporaryFetchError(message, parse_retry_after(response.headers.get("Retry-After")))
    raise FatalFetchError(message)


def _json_or_temporary_error(response) -> dict:
    try:
        return response.json()
    except ValueError as error:  # an empty body or a non-JSON body
        raise TemporaryFetchError(f"answer is not JSON: {error}") from error


def fetch_archive(
    city: dict,
    start: date,
    end: date,
    timeout: int = cfg.REQUEST_TIMEOUT_SECONDS,
    attempts: int = cfg.FETCH_ATTEMPTS,
    sleep=time.sleep,
) -> dict:
    """Open-Meteo answer for one city and one date range, retrying temporary errors with a growing wait."""
    last_error: TemporaryFetchError | None = None
    for attempt in range(1, attempts + 1):
        try:
            return _request_once(city, start, end, timeout)
        except TemporaryFetchError as error:
            last_error = error
            if attempt < attempts:
                _wait_before_retry(city, start, end, attempt, attempts, error, sleep)
    raise RuntimeError(
        f"Open-Meteo still failing for {city['city']} {start}..{end} after {attempts} attempts: {last_error}"
    ) from last_error


def _wait_before_retry(city, start, end, attempt, attempts, error, sleep) -> None:
    wait = retry_delay_seconds(attempt, error.retry_after)
    log.warning(
        "%s %s..%s: attempt %d/%d failed (%s); retrying in %.0f s",
        city["city"], start, end, attempt, attempts, error, wait,
    )
    sleep(wait)
