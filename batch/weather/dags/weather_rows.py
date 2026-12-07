"""Turns an Open-Meteo answer into bronze rows and into the text ClickHouse reads. Pure functions, no I/O."""
from __future__ import annotations

import json
from datetime import datetime

import weather_settings as cfg


def to_clickhouse_datetime(value: str) -> str:
    """'2026-01-01T00:00' -> '2026-01-01 00:00:00'."""
    return datetime.strptime(value, "%Y-%m-%dT%H:%M").strftime("%Y-%m-%d %H:%M:%S")


def rows_from_response(city: dict, payload: dict, batch_id: str) -> list[dict]:
    """One bronze row per hour of the answer. Raises ValueError on a malformed answer."""
    hourly = _checked_hourly(payload)
    rows = []
    for index, stamp in enumerate(hourly["time"]):
        values = {variable: hourly[variable][index] for variable in cfg.HOURLY_VARIABLES}
        # Hours the archive does not have yet come back as all-null: skip them.
        if all(value is None for value in values.values()):
            continue
        rows.append(_row_for_hour(city, stamp, values, batch_id))
    return rows


def _checked_hourly(payload: dict) -> dict:
    """The `hourly` part of the answer, after checking that every variable has one value per timestamp."""
    hourly = payload.get("hourly") if isinstance(payload, dict) else None
    if not hourly or "time" not in hourly:
        raise ValueError("Open-Meteo response has no hourly.time")
    for variable in cfg.HOURLY_VARIABLES:
        if variable not in hourly:
            raise ValueError(f"Open-Meteo response is missing hourly.{variable}")
        if len(hourly[variable]) != len(hourly["time"]):
            raise ValueError(
                f"hourly.{variable} has {len(hourly[variable])} values for {len(hourly['time'])} timestamps"
            )
    return hourly


def _row_for_hour(city: dict, stamp: str, values: dict, batch_id: str) -> dict:
    if values["weather_code"] is not None:
        values = {**values, "weather_code": int(round(values["weather_code"]))}
    return {
        "city": city["city"],
        "country": city["country"],
        "latitude": city["latitude"],
        "longitude": city["longitude"],
        "observed_at": to_clickhouse_datetime(stamp),
        **values,
        "_batch_id": batch_id,
    }


def to_json_each_row(rows: list[dict]) -> str:
    """ClickHouse's JSONEachRow format: one JSON object per line."""
    return "\n".join(json.dumps(row, separators=(",", ":")) for row in rows)
