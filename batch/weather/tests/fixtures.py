"""Shared test data. Importing this module also makes the weather_*.py modules importable."""
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dags"))

SEOUL = {"city": "Seoul", "country": "South Korea", "latitude": 37.57, "longitude": 126.98}

GOOD_PAYLOAD = {
    "hourly": {
        "time": ["2026-01-01T00:00", "2026-01-01T01:00"],
        "temperature_2m": [-3.1, -3.4],
        "relative_humidity_2m": [60, 61],
        "apparent_temperature": [-6.0, -6.5],
        "precipitation": [0.0, 0.0],
        "pressure_msl": [1024.0, 1024.5],
        "cloud_cover": [10, 20],
        "wind_speed_10m": [8.0, 9.0],
        "weather_code": [0.0, 1.0],
    }
}


def reply(status=200, payload=None, text=None, headers=None):
    """A fake requests.Response."""
    body = text if text is not None else json.dumps(payload if payload is not None else GOOD_PAYLOAD)

    def parse_json():
        try:
            return json.loads(body)
        except json.JSONDecodeError as error:  # what requests raises for an empty or non-JSON body
            raise requests.exceptions.JSONDecodeError(str(error), body, 0) from error

    return SimpleNamespace(status_code=status, text=body, headers=headers or {}, json=parse_json)
