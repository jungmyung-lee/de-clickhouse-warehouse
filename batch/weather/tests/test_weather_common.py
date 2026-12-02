"""Unit tests for the helpers in batch/weather/dags/weather_common.py.

They need no Airflow and no network (requests.get is replaced). Run from the repository root:

    python3 -m unittest discover -s batch/weather/tests -v
"""
import json
import sys
import unittest
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dags"))
import weather_common as wc  # noqa: E402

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


class PlanTests(unittest.TestCase):
    def test_plan_run_gives_every_city_the_same_end_date(self):
        cities = [SEOUL, {**SEOUL, "city": "Busan"}]
        jobs = wc.plan_run(cities, date(2026, 12, 2))
        self.assertEqual({job["end_date"] for job in jobs}, {"2026-11-27"})
        self.assertEqual([job["city"] for job in jobs], ["Seoul", "Busan"])
        self.assertNotIn("end_date", cities[0])  # the input is not changed

    def test_plan_window_first_run_backfills(self):
        self.assertEqual(
            wc.plan_window(None, date(2026, 1, 1), date(2026, 11, 27)),
            (date(2026, 1, 1), date(2026, 11, 27)),
        )

    def test_plan_window_later_run_re_fetches_last_days(self):
        self.assertEqual(
            wc.plan_window(date(2026, 11, 26), date(2026, 1, 1), date(2026, 11, 27)),
            (date(2026, 11, 24), date(2026, 11, 27)),
        )

    def test_plan_window_nothing_to_do(self):
        self.assertIsNone(wc.plan_window(None, date(2026, 12, 1), date(2026, 11, 27)))

    def test_chunk_dates_cover_the_range_without_gaps(self):
        chunks = wc.chunk_dates(date(2026, 1, 1), date(2026, 3, 10))
        self.assertEqual(chunks[0][0], date(2026, 1, 1))
        self.assertEqual(chunks[-1][1], date(2026, 3, 10))
        for (_, previous_end), (next_start, _) in zip(chunks, chunks[1:]):
            self.assertEqual((next_start - previous_end).days, 1)


class RowsTests(unittest.TestCase):
    def test_rows_from_response(self):
        rows = wc.rows_from_response(SEOUL, GOOD_PAYLOAD, "batch1")
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["observed_at"], "2026-01-01 00:00:00")
        self.assertEqual(rows[1]["weather_code"], 1)
        self.assertEqual(rows[0]["_batch_id"], "batch1")

    def test_all_null_hours_are_skipped(self):
        payload = json.loads(json.dumps(GOOD_PAYLOAD))
        for variable in wc.HOURLY_VARIABLES:
            payload["hourly"][variable][1] = None
        self.assertEqual(len(wc.rows_from_response(SEOUL, payload, "b")), 1)

    def test_malformed_response_raises(self):
        with self.assertRaises(ValueError):
            wc.rows_from_response(SEOUL, {"error": True}, "b")


class RetryDelayTests(unittest.TestCase):
    def test_backoff_doubles_and_is_capped(self):
        self.assertEqual([wc.retry_delay_seconds(n) for n in range(1, 6)], [5, 10, 20, 40, 60])
        self.assertEqual(wc.retry_delay_seconds(10), 60)

    def test_retry_after_wins_but_is_capped(self):
        self.assertEqual(wc.retry_delay_seconds(1, retry_after=30), 30)
        self.assertEqual(wc.retry_delay_seconds(1, retry_after=9999), 120)

    def test_parse_retry_after(self):
        self.assertEqual(wc.parse_retry_after("7"), 7.0)
        self.assertIsNone(wc.parse_retry_after(None))
        self.assertIsNone(wc.parse_retry_after("Wed, 21 Oct 2026 07:28:00 GMT"))


class FetchArchiveTests(unittest.TestCase):
    start, end = date(2026, 1, 1), date(2026, 1, 2)

    def fetch(self, responses, **kwargs):
        """Run fetch_archive against a scripted list of responses or exceptions. Returns (result, sleeps, calls)."""
        sleeps = []
        with mock.patch("requests.get", side_effect=responses) as fake_get:
            result = wc.fetch_archive(SEOUL, self.start, self.end, sleep=sleeps.append, **kwargs)
        return result, sleeps, fake_get.call_count

    def test_success_needs_one_call_and_no_wait(self):
        result, sleeps, calls = self.fetch([reply()])
        self.assertEqual(result, GOOD_PAYLOAD)
        self.assertEqual((sleeps, calls), ([], 1))

    def test_http_500_is_retried(self):
        # The error seen on 2026-12-02: {"reason":"Something went wrong.","error":true}
        broken = reply(500, text='{"reason":"Something went wrong.","error":true}')
        result, sleeps, calls = self.fetch([broken, broken, reply()])
        self.assertEqual(result, GOOD_PAYLOAD)
        self.assertEqual((sleeps, calls), ([5, 10], 3))

    def test_http_429_waits_for_retry_after(self):
        limited = reply(429, text='{"error":true}', headers={"Retry-After": "30"})
        _, sleeps, _ = self.fetch([limited, reply()])
        self.assertEqual(sleeps, [30])

    def test_timeout_is_retried(self):
        result, sleeps, _ = self.fetch([requests.exceptions.ReadTimeout("Read timed out"), reply()])
        self.assertEqual(result, GOOD_PAYLOAD)
        self.assertEqual(sleeps, [5])

    def test_connection_error_is_retried(self):
        result, _, _ = self.fetch([requests.exceptions.ConnectionError("reset"), reply()])
        self.assertEqual(result, GOOD_PAYLOAD)

    def test_empty_body_is_retried(self):
        # "Expecting value: line 1 column 1 (char 0)" in the logs: HTTP 200 with a body that is not JSON.
        result, sleeps, _ = self.fetch([reply(200, text=""), reply()])
        self.assertEqual(result, GOOD_PAYLOAD)
        self.assertEqual(sleeps, [5])

    def test_http_400_fails_at_once(self):
        with mock.patch("requests.get", return_value=reply(400, text='{"reason":"bad date"}')) as fake_get:
            with self.assertRaises(wc.FatalFetchError) as caught:
                wc.fetch_archive(SEOUL, self.start, self.end, sleep=lambda _: None)
        self.assertIn("HTTP 400", str(caught.exception))
        self.assertEqual(fake_get.call_count, 1)

    def test_gives_up_after_all_attempts(self):
        broken = reply(500, text="boom")
        sleeps = []
        with mock.patch("requests.get", return_value=broken) as fake_get:
            with self.assertRaises(RuntimeError) as caught:
                wc.fetch_archive(SEOUL, self.start, self.end, attempts=3, sleep=sleeps.append)
        self.assertEqual(fake_get.call_count, 3)
        self.assertEqual(sleeps, [5, 10])  # no wait after the last attempt
        self.assertIn("after 3 attempts", str(caught.exception))
        self.assertIn("HTTP 500", str(caught.exception))
        self.assertNotIsInstance(caught.exception, wc.FatalFetchError)


class DbtTests(unittest.TestCase):
    def test_command_points_at_the_project(self):
        command = wc.dbt_command("build")
        self.assertEqual(command[0], "/opt/dbt_venv/bin/dbt")
        self.assertIn("build", command)
        self.assertEqual(command[command.index("--project-dir") + 1], "/opt/airflow/dbt")
        self.assertEqual(command[command.index("--profiles-dir") + 1], "/opt/airflow/dbt")

    def test_success_returns_the_output(self):
        runner = mock.Mock(return_value=SimpleNamespace(returncode=0, stdout="PASS=19", stderr=""))
        self.assertEqual(wc.run_dbt("build", runner=runner), "PASS=19")
        self.assertEqual(runner.call_args.kwargs["cwd"], "/opt/airflow/dbt")

    def test_failure_raises_with_the_tail_of_the_output(self):
        runner = mock.Mock(return_value=SimpleNamespace(returncode=1, stdout="FAIL 1 not_null_x", stderr="Done."))
        with self.assertRaises(RuntimeError) as caught:
            wc.run_dbt("build", runner=runner)
        self.assertIn("exit code 1", str(caught.exception))
        self.assertIn("FAIL 1 not_null_x", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
