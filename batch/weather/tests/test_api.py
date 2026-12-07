"""weather_api: the Open-Meteo call and its retries (requests.get is replaced, no network)."""
import unittest
from datetime import date
from unittest import mock

import requests
from fixtures import GOOD_PAYLOAD, SEOUL, reply

import weather_api as api


class RetryDelayTests(unittest.TestCase):
    def test_backoff_doubles_and_is_capped(self):
        self.assertEqual([api.retry_delay_seconds(n) for n in range(1, 6)], [5, 10, 20, 40, 60])
        self.assertEqual(api.retry_delay_seconds(10), 60)

    def test_retry_after_wins_but_is_capped(self):
        self.assertEqual(api.retry_delay_seconds(1, retry_after=30), 30)
        self.assertEqual(api.retry_delay_seconds(1, retry_after=9999), 120)

    def test_parse_retry_after(self):
        self.assertEqual(api.parse_retry_after("7"), 7.0)
        self.assertIsNone(api.parse_retry_after(None))
        self.assertIsNone(api.parse_retry_after("Wed, 21 Oct 2026 07:28:00 GMT"))


class BuildParamsTests(unittest.TestCase):
    def test_params(self):
        params = api.build_params(SEOUL, date(2026, 1, 1), date(2026, 1, 31))
        self.assertEqual(params["start_date"], "2026-01-01")
        self.assertEqual(params["end_date"], "2026-01-31")
        self.assertEqual(params["timezone"], "UTC")
        self.assertIn("temperature_2m", params["hourly"])


class FetchArchiveTests(unittest.TestCase):
    start, end = date(2026, 1, 1), date(2026, 1, 2)

    def fetch(self, responses, **kwargs):
        """Run fetch_archive against a scripted list of answers. Returns (result, waits, number of calls)."""
        waits = []
        with mock.patch("requests.get", side_effect=responses) as fake_get:
            result = api.fetch_archive(SEOUL, self.start, self.end, sleep=waits.append, **kwargs)
        return result, waits, fake_get.call_count

    def test_success_needs_one_call_and_no_wait(self):
        result, waits, calls = self.fetch([reply()])
        self.assertEqual(result, GOOD_PAYLOAD)
        self.assertEqual((waits, calls), ([], 1))

    def test_http_500_is_retried(self):
        # The error seen on 2026-12-02: {"reason":"Something went wrong.","error":true}
        broken = reply(500, text='{"reason":"Something went wrong.","error":true}')
        result, waits, calls = self.fetch([broken, broken, reply()])
        self.assertEqual(result, GOOD_PAYLOAD)
        self.assertEqual((waits, calls), ([5, 10], 3))

    def test_http_429_waits_for_retry_after(self):
        limited = reply(429, text='{"error":true}', headers={"Retry-After": "30"})
        _, waits, _ = self.fetch([limited, reply()])
        self.assertEqual(waits, [30])

    def test_timeout_is_retried(self):
        result, waits, _ = self.fetch([requests.exceptions.ReadTimeout("Read timed out"), reply()])
        self.assertEqual(result, GOOD_PAYLOAD)
        self.assertEqual(waits, [5])

    def test_connection_error_is_retried(self):
        result, _, _ = self.fetch([requests.exceptions.ConnectionError("reset"), reply()])
        self.assertEqual(result, GOOD_PAYLOAD)

    def test_empty_body_is_retried(self):
        # "Expecting value: line 1 column 1 (char 0)" in the logs: HTTP 200 with a body that is not JSON.
        result, waits, _ = self.fetch([reply(200, text=""), reply()])
        self.assertEqual(result, GOOD_PAYLOAD)
        self.assertEqual(waits, [5])

    def test_http_400_fails_at_once(self):
        with mock.patch("requests.get", return_value=reply(400, text='{"reason":"bad date"}')) as fake_get:
            with self.assertRaises(api.FatalFetchError) as caught:
                api.fetch_archive(SEOUL, self.start, self.end, sleep=lambda _: None)
        self.assertIn("HTTP 400", str(caught.exception))
        self.assertEqual(fake_get.call_count, 1)

    def test_gives_up_after_all_attempts(self):
        waits = []
        with mock.patch("requests.get", return_value=reply(500, text="boom")) as fake_get:
            with self.assertRaises(RuntimeError) as caught:
                api.fetch_archive(SEOUL, self.start, self.end, attempts=3, sleep=waits.append)
        self.assertEqual(fake_get.call_count, 3)
        self.assertEqual(waits, [5, 10])  # no wait after the last attempt
        self.assertIn("after 3 attempts", str(caught.exception))
        self.assertIn("HTTP 500", str(caught.exception))
        self.assertNotIsInstance(caught.exception, api.FatalFetchError)


if __name__ == "__main__":
    unittest.main()
