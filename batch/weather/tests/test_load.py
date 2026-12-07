"""weather_load: one city end to end, with the API and ClickHouse replaced."""
import unittest
from datetime import date
from unittest import mock

from fixtures import GOOD_PAYLOAD, SEOUL

import weather_load as load

JOB = {**SEOUL, "end_date": "2026-11-27"}
BACKFILL_START = date(2026, 1, 1)


def run(last_loaded, fetch=None):
    """Run load_city with fakes. Returns (result, fake fetch_archive, fake insert_rows, waits)."""
    waits = []
    fetch = fetch or mock.Mock(return_value=GOOD_PAYLOAD)
    with mock.patch("weather_clickhouse.get_last_loaded_date", return_value=last_loaded), \
            mock.patch("weather_api.fetch_archive", fetch), \
            mock.patch("weather_clickhouse.insert_rows", side_effect=len) as insert:
        result = load.load_city(JOB, BACKFILL_START, sleep=waits.append)
    return result, fetch, insert, waits


class LoadCityTests(unittest.TestCase):
    def test_first_run_backfills_in_chunks(self):
        result, fetch, insert, waits = run(last_loaded=None)
        chunks = fetch.call_count
        self.assertEqual(chunks, 11)  # 2026-01-01 .. 2026-11-27 in chunks of 31 days
        self.assertEqual(result["from"], "2026-01-01")
        self.assertEqual(result["to"], "2026-11-27")
        self.assertEqual(result["rows"], 2 * chunks)  # the fake answer has two hours
        self.assertEqual(len(waits), chunks)  # a pause after every request

    def test_every_chunk_ends_no_later_than_the_job_end_date(self):
        _, fetch, _, _ = run(last_loaded=None)
        ends = [call.args[2] for call in fetch.call_args_list]
        self.assertEqual(max(ends), date(2026, 11, 27))

    def test_later_run_only_fetches_the_last_days(self):
        result, fetch, _, _ = run(last_loaded=date(2026, 11, 26))
        self.assertEqual(fetch.call_count, 1)
        self.assertEqual(result["from"], "2026-11-24")

    def test_the_last_loaded_day_is_fetched_again(self):
        result, fetch, _, _ = run(last_loaded=date(2026, 11, 27))
        self.assertEqual(fetch.call_count, 1)
        self.assertEqual(result["from"], "2026-11-25")  # 3 days: the last loaded day and the 2 before it

    def test_start_after_end_date_means_nothing_to_load(self):
        job = {**JOB, "end_date": "2025-12-31"}  # before the backfill start
        with mock.patch("weather_clickhouse.get_last_loaded_date", return_value=None), \
                mock.patch("weather_api.fetch_archive") as fetch:
            result = load.load_city(job, BACKFILL_START, sleep=lambda _: None)
        self.assertEqual(result, {"city": "Seoul", "rows": 0})
        fetch.assert_not_called()

    def test_a_failing_request_stops_the_city(self):
        fetch = mock.Mock(side_effect=RuntimeError("Open-Meteo still failing"))
        with self.assertRaises(RuntimeError):
            run(last_loaded=None, fetch=fetch)


if __name__ == "__main__":
    unittest.main()
