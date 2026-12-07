"""weather_planning: which cities and which days."""
import tempfile
import unittest
from datetime import date
from pathlib import Path

from fixtures import SEOUL

import weather_planning as planning


class RunPlanTests(unittest.TestCase):
    def test_every_city_gets_the_same_end_date(self):
        cities = [SEOUL, {**SEOUL, "city": "Busan"}]
        jobs = planning.plan_run(cities, date(2026, 12, 2))
        self.assertEqual({job["end_date"] for job in jobs}, {"2026-11-27"})
        self.assertEqual([job["city"] for job in jobs], ["Seoul", "Busan"])
        self.assertNotIn("end_date", cities[0])  # the input is not changed

    def test_city_from_job_drops_the_end_date(self):
        self.assertEqual(planning.city_from_job({**SEOUL, "end_date": "2026-11-27"}), SEOUL)


class ReadCitiesTests(unittest.TestCase):
    def read(self, text):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "cities.csv"
            path.write_text(text, encoding="utf-8")
            return planning.read_cities(str(path))

    def test_reads_and_converts_values(self):
        cities = self.read("city,country,latitude,longitude\n Seoul ,South Korea,37.57,126.98\n")
        self.assertEqual(cities, [SEOUL])

    def test_empty_file_raises(self):
        with self.assertRaises(ValueError):
            self.read("city,country,latitude,longitude\n")


class WindowTests(unittest.TestCase):
    def test_first_run_backfills(self):
        self.assertEqual(
            planning.plan_window(None, date(2026, 1, 1), date(2026, 11, 27)),
            (date(2026, 1, 1), date(2026, 11, 27)),
        )

    def test_later_run_re_fetches_the_last_days(self):
        self.assertEqual(
            planning.plan_window(date(2026, 11, 26), date(2026, 1, 1), date(2026, 11, 27)),
            (date(2026, 11, 24), date(2026, 11, 27)),
        )

    def test_never_starts_before_the_backfill_start(self):
        window = planning.plan_window(date(2026, 1, 2), date(2026, 1, 1), date(2026, 1, 10))
        self.assertEqual(window[0], date(2026, 1, 1))

    def test_nothing_to_do(self):
        self.assertIsNone(planning.plan_window(None, date(2026, 12, 1), date(2026, 11, 27)))

    def test_chunks_cover_the_range_without_gaps(self):
        chunks = planning.chunk_dates(date(2026, 1, 1), date(2026, 3, 10))
        self.assertEqual(chunks[0][0], date(2026, 1, 1))
        self.assertEqual(chunks[-1][1], date(2026, 3, 10))
        for (_, previous_end), (next_start, _) in zip(chunks, chunks[1:]):
            self.assertEqual((next_start - previous_end).days, 1)


if __name__ == "__main__":
    unittest.main()
