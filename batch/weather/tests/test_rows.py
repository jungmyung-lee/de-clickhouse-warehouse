"""weather_rows: Open-Meteo answer -> bronze rows."""
import json
import unittest

from fixtures import GOOD_PAYLOAD, SEOUL

import weather_rows as rows
import weather_settings as cfg


class RowsFromResponseTests(unittest.TestCase):
    def test_one_row_per_hour(self):
        result = rows.rows_from_response(SEOUL, GOOD_PAYLOAD, "batch1")
        self.assertEqual(len(result), 2)
        self.assertEqual(result[0]["observed_at"], "2026-01-01 00:00:00")
        self.assertEqual(result[1]["weather_code"], 1)
        self.assertEqual(result[0]["_batch_id"], "batch1")

    def test_all_null_hours_are_skipped(self):
        payload = json.loads(json.dumps(GOOD_PAYLOAD))
        for variable in cfg.HOURLY_VARIABLES:
            payload["hourly"][variable][1] = None
        self.assertEqual(len(rows.rows_from_response(SEOUL, payload, "b")), 1)

    def test_a_partly_null_hour_is_kept(self):
        payload = json.loads(json.dumps(GOOD_PAYLOAD))
        payload["hourly"]["temperature_2m"][1] = None
        result = rows.rows_from_response(SEOUL, payload, "b")
        self.assertEqual(len(result), 2)
        self.assertIsNone(result[1]["temperature_2m"])

    def test_answer_without_hourly_raises(self):
        with self.assertRaises(ValueError):
            rows.rows_from_response(SEOUL, {"error": True}, "b")

    def test_missing_variable_raises(self):
        payload = json.loads(json.dumps(GOOD_PAYLOAD))
        del payload["hourly"]["pressure_msl"]
        with self.assertRaisesRegex(ValueError, "pressure_msl"):
            rows.rows_from_response(SEOUL, payload, "b")

    def test_wrong_number_of_values_raises(self):
        payload = json.loads(json.dumps(GOOD_PAYLOAD))
        payload["hourly"]["precipitation"] = [0.0]
        with self.assertRaisesRegex(ValueError, "precipitation"):
            rows.rows_from_response(SEOUL, payload, "b")


class FormatTests(unittest.TestCase):
    def test_datetime_format(self):
        self.assertEqual(rows.to_clickhouse_datetime("2026-01-01T05:00"), "2026-01-01 05:00:00")

    def test_json_each_row_is_one_object_per_line(self):
        text = rows.to_json_each_row([{"a": 1}, {"a": 2}])
        self.assertEqual(text.split("\n"), ['{"a":1}', '{"a":2}'])


if __name__ == "__main__":
    unittest.main()
