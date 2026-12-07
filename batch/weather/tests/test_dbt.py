"""weather_dbt: the dbt call (the process is replaced, dbt itself is not run)."""
import unittest
from types import SimpleNamespace
from unittest import mock

import fixtures  # noqa: F401  (makes the weather_*.py modules importable)

import weather_dbt as dbt


class DbtTests(unittest.TestCase):
    def test_command_points_at_the_project(self):
        command = dbt.dbt_command("build")
        self.assertEqual(command[0], "/opt/dbt_venv/bin/dbt")
        self.assertIn("build", command)
        self.assertEqual(command[command.index("--project-dir") + 1], "/opt/airflow/dbt")
        self.assertEqual(command[command.index("--profiles-dir") + 1], "/opt/airflow/dbt")

    def test_success_returns_the_output(self):
        runner = mock.Mock(return_value=SimpleNamespace(returncode=0, stdout="PASS=19", stderr=""))
        self.assertEqual(dbt.run_dbt("build", runner=runner), "PASS=19")
        self.assertEqual(runner.call_args.kwargs["cwd"], "/opt/airflow/dbt")

    def test_failure_raises_with_the_tail_of_the_output(self):
        runner = mock.Mock(return_value=SimpleNamespace(returncode=1, stdout="FAIL 1 not_null_x", stderr="Done."))
        with self.assertRaises(RuntimeError) as caught:
            dbt.run_dbt("build", runner=runner)
        self.assertIn("exit code 1", str(caught.exception))
        self.assertIn("FAIL 1 not_null_x", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
