"""Runs dbt (silver and gold) from Airflow. dbt has its own virtualenv in the Airflow image (see Dockerfile)."""
from __future__ import annotations

import logging
import subprocess

import weather_settings as cfg

log = logging.getLogger(__name__)


def dbt_command(
    subcommand: str = "build", dbt_bin: str = cfg.DBT_BIN, project_dir: str = cfg.DBT_PROJECT_DIR
) -> list[str]:
    return [dbt_bin, "--no-use-colors", subcommand, "--project-dir", project_dir, "--profiles-dir", project_dir]


def run_dbt(
    subcommand: str = "build",
    dbt_bin: str = cfg.DBT_BIN,
    project_dir: str = cfg.DBT_PROJECT_DIR,
    runner=subprocess.run,
) -> str:
    """Run dbt, write its output to the task log and raise when it fails (a failed model or test counts)."""
    result = runner(
        dbt_command(subcommand, dbt_bin, project_dir),
        cwd=project_dir,
        capture_output=True,
        text=True,
        timeout=cfg.DBT_TIMEOUT_SECONDS,
        check=False,
    )
    output = (result.stdout or "") + (result.stderr or "")
    log.info("dbt %s output:\n%s", subcommand, output)
    if result.returncode != 0:
        raise RuntimeError(f"dbt {subcommand} failed with exit code {result.returncode}. Last lines:\n{output[-3000:]}")
    return output
