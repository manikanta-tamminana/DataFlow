"""Tests for local secret generation and existing-volume upgrades."""

import os
import re
import shutil
import subprocess
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[2]
SECRET_KEYS = (
    "POSTGRES_ADMIN_PASSWORD",
    "DATAFLOW_DB_PASSWORD",
    "AIRFLOW_DB_PASSWORD",
    "AIRFLOW_PASSWORD",
    "ADMIN_TOKEN",
)


def _run_generator(root: Path, *args: str) -> None:
    script = root / "scripts" / "init-secrets.sh"
    script.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(REPO_ROOT / "scripts" / "init-secrets.sh", script)
    subprocess.run([str(script), *args], cwd=root, check=True, capture_output=True, text=True)


def _read_env(path: Path) -> dict[str, str]:
    return dict(line.split("=", 1) for line in path.read_text().splitlines() if "=" in line)


def test_secret_generator_creates_unique_mode_600_ignored_env(tmp_path):
    _run_generator(tmp_path)
    env_path = tmp_path / ".env"
    values = _read_env(env_path)
    secrets = [values[key] for key in SECRET_KEYS]

    assert len(set(secrets)) == len(SECRET_KEYS)
    assert all(re.fullmatch(r"[0-9a-f]{64}", value) for value in secrets)
    assert os.stat(env_path).st_mode & 0o777 == 0o600


def test_secret_upgrade_preserves_database_login_and_rotates_airflow_password(tmp_path):
    (tmp_path / ".env").write_text(
        "POSTGRES_PASSWORD=existing-local-database-secret\n"
        "AIRFLOW_USERNAME=existing-admin\n"
        "AIRFLOW_PASSWORD=existing-airflow-secret\n"
        "APP_ENV=development\n"
    )
    _run_generator(tmp_path, "--upgrade-existing")
    values = _read_env(tmp_path / ".env")

    assert values["POSTGRES_ADMIN_PASSWORD"] == "existing-local-database-secret"
    assert values["AIRFLOW_USERNAME"] == "existing-admin"
    assert values["AIRFLOW_PASSWORD"] != "existing-airflow-secret"
    assert re.fullmatch(r"[0-9a-f]{64}", values["AIRFLOW_PASSWORD"])
    assert values["DATAFLOW_DB_PASSWORD"] != values["AIRFLOW_DB_PASSWORD"]
    assert "POSTGRES_PASSWORD" not in values
    assert os.stat(tmp_path / ".env").st_mode & 0o777 == 0o600
