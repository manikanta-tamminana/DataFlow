"""Integration checks for least-privilege PostgreSQL service accounts."""

import json
import subprocess


def test_api_and_airflow_roles_are_separate_non_superusers():
    query = """
      SELECT json_build_object(
        'api_superuser', (SELECT rolsuper FROM pg_roles WHERE rolname = 'dataflow_app'),
        'airflow_superuser', (SELECT rolsuper FROM pg_roles WHERE rolname = 'dataflow_airflow'),
        'api_can_connect_airflow', has_database_privilege('dataflow_app', 'airflow', 'CONNECT'),
        'airflow_can_connect_dataflow', has_database_privilege('dataflow_airflow', 'dataflow', 'CONNECT')
      )
    """
    result = subprocess.run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "db",
            "psql",
            "-U",
            "dataflow",
            "-d",
            "postgres",
            "-At",
            "-c",
            query,
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    roles = json.loads(result.stdout.strip())
    assert roles == {
        "api_superuser": False,
        "airflow_superuser": False,
        "api_can_connect_airflow": False,
        "airflow_can_connect_dataflow": False,
    }
