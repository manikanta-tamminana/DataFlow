"""Compose-backed tests for real Airflow-to-API pipeline behavior."""

import base64
import json
import os
import time
import uuid
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import pytest


AIRFLOW_URL = os.environ.get("AIRFLOW_URL", "http://localhost:8081").rstrip("/")
DATAFLOW_URL = os.environ.get("DATAFLOW_URL", "http://localhost:8000").rstrip("/")
AIRFLOW_USERNAME = os.environ["AIRFLOW_USERNAME"]
AIRFLOW_PASSWORD = os.environ["AIRFLOW_PASSWORD"]
ADMIN_TOKEN = os.environ["ADMIN_TOKEN"]
DAG_ID = "dataflow_orders"


def _request(base_url, path, *, method="GET", payload=None, auth=None, timeout=10):
    headers = {"Accept": "application/json"}
    data = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload).encode()
    if auth:
        raw = f"{auth[0]}:{auth[1]}".encode()
        headers["Authorization"] = "Basic " + base64.b64encode(raw).decode()
    request = Request(base_url + path, data=data, headers=headers, method=method)
    with urlopen(request, timeout=timeout) as response:
        body = response.read()
        return json.loads(body) if body else None


def _airflow(path, *, method="GET", payload=None):
    return _request(
        AIRFLOW_URL,
        path,
        method=method,
        payload=payload,
        auth=(AIRFLOW_USERNAME, AIRFLOW_PASSWORD),
    )


def _api(path):
    return _request(DATAFLOW_URL, path)


def _admin_api(path, *, method="GET", payload=None):
    headers = {
        "X-DataFlow-Admin-Key": ADMIN_TOKEN,
        "Accept": "application/json",
    }
    data = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload).encode()
    request = Request(DATAFLOW_URL + path, data=data, headers=headers, method=method)
    with urlopen(request, timeout=10) as response:
        body = response.read()
        return json.loads(body) if body else None


def _wait_until_ready():
    deadline = time.monotonic() + 240
    last_error = None
    while time.monotonic() < deadline:
        try:
            _airflow("/api/v1/health")
            _api("/api/ready")
            return
        except (OSError, URLError, HTTPError, ValueError) as exc:
            last_error = exc
            time.sleep(2)
    raise AssertionError(f"Airflow/API did not become ready: {last_error}")


def _trigger(conf):
    run_id = "manual__ci_" + uuid.uuid4().hex
    _airflow(
        f"/api/v1/dags/{DAG_ID}/dagRuns",
        method="POST",
        payload={"dag_run_id": run_id, "conf": conf},
    )
    return run_id


def _wait_for_run(run_id):
    deadline = time.monotonic() + 300
    while time.monotonic() < deadline:
        run = _airflow(f"/api/v1/dags/{DAG_ID}/dagRuns/{run_id}")
        if run["state"] in {"success", "failed"}:
            return run
        time.sleep(2)
    raise AssertionError(f"Airflow run {run_id} did not finish within 300 seconds")


def _task_instance(run_id):
    result = _airflow(
        f"/api/v1/dags/{DAG_ID}/dagRuns/{run_id}/taskInstances?limit=100"
    )
    instances = result.get("task_instances", [])
    assert len(instances) == 1, f"Expected one DAG task, got {instances!r}"
    return instances[0]


def _ensure_sample_baseline():
    # The Compose database is intentionally empty in CI. Listing sources creates
    # the bundled source, and the baseline load establishes a real watermark.
    _api("/api/sources")
    overview = _api("/api/overview")
    if overview["latest_run"] is None:
        _admin_api("/api/pipelines/run", method="POST", payload={"source_id": "sample_orders"})
        overview = _api("/api/overview")
    assert overview["latest_run"]["status"] == "success"
    return overview


@pytest.fixture(scope="module", autouse=True)
def wait_for_compose_stack():
    _wait_until_ready()
    dag = _airflow(f"/api/v1/dags/{DAG_ID}")
    if dag["is_paused"]:
        _airflow(
            f"/api/v1/dags/{DAG_ID}",
            method="PATCH",
            payload={"is_paused": False},
        )


def test_airflow_retries_failed_pipeline_then_recovers():
    _ensure_sample_baseline()
    _admin_api(
        "/api/sources/sample_orders",
        method="PATCH",
        payload={"enabled": False},
    )
    try:
        failed_run_id = _trigger({"source_id": "sample_orders"})
        failed_run = _wait_for_run(failed_run_id)
        assert failed_run["state"] == "failed"

        task = _task_instance(failed_run_id)
        assert task["state"] == "failed"
        assert task["try_number"] >= 3, f"Expected two retries, got {task!r}"

        persisted_failures = [
            run
            for run in _api("/api/runs?limit=100")
            if run["source_id"] == "sample_orders" and run["status"] == "failed"
        ]
        assert len(persisted_failures) >= 3
    finally:
        _admin_api(
            "/api/sources/sample_orders",
            method="PATCH",
            payload={"enabled": True},
        )

    recovery_run_id = _trigger({"source_id": "sample_orders"})
    recovered = _wait_for_run(recovery_run_id)
    assert recovered["state"] == "success"
    assert _task_instance(recovery_run_id)["try_number"] == 1

    overview = _api("/api/overview")
    assert overview["records_loaded"] == 60
    assert overview["latest_run"]["status"] == "success"


def test_airflow_historical_backfill_preserves_watermark():
    baseline = _ensure_sample_baseline()
    before = baseline["latest_run"]["watermark_after"]
    run_id = _trigger(
        {
            "source_id": "sample_orders",
            "start_date": "2025-01-01",
            "end_date": "2025-12-31",
        }
    )
    dag_run = _wait_for_run(run_id)
    assert dag_run["state"] == "success"

    latest = _api("/api/overview")["latest_run"]
    assert latest["status"] == "success"
    assert latest["is_backfill"] is True
    assert latest["backfill_start"] == "2025-01-01"
    assert latest["backfill_end"] == "2025-12-31"
    assert latest["extracted"] > 0
    assert latest["watermark_before"] == before
    assert latest["watermark_after"] == before
    assert _task_instance(run_id)["state"] == "success"
