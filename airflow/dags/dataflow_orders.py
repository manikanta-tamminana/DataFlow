"""Scheduled and manual API trigger for the shared DataFlow pipeline service."""
import json
import os
import urllib.request
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.models.param import Param


_schedule = os.environ.get("DATAFLOW_AIRFLOW_SCHEDULE", "@daily")
_schedule = None if _schedule.lower() == "none" else _schedule


@dag(
    schedule=_schedule,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["dataflow", "ecommerce"],
    default_args={
        "retries": 2,
        "retry_delay": timedelta(
            seconds=int(os.environ.get("DATAFLOW_AIRFLOW_RETRY_DELAY_SECONDS", "120"))
        ),
    },
    params={
        "source_id": Param("sample_orders", type="string"),
        "start_date": Param("", type="string"),
        "end_date": Param("", type="string"),
    },
)
def dataflow_orders():
    @task(execution_timeout=timedelta(minutes=10))
    def trigger_dataflow(**context):
        params = context["params"]
        source_id = params["source_id"]
        start_date = params["start_date"]
        end_date = params["end_date"]
        if bool(start_date) != bool(end_date):
            raise ValueError("Both start_date and end_date are required for a backfill")
        if start_date:
            endpoint = "http://api:8000/api/pipelines/backfill"
            payload = {"source_id": source_id, "start_date": start_date, "end_date": end_date}
        else:
            endpoint = "http://api:8000/api/pipelines/run"
            payload = {"source_id": source_id}
        headers = {"Content-Type": "application/json"}
        token = os.environ.get("DATAFLOW_ADMIN_TOKEN")
        if token:
            headers["X-DataFlow-Admin-Key"] = token
        request = urllib.request.Request(
            endpoint,
            data=json.dumps(payload).encode("utf-8"),
            headers=headers,
            method="POST",
        )
        with urllib.request.urlopen(request, timeout=120) as response:
            if response.status >= 300:
                raise RuntimeError(f"DataFlow API returned HTTP {response.status}")
            result = json.loads(response.read().decode("utf-8"))
        if result.get("status") != "success":
            raise RuntimeError(
                f"DataFlow pipeline run {result.get('id')} finished with "
                f"status {result.get('status')}"
            )
        return result

    trigger_dataflow()


dataflow_orders()
