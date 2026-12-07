"""Airflow entry point: trigger the idempotent DataFlow orders pipeline."""
from datetime import datetime, timedelta
from airflow.decorators import dag, task
import urllib.request

@dag(schedule="@daily", start_date=datetime(2025, 1, 1), catchup=False, tags=["dataflow", "ecommerce"], default_args={"retries": 2, "retry_delay": timedelta(minutes=2)})
def dataflow_orders():
    @task
    def run_pipeline():
        request = urllib.request.Request("http://api:8000/api/pipelines/run", method="POST")
        with urllib.request.urlopen(request, timeout=120) as response:
            if response.status >= 300:
                raise RuntimeError(f"DataFlow API returned HTTP {response.status}")
            return response.read().decode("utf-8")
    run_pipeline()

dataflow_orders()
