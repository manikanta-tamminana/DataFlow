import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session
from sqlalchemy.pool import StaticPool
from app.db.session import Base
from app.models.warehouse import FactOrder, PipelineRun, RawRecord
from app.services.pipeline import run_sample_pipeline


def test_sample_pipeline_is_repeatable_without_duplicate_facts():
    engine = create_engine(
        "sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool
    )
    Base.metadata.create_all(engine)
    try:
        with Session(engine) as db:
            first = run_sample_pipeline(db)
            second = run_sample_pipeline(db)
            assert first.status == second.status == "success"
            assert first.loaded == 60
            assert second.loaded == 0
            assert db.scalar(select(func.count()).select_from(FactOrder)) == 60
            assert db.scalar(select(func.count()).select_from(PipelineRun)) == 2
            assert db.scalar(select(func.count()).select_from(RawRecord)) == 120
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


def test_api_health_and_analytics_use_loaded_warehouse(monkeypatch):
    from fastapi.testclient import TestClient
    from app.api.routes import get_db
    from app.core.config import settings
    from app.main import app

    monkeypatch.setattr(settings, "admin_token", None)
    engine = create_engine(
        "sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool
    )
    Base.metadata.create_all(engine)

    def override_db():
        with Session(engine) as db:
            yield db

    app.dependency_overrides[get_db] = override_db
    try:
        client = TestClient(app)
        assert client.get("/api/health").json()["status"] == "ok"
        response = client.post("/api/pipelines/run")
        assert response.status_code == 200
        assert response.json()["loaded"] == 60
        assert "dim_dates" in {
            row["name"] for row in client.get("/api/warehouse").json()
        }
        metrics = client.get("/api/analytics").json()
        assert metrics["orders"] == 60
        assert metrics["revenue"] > 0
        assert len(metrics["top_products"]) == 5
    finally:
        app.dependency_overrides.pop(get_db, None)
        Base.metadata.drop_all(engine)
        engine.dispose()


def test_incremental_watermark_and_backfill_do_not_move_checkpoint():
    from datetime import date
    from app.models.warehouse import SourceWatermark
    from app.services.pipeline import ensure_sample_source, run_pipeline

    engine = create_engine(
        "sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool
    )
    Base.metadata.create_all(engine)
    try:
        with Session(engine) as db:
            source = ensure_sample_source(db)
            first = run_pipeline(db, source)
            checkpoint = db.get(SourceWatermark, source.source_id).watermark_value
            replay = run_pipeline(db, source)
            backfill = run_pipeline(
                db, source, start_date=date(2025, 1, 1), end_date=date(2025, 12, 31)
            )
            current = db.get(SourceWatermark, source.source_id).watermark_value
            assert first.loaded == 60 and first.watermark_after
            assert replay.extracted == 0 and replay.loaded == 0
            assert backfill.is_backfill and backfill.extracted > 0
            assert (
                backfill.loaded == 0
            )  # prior normal run already loaded those order keys
            assert current == checkpoint
            assert backfill.watermark_after == checkpoint
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


@pytest.mark.skipif(
    not __import__("os").environ.get("DATAFLOW_TEST_DATABASE_URL"),
    reason="DATAFLOW_TEST_DATABASE_URL is only configured in PostgreSQL integration runs",
)
def test_postgres_pipeline_load_is_idempotent():
    import os
    from sqlalchemy import create_engine
    from app.services.pipeline import ensure_sample_source, run_pipeline

    engine = create_engine(os.environ["DATAFLOW_TEST_DATABASE_URL"])
    Base.metadata.create_all(engine)
    try:
        with Session(engine) as db:
            source = ensure_sample_source(db)
            first = run_pipeline(db, source)
            second = run_pipeline(db, source)
            assert first.loaded == 60
            assert second.loaded == 0
            assert db.scalar(select(func.count()).select_from(FactOrder)) == 60
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


def test_failed_run_has_zero_quality_score_and_is_persisted():
    import pytest
    from app.services.pipeline import ensure_sample_source, run_pipeline

    engine = create_engine(
        "sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool
    )
    Base.metadata.create_all(engine)
    try:
        with Session(engine) as db:
            source = ensure_sample_source(db)
            source.enabled = False
            db.commit()
            with pytest.raises(ValueError):
                run_pipeline(db, source)
            failed = db.scalar(select(PipelineRun).where(PipelineRun.status == "failed"))
            assert failed is not None
            assert failed.quality_score == 0.0
            assert failed.finished_at is not None
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


def test_rejected_rows_are_persisted_with_batch_and_reason(tmp_path, monkeypatch):
    import csv
    from app.models.warehouse import DataSource, RejectedRecord
    from app.services import pipeline as pipeline_service

    monkeypatch.setattr(pipeline_service, "SAMPLE_DIR", tmp_path)
    row = {
        "order_id": "bad-order",
        "customer_id": "c1",
        "customer_name": "A",
        "email": "a@example.com",
        "region": "West",
        "product_id": "p1",
        "product_name": "Thing",
        "category": "Home",
        "unit_price": "3.5",
        "quantity": "0",
        "order_date": "2025-01-02",
    }
    file_path = tmp_path / "invalid.csv"
    with file_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(row))
        writer.writeheader()
        writer.writerow(row)

    engine = create_engine(
        "sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool
    )
    Base.metadata.create_all(engine)
    try:
        with Session(engine) as db:
            source = DataSource(
                source_id="invalid_feed",
                name="Invalid feed",
                source_type="csv",
                location="invalid.csv",
                watermark_field="order_date",
                enabled=True,
            )
            db.add(source)
            db.commit()
            result = pipeline_service.run_pipeline(db, source)
            rejected = db.scalars(select(RejectedRecord)).all()
            assert result.status == "success" and result.rejected == 1
            assert rejected[0].run_id == result.id
            assert rejected[0].batch_id == result.batch_id
            assert "Invalid" in rejected[0].reason
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


def test_source_api_validation_and_safe_error_responses(monkeypatch):
    from fastapi.testclient import TestClient
    from app.api.routes import get_db
    from app.core.config import settings
    from app.main import app

    monkeypatch.setattr(settings, "admin_token", None)
    engine = create_engine(
        "sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool
    )
    Base.metadata.create_all(engine)

    def override_db():
        with Session(engine) as db:
            yield db

    app.dependency_overrides[get_db] = override_db
    try:
        client = TestClient(app)
        bad = client.post(
            "/api/sources",
            json={"name": "bad-path", "source_type": "csv", "location": "../.env"},
        )
        assert bad.status_code == 422
        assert "input" not in bad.text
        created = client.post(
            "/api/sources",
            json={
                "name": "Partner orders",
                "source_type": "csv",
                "location": "orders.csv",
            },
        )
        assert created.status_code == 201, created.text
        assert created.json()["source_type"] == "csv"
        assert created.json()["enabled"] is True
        assert created.json()["location"] == "orders.csv"
        assert {row["source_id"] for row in client.get("/api/sources").json()} >= {
            "sample_orders",
            "partner_orders",
        }

        original_env = settings.app_env
        settings.app_env = "production"
        blocked = client.post("/api/pipelines/run", json={})
        assert blocked.status_code == 503
        assert "token is not configured" in blocked.json()["detail"]
        settings.app_env = original_env
    finally:
        app.dependency_overrides.pop(get_db, None)
        Base.metadata.drop_all(engine)
        engine.dispose()


def test_rejection_api_redacts_personal_fields():
    import json
    from fastapi.testclient import TestClient
    from app.api.routes import get_db
    from app.main import app
    from app.models.warehouse import PipelineRun, RejectedRecord

    engine = create_engine(
        "sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool
    )
    Base.metadata.create_all(engine)

    def override_db():
        with Session(engine) as db:
            yield db

    app.dependency_overrides[get_db] = override_db
    try:
        with Session(engine) as db:
            run = PipelineRun(pipeline_name="test", status="success")
            db.add(run)
            db.flush()
            db.add(
                RejectedRecord(
                    run_id=run.id,
                    source_id="test",
                    batch_id="batch-1",
                    order_id="o-1",
                    reason="bad record",
                    payload=json.dumps({"email": "private@example.com", "quantity": 0}),
                )
            )
            db.commit()
        response = TestClient(app).get("/api/rejections?limit=1")
        assert response.status_code == 200
        record = response.json()["items"][0]
        assert record["payload"]["email"] == "[REDACTED]"
        assert record["payload"]["quantity"] == 0
    finally:
        app.dependency_overrides.pop(get_db, None)
        Base.metadata.drop_all(engine)
        engine.dispose()


def test_pipeline_failure_persists_failure_without_moving_watermark(
    tmp_path, monkeypatch
):
    from fastapi.testclient import TestClient
    from app.api.routes import get_db
    from app.core.config import settings
    from app.main import app
    from app.models.warehouse import DataSource, PipelineRun, SourceWatermark
    from app.services import pipeline as pipeline_service

    monkeypatch.setattr(pipeline_service, "SAMPLE_DIR", tmp_path)
    monkeypatch.setattr(settings, "admin_token", None)
    engine = create_engine(
        "sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool
    )
    Base.metadata.create_all(engine)

    def override_db():
        with Session(engine) as db:
            yield db

    app.dependency_overrides[get_db] = override_db
    try:
        with Session(engine) as db:
            db.add(
                DataSource(
                    source_id="disabled_source",
                    name="Disabled source",
                    source_type="csv",
                    location="orders.csv",
                    watermark_field="order_date",
                    enabled=False,
                )
            )
            db.commit()
        client = TestClient(app)
        response = client.post(
            "/api/pipelines/run", json={"source_id": "disabled_source"}
        )
        assert response.status_code == 500
        assert "backend logs" in response.json()["detail"]
        history = client.get("/api/runs").json()
        assert history[0]["status"] == "failed"
        assert "ValueError" in history[0]["error"]
        with Session(engine) as db:
            assert db.scalar(select(SourceWatermark)) is None
            assert db.scalar(select(func.count()).select_from(PipelineRun)) == 1
    finally:
        app.dependency_overrides.pop(get_db, None)
        Base.metadata.drop_all(engine)
        engine.dispose()
