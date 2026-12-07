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
    from app.main import app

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
