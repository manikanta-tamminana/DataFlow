"""HTTP interface for DataFlow operations, monitoring, and analytics."""

import hmac
import json
from datetime import date
from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, Query
from sqlalchemy import func, select, text
from sqlalchemy.orm import Session

from app.core.config import settings
from app.db.session import get_db
from app.models.warehouse import (
    DataSource,
    DimCustomer,
    DimDate,
    DimProduct,
    FactOrder,
    PipelineRun,
    RawRecord,
    RejectedRecord,
    SourceWatermark,
)
from app.schemas.pipeline import (
    BackfillRequest,
    PipelineOut,
    PipelineRequest,
    RejectionPage,
    RunOut,
    SourceCreate,
    SourceOut,
    SourceStatusUpdate,
    WarehouseTableOut,
)
from app.services.pipeline import (
    ensure_sample_source,
    public_source,
    run_pipeline as execute_pipeline,
    validate_source_location,
)

router = APIRouter(prefix="/api")


def require_admin(x_dataflow_admin_key: Annotated[str | None, Header()] = None) -> None:
    token = settings.admin_token.get_secret_value() if settings.admin_token else None
    if token is None:
        if settings.app_env.lower() in {"prod", "production"}:
            raise HTTPException(503, "Admin API token is not configured")
        return
    if x_dataflow_admin_key is None or not hmac.compare_digest(
        x_dataflow_admin_key, token
    ):
        raise HTTPException(401, "Valid X-DataFlow-Admin-Key header required")


def _run_result(run: PipelineRun) -> dict:
    return {
        "id": run.id,
        "pipeline": run.pipeline_name,
        "source_id": run.source_id,
        "batch_id": run.batch_id,
        "status": run.status,
        "fetched": run.fetched,
        "extracted": run.extracted,
        "loaded": run.loaded,
        "rejected": run.rejected,
        "quality_score": run.quality_score,
        "started_at": run.started_at.isoformat(),
        "finished_at": run.finished_at.isoformat() if run.finished_at else None,
        "duration_seconds": run.duration_seconds,
        "is_backfill": run.is_backfill,
        "backfill_start": run.backfill_start.isoformat()
        if run.backfill_start
        else None,
        "backfill_end": run.backfill_end.isoformat() if run.backfill_end else None,
        "watermark_before": run.watermark_before,
        "watermark_after": run.watermark_after,
        "error": run.error,
    }


@router.get("/health")
def health():
    return {"status": "ok", "service": "dataflow-api"}


@router.get("/ready")
def readiness(db: Session = Depends(get_db)):
    try:
        db.execute(text("SELECT 1"))
        return {"status": "ready", "database": "connected"}
    except Exception as exc:
        raise HTTPException(503, "Database is not ready") from exc


@router.get("/overview")
def overview(db: Session = Depends(get_db)):
    latest = db.scalar(select(PipelineRun).order_by(PipelineRun.started_at.desc()))
    revenue = db.scalar(select(func.coalesce(func.sum(FactOrder.revenue), 0))) or 0
    count = db.scalar(select(func.count(FactOrder.id))) or 0
    return {
        "pipeline_count": db.scalar(select(func.count()).select_from(DataSource)) or 0,
        "successful_runs": db.scalar(
            select(func.count())
            .select_from(PipelineRun)
            .where(PipelineRun.status == "success")
        )
        or 0,
        "failed_runs": db.scalar(
            select(func.count())
            .select_from(PipelineRun)
            .where(PipelineRun.status == "failed")
        )
        or 0,
        "records_loaded": count,
        "revenue": float(revenue),
        "average_order_value": float(revenue / count) if count else 0,
        "latest_run": _run_result(latest) if latest else None,
    }


@router.get("/sources", response_model=list[SourceOut])
def sources(db: Session = Depends(get_db)):
    ensure_sample_source(db)
    configured = db.scalars(select(DataSource).order_by(DataSource.created_at)).all()
    output = []
    for source in configured:
        loaded = (
            db.scalar(
                select(func.coalesce(func.sum(PipelineRun.loaded), 0)).where(
                    PipelineRun.source_id == source.source_id
                )
            )
            or 0
        )
        item = public_source(source)
        item["records_loaded"] = loaded
        output.append(item)
    return output


@router.post(
    "/sources",
    status_code=201,
    response_model=SourceOut,
    dependencies=[Depends(require_admin)],
)
def create_source(payload: SourceCreate, db: Session = Depends(get_db)):
    try:
        location = validate_source_location(payload.source_type, payload.location)
    except (ValueError, OSError) as exc:
        raise HTTPException(422, str(exc)) from exc
    source_id = "".join(c.lower() if c.isalnum() else "_" for c in payload.name).strip(
        "_"
    )[:70]
    if not source_id:
        raise HTTPException(422, "Source name must contain letters or numbers")
    if db.get(DataSource, source_id) or db.scalar(
        select(DataSource).where(DataSource.name == payload.name)
    ):
        raise HTTPException(409, "A source with this ID or name already exists")
    source = DataSource(
        source_id=source_id,
        name=payload.name,
        source_type=payload.source_type,
        location=location,
        record_path=payload.record_path,
        page_param=payload.page_param,
        page_size=payload.page_size,
        watermark_field=payload.watermark_field,
        enabled=True,
    )
    db.add(source)
    db.commit()
    db.refresh(source)
    return public_source(source)


@router.patch(
    "/sources/{source_id}",
    response_model=SourceOut,
    dependencies=[Depends(require_admin)],
)
def update_source(
    source_id: str, payload: SourceStatusUpdate, db: Session = Depends(get_db)
):
    source = db.get(DataSource, source_id)
    if source is None:
        raise HTTPException(404, "Source not found")
    source.enabled = payload.enabled
    db.commit()
    return public_source(source)


@router.delete(
    "/sources/{source_id}", status_code=204, dependencies=[Depends(require_admin)]
)
def delete_source(source_id: str, db: Session = Depends(get_db)):
    if source_id == "sample_orders":
        raise HTTPException(409, "The bundled sample source cannot be deleted")
    source = db.get(DataSource, source_id)
    if source is None:
        raise HTTPException(404, "Source not found")
    if db.scalar(
        select(func.count())
        .select_from(PipelineRun)
        .where(PipelineRun.source_id == source_id)
    ):
        raise HTTPException(
            409,
            "Sources with execution history cannot be deleted; disable them instead",
        )
    db.delete(source)
    db.commit()


def _source_or_404(db: Session, source_id: str) -> DataSource:
    source = db.get(DataSource, source_id)
    if source is None:
        if source_id == "sample_orders":
            return ensure_sample_source(db)
        raise HTTPException(404, "Source not found")
    return source


def _execute(
    db: Session, source: DataSource, start: date | None = None, end: date | None = None
):
    try:
        return execute_pipeline(db, source, start_date=start, end_date=end)
    except Exception as exc:
        raise HTTPException(
            500, "Pipeline failed; inspect run history and backend logs"
        ) from exc


@router.get("/pipelines", response_model=list[PipelineOut])
def pipelines(db: Session = Depends(get_db)):
    ensure_sample_source(db)
    latest = db.scalars(
        select(PipelineRun).order_by(PipelineRun.started_at.desc()).limit(50)
    ).all()
    latest_by_source = {}
    for run in latest:
        latest_by_source.setdefault(run.source_id, run)
    sources = db.scalars(select(DataSource).order_by(DataSource.created_at)).all()
    return [
        {
            "name": source.source_id,
            "description": f"Ingest, validate, transform, and load {source.name}.",
            "schedule": "Manual / daily Airflow DAG",
            "status": latest_by_source[source.source_id].status
            if source.source_id in latest_by_source
            else "never_run",
            "last_run": latest_by_source[source.source_id].started_at.isoformat()
            if source.source_id in latest_by_source
            else None,
        }
        for source in sources
    ]


@router.post(
    "/pipelines/run", response_model=RunOut, dependencies=[Depends(require_admin)]
)
def run_pipeline(payload: PipelineRequest | None = None, db: Session = Depends(get_db)):
    source_id = payload.source_id if payload else "sample_orders"
    return _run_result(_execute(db, _source_or_404(db, source_id)))


@router.post(
    "/pipelines/backfill", response_model=RunOut, dependencies=[Depends(require_admin)]
)
def backfill(payload: BackfillRequest, db: Session = Depends(get_db)):
    source = _source_or_404(db, payload.source_id)
    return _run_result(_execute(db, source, payload.start_date, payload.end_date))


@router.get("/runs", response_model=list[RunOut])
def runs(
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
    offset: Annotated[int, Query(ge=0)] = 0,
    db: Session = Depends(get_db),
):
    items = db.scalars(
        select(PipelineRun)
        .order_by(PipelineRun.started_at.desc())
        .offset(offset)
        .limit(limit)
    ).all()
    return [_run_result(run) for run in items]


@router.get("/runs/{run_id}", response_model=RunOut)
def run_detail(run_id: int, db: Session = Depends(get_db)):
    run = db.get(PipelineRun, run_id)
    if run is None:
        raise HTTPException(404, "Pipeline run not found")
    return _run_result(run)


def _redact(value):
    sensitive = {"email", "phone", "password", "token", "secret", "address"}
    if isinstance(value, dict):
        return {
            key: "[REDACTED]" if key.lower() in sensitive else _redact(item)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_redact(item) for item in value]
    return value


@router.get("/rejections", response_model=RejectionPage)
def rejections(
    limit: Annotated[int, Query(ge=1, le=100)] = 25,
    offset: Annotated[int, Query(ge=0)] = 0,
    run_id: int | None = None,
    source_id: str | None = None,
    db: Session = Depends(get_db),
):
    query = select(RejectedRecord).order_by(RejectedRecord.rejected_at.desc())
    count_query = select(func.count()).select_from(RejectedRecord)
    if run_id is not None:
        query = query.where(RejectedRecord.run_id == run_id)
        count_query = count_query.where(RejectedRecord.run_id == run_id)
    if source_id is not None:
        query = query.where(RejectedRecord.source_id == source_id)
        count_query = count_query.where(RejectedRecord.source_id == source_id)
    items = db.scalars(query.offset(offset).limit(limit)).all()
    return {
        "total": db.scalar(count_query) or 0,
        "limit": limit,
        "offset": offset,
        "items": [
            {
                "id": item.id,
                "run_id": item.run_id,
                "source_id": item.source_id,
                "batch_id": item.batch_id,
                "order_id": item.order_id,
                "reason": item.reason,
                "payload": _redact(json.loads(item.payload)),
                "rejected_at": item.rejected_at.isoformat(),
            }
            for item in items
        ],
    }


@router.get("/quality")
def quality(db: Session = Depends(get_db)):
    items = db.scalars(
        select(PipelineRun).order_by(PipelineRun.started_at.desc()).limit(50)
    ).all()
    duplicates = (
        db.scalar(
            select(func.count())
            .select_from(RejectedRecord)
            .where(RejectedRecord.reason.like("Duplicate%"))
        )
        or 0
    )
    return {
        "validated": sum(run.extracted for run in items),
        "accepted": sum(max(run.extracted - run.rejected, 0) for run in items),
        "rejected": sum(run.rejected for run in items),
        "duplicates": duplicates,
        "score": items[0].quality_score if items else None,
        "history": [
            {
                "date": run.started_at.date().isoformat(),
                "score": run.quality_score,
                "rejected": run.rejected,
                "run_id": run.id,
            }
            for run in items
        ],
    }


@router.get("/warehouse", response_model=list[WarehouseTableOut])
def warehouse(db: Session = Depends(get_db)):
    tables = [
        ("fact_orders", FactOrder, "Order measures and dimension keys"),
        ("dim_customers", DimCustomer, "Customer profile and region"),
        ("dim_products", DimProduct, "Product and category attributes"),
        ("dim_dates", DimDate, "Calendar attributes for time-based analysis"),
        ("raw_records", RawRecord, "Source payloads with source and batch lineage"),
        ("pipeline_runs", PipelineRun, "Execution and quality history"),
        ("data_sources", DataSource, "Validated source configurations"),
        ("source_watermarks", SourceWatermark, "Incremental checkpoint state"),
        ("rejected_records", RejectedRecord, "Rejected rows and validation reasons"),
    ]
    return [
        {
            "name": name,
            "description": description,
            "records": db.scalar(select(func.count()).select_from(model)) or 0,
        }
        for name, model, description in tables
    ]


@router.get("/settings")
def application_settings():
    return {
        "environment": settings.app_env,
        "database": "postgresql"
        if settings.database_url.startswith("postgresql")
        else "sqlite",
        "rest_source_hosts_allowlisted": bool(settings.rest_allowed_hosts),
        "admin_api_protected": bool(settings.admin_token)
        or settings.app_env.lower() in {"prod", "production"},
    }


@router.get("/analytics")
def analytics(db: Session = Depends(get_db)):
    revenue, orders, quantity = db.execute(
        select(
            func.coalesce(func.sum(FactOrder.revenue), 0),
            func.count(FactOrder.id),
            func.coalesce(func.sum(FactOrder.quantity), 0),
        )
    ).one()
    monthly = db.execute(
        select(
            DimDate.year,
            DimDate.month,
            func.sum(FactOrder.revenue),
            func.count(FactOrder.id),
        )
        .join(FactOrder, FactOrder.order_date == DimDate.date_key)
        .group_by(DimDate.year, DimDate.month)
        .order_by(DimDate.year, DimDate.month)
    ).all()
    products = db.execute(
        select(
            DimProduct.name, func.sum(FactOrder.quantity), func.sum(FactOrder.revenue)
        )
        .join(FactOrder, DimProduct.product_id == FactOrder.product_id)
        .group_by(DimProduct.name)
        .order_by(func.sum(FactOrder.revenue).desc())
        .limit(5)
    ).all()
    categories = db.execute(
        select(DimProduct.category, func.sum(FactOrder.revenue))
        .join(FactOrder, DimProduct.product_id == FactOrder.product_id)
        .group_by(DimProduct.category)
        .order_by(func.sum(FactOrder.revenue).desc())
    ).all()
    regions = db.execute(
        select(DimCustomer.region, func.sum(FactOrder.revenue))
        .join(FactOrder, DimCustomer.customer_id == FactOrder.customer_id)
        .group_by(DimCustomer.region)
        .order_by(func.sum(FactOrder.revenue).desc())
    ).all()
    return {
        "revenue": float(revenue),
        "orders": orders,
        "average_order_value": float(revenue / orders) if orders else 0,
        "units": quantity,
        "monthly": [
            {"month": f"{year}-{month:02d}", "revenue": float(amount), "orders": count}
            for year, month, amount, count in monthly
        ],
        "top_products": [
            {"name": name, "units": units, "revenue": float(amount)}
            for name, units, amount in products
        ],
        "categories": [
            {"name": name, "revenue": float(amount)} for name, amount in categories
        ],
        "regions": [
            {"name": name, "revenue": float(amount)} for name, amount in regions
        ],
    }
