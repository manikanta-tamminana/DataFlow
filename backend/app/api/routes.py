from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import func, select
from sqlalchemy.orm import Session
from app.db.session import get_db
from app.models.warehouse import (
    FactOrder,
    DimProduct,
    DimCustomer,
    DimDate,
    PipelineRun,
    RawRecord,
)
from app.services.pipeline import run_sample_pipeline

router = APIRouter(prefix="/api")


@router.get("/health")
def health():
    return {"status": "ok", "service": "dataflow-api"}


@router.get("/sources")
def sources(db: Session = Depends(get_db)):
    count = db.scalar(select(func.count()).select_from(FactOrder)) or 0
    return [
        {
            "name": "Sample e-commerce CSV",
            "type": "CSV",
            "status": "ready",
            "records_loaded": count,
        }
    ]


@router.get("/pipelines")
def pipelines(db: Session = Depends(get_db)):
    latest = db.scalar(select(PipelineRun).order_by(PipelineRun.started_at.desc()))
    return [
        {
            "name": "ecommerce_orders",
            "description": "Extract, validate, transform and load the included sample order feed.",
            "schedule": "Manual / daily Airflow DAG",
            "status": latest.status if latest else "never_run",
            "last_run": latest.started_at.isoformat() if latest else None,
        }
    ]


@router.post("/pipelines/run")
def run_pipeline(db: Session = Depends(get_db)):
    try:
        run = run_sample_pipeline(db)
        return {
            "id": run.id,
            "status": run.status,
            "extracted": run.extracted,
            "loaded": run.loaded,
            "rejected": run.rejected,
            "quality_score": run.quality_score,
        }
    except Exception as exc:
        raise HTTPException(
            500, detail="Pipeline failed; inspect run history and backend logs."
        ) from exc


@router.get("/runs")
def runs(limit: int = 20, db: Session = Depends(get_db)):
    items = db.scalars(
        select(PipelineRun)
        .order_by(PipelineRun.started_at.desc())
        .limit(min(max(limit, 1), 100))
    ).all()
    return [
        {
            "id": r.id,
            "pipeline": r.pipeline_name,
            "status": r.status,
            "started_at": r.started_at.isoformat(),
            "finished_at": r.finished_at.isoformat() if r.finished_at else None,
            "extracted": r.extracted,
            "loaded": r.loaded,
            "rejected": r.rejected,
            "quality_score": r.quality_score,
            "error": r.error,
        }
        for r in items
    ]


@router.get("/quality")
def quality(db: Session = Depends(get_db)):
    runs = db.scalars(
        select(PipelineRun).order_by(PipelineRun.started_at.desc()).limit(20)
    ).all()
    return {
        "validated": sum(r.extracted for r in runs),
        "accepted": sum(r.loaded for r in runs),
        "rejected": sum(r.rejected for r in runs),
        "score": runs[0].quality_score if runs else None,
        "history": [
            {
                "date": r.started_at.date().isoformat(),
                "score": r.quality_score,
                "rejected": r.rejected,
            }
            for r in runs
        ],
    }


@router.get("/warehouse")
def warehouse(db: Session = Depends(get_db)):
    tables = [
        ("fact_orders", FactOrder, "Order line measures and dimension keys"),
        ("dim_customers", DimCustomer, "Customer profile and region"),
        ("dim_products", DimProduct, "Product and category attributes"),
        ("dim_dates", DimDate, "Calendar attributes for time-based analysis"),
        ("raw_records", RawRecord, "Source payloads with batch lineage metadata"),
        ("pipeline_runs", PipelineRun, "Execution monitoring and quality metadata"),
    ]
    return [
        {
            "name": n,
            "description": d,
            "records": db.scalar(select(func.count()).select_from(model)) or 0,
        }
        for n, model, d in tables
    ]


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
            {"month": f"{y}-{m:02d}", "revenue": float(r), "orders": o}
            for y, m, r, o in monthly
        ],
        "top_products": [
            {"name": n, "units": u, "revenue": float(r)} for n, u, r in products
        ],
        "categories": [{"name": n, "revenue": float(r)} for n, r in categories],
        "regions": [{"name": n, "revenue": float(r)} for n, r in regions],
    }
