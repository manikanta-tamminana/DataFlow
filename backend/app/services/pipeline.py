import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from sqlalchemy import select
from sqlalchemy.orm import Session
from app.models.warehouse import (
    RawRecord,
    DimCustomer,
    DimProduct,
    DimDate,
    FactOrder,
    PipelineRun,
)
from data_engine.ingestion.sources import read_csv
from data_engine.transformation.orders import transform_orders
from data_engine.validation.orders import validate_orders

SAMPLE_CANDIDATES = [
    Path(__file__).resolve().parents[3] / "sample_data" / "orders.csv",
    Path(__file__).resolve().parents[2] / "sample_data" / "orders.csv",
]
SAMPLE = next(
    (candidate for candidate in SAMPLE_CANDIDATES if candidate.exists()),
    SAMPLE_CANDIDATES[0],
)


def run_sample_pipeline(db: Session) -> PipelineRun:
    run = PipelineRun(pipeline_name="ecommerce_orders", status="running")
    db.add(run)
    db.flush()
    batch = str(uuid.uuid4())
    try:
        rows = read_csv(str(SAMPLE))
        for row in rows:
            db.add(
                RawRecord(source="sample_csv", batch_id=batch, payload=json.dumps(row))
            )
        valid, rejects = transform_orders(rows)
        if not valid.empty:
            valid = validate_orders(valid)
        loaded = 0
        seen_customers: set[str] = set()
        seen_products: set[str] = set()
        seen_dates = set()
        for row in valid.to_dict(orient="records"):
            d = row["order_date"]
            customer_id = str(row["customer_id"])
            if (
                customer_id not in seen_customers
                and db.get(DimCustomer, customer_id) is None
            ):
                db.add(
                    DimCustomer(
                        customer_id=customer_id,
                        name=str(row["customer_name"]),
                        email=str(row["email"]),
                        region=str(row["region"]),
                    )
                )
            seen_customers.add(customer_id)
            product_id = str(row["product_id"])
            if (
                product_id not in seen_products
                and db.get(DimProduct, product_id) is None
            ):
                db.add(
                    DimProduct(
                        product_id=product_id,
                        name=str(row["product_name"]),
                        category=str(row["category"]),
                        unit_price=float(row["unit_price"]),
                    )
                )
            seen_products.add(product_id)
            if d not in seen_dates and db.get(DimDate, d) is None:
                db.add(DimDate(date_key=d, year=d.year, month=d.month, day=d.day))
            seen_dates.add(d)
            existing = db.scalar(
                select(FactOrder).where(FactOrder.order_id == str(row["order_id"]))
            )
            if existing is None:
                db.add(
                    FactOrder(
                        order_id=str(row["order_id"]),
                        customer_id=customer_id,
                        product_id=product_id,
                        order_date=d,
                        quantity=int(row["quantity"]),
                        revenue=float(row["revenue"]),
                        source_batch=batch,
                    )
                )
                loaded += 1
        run.status = "success"
        run.extracted = len(rows)
        run.loaded = loaded
        run.rejected = len(rejects)
        run.quality_score = round(
            100 * (len(rows) - len(rejects)) / max(len(rows), 1), 2
        )
        run.finished_at = datetime.now(timezone.utc)
        db.commit()
        db.refresh(run)
        return run
    except Exception as exc:
        db.rollback()
        run.status = "failed"
        run.error = str(exc)[:1000]
        run.finished_at = datetime.now(timezone.utc)
        db.add(run)
        db.commit()
        raise
