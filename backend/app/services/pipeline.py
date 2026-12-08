"""Orchestrate extraction, raw audit, validation, star-schema load and checkpoints."""

import json
import logging
import time
import uuid
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.parse import parse_qsl, urlparse, urlunparse

import pandas as pd
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.core.config import settings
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
from data_engine.ingestion.sources import (
    fetch_rest,
    read_csv,
    read_json,
    _validate_public_https_url,
)
from data_engine.transformation.orders import transform_orders
from data_engine.validation.orders import validate_orders

logger = logging.getLogger("dataflow.pipeline")

ROOT_CANDIDATES = [
    Path(__file__).resolve().parents[3],
    Path(__file__).resolve().parents[2],
]
SAMPLE_DIR = next(
    (
        root / "sample_data"
        for root in ROOT_CANDIDATES
        if (root / "sample_data").exists()
    ),
    ROOT_CANDIDATES[0] / "sample_data",
)
SAMPLE = SAMPLE_DIR / "orders.csv"


def ensure_sample_source(db: Session) -> DataSource:
    source = db.get(DataSource, "sample_orders")
    if source is None:
        source = DataSource(
            source_id="sample_orders",
            name="Sample e-commerce orders",
            source_type="csv",
            location="orders.csv",
            watermark_field="order_date",
            enabled=True,
        )
        db.add(source)
        db.commit()
        db.refresh(source)
    return source


def _file_path(location: str) -> Path:
    root = SAMPLE_DIR.resolve()
    path = (root / location).resolve()
    if root not in path.parents or not path.is_file():
        raise ValueError(
            "File sources must reference an existing file under sample_data/"
        )
    if path.suffix.lower() not in {".csv", ".json"}:
        raise ValueError("Only CSV and JSON source files are supported")
    return path


def extract_source(source: DataSource) -> list[dict]:
    if source.source_type == "csv":
        return read_csv(str(_file_path(source.location)))
    if source.source_type == "json":
        return read_json(str(_file_path(source.location)), source.record_path)
    if source.source_type == "rest":
        token = (
            settings.dataflow_api_token.get_secret_value()
            if settings.dataflow_api_token
            else None
        )
        return fetch_rest(
            source.location,
            record_path=source.record_path,
            page_param=source.page_param,
            page_size=source.page_size,
            bearer_token=token,
        )
    raise ValueError(f"Unsupported source type: {source.source_type}")


def validate_source_location(source_type: str, location: str) -> str:
    if source_type in {"csv", "json"}:
        _file_path(location)
        return Path(location).as_posix()
    parsed = urlparse(location)
    sensitive = {"key", "token", "secret", "api_key", "access_token", "password"}
    if any(key.lower() in sensitive for key, _ in parse_qsl(parsed.query)):
        raise ValueError(
            "Credentials must be supplied through environment configuration, not URL parameters"
        )
    _validate_public_https_url(location)
    if settings.app_env.lower() == "production":
        allowed = {
            host.strip().lower()
            for host in settings.rest_allowed_hosts.split(",")
            if host.strip()
        }
        if not allowed or parsed.hostname.lower() not in allowed:
            raise ValueError("REST source host is not in REST_ALLOWED_HOSTS")
    return location


def public_source(source: DataSource) -> dict:
    location = source.location
    if source.source_type == "rest":
        parsed = urlparse(location)
        location = urlunparse((parsed.scheme, parsed.netloc, parsed.path, "", "", ""))
    return {
        "source_id": source.source_id,
        "name": source.name,
        "type": source.source_type.upper(),
        "source_type": source.source_type,
        "enabled": source.enabled,
        "records_loaded": 0,
        "location": location,
        "status": "ready" if source.enabled else "disabled",
        "record_path": source.record_path,
        "page_param": source.page_param,
        "page_size": source.page_size,
        "watermark_field": source.watermark_field,
        "last_ingested_at": source.last_ingested_at.isoformat()
        if source.last_ingested_at
        else None,
    }


def _watermark_datetime(value: str | None) -> pd.Timestamp | None:
    if value is None:
        return None
    parsed = pd.to_datetime(value, utc=True, errors="coerce")
    return None if pd.isna(parsed) else parsed


def run_pipeline(
    db: Session,
    source: DataSource,
    *,
    start_date: date | None = None,
    end_date: date | None = None,
) -> PipelineRun:
    started = time.monotonic()
    is_backfill = start_date is not None or end_date is not None
    if is_backfill and (
        start_date is None or end_date is None or start_date > end_date
    ):
        raise ValueError("Backfills require a valid start_date and end_date")
    watermark = db.get(SourceWatermark, source.source_id)
    watermark_before = watermark.watermark_value if watermark else None
    run = PipelineRun(
        pipeline_name=f"orders:{source.source_id}",
        source_id=source.source_id,
        status="running",
        is_backfill=is_backfill,
        backfill_start=start_date,
        backfill_end=end_date,
        watermark_before=watermark_before,
    )
    db.add(run)
    db.flush()
    batch_id = str(uuid.uuid4())
    try:
        if not source.enabled:
            raise ValueError("The configured source is disabled")
        rows = extract_source(source)
        for row in rows:
            db.add(
                RawRecord(
                    source=source.source_id,
                    batch_id=batch_id,
                    payload=json.dumps(row, default=str),
                )
            )

        watermark_rejects = []
        if is_backfill:
            eligible = []
            for row in rows:
                parsed = pd.to_datetime(
                    row.get("order_date"), errors="coerce", utc=True
                )
                if pd.isna(parsed):
                    watermark_rejects.append(
                        {
                            "order_id": str(row.get("order_id", "")),
                            "reason": "Invalid order_date for backfill range",
                            "record": row,
                        }
                    )
                elif start_date <= parsed.date() <= end_date:
                    eligible.append(row)
        elif watermark:
            last_value = _watermark_datetime(watermark.watermark_value)
            eligible = []
            for row in rows:
                raw_value = row.get(source.watermark_field)
                parsed = (
                    _watermark_datetime(str(raw_value))
                    if raw_value not in (None, "")
                    else None
                )
                if parsed is None:
                    watermark_rejects.append(
                        {
                            "order_id": str(row.get("order_id", "")),
                            "reason": f"Missing or invalid watermark field: {source.watermark_field}",
                            "record": row,
                        }
                    )
                elif last_value is None or parsed > last_value:
                    eligible.append(row)
        else:
            eligible = rows
            if source.watermark_field != "order_date":
                for row in rows:
                    parsed = _watermark_datetime(
                        str(row.get(source.watermark_field, ""))
                    )
                    if parsed is None:
                        watermark_rejects.append(
                            {
                                "order_id": str(row.get("order_id", "")),
                                "reason": f"Missing or invalid watermark field: {source.watermark_field}",
                                "record": row,
                            }
                        )

        valid, transform_rejects = transform_orders(eligible)
        rejects = watermark_rejects + transform_rejects
        if not valid.empty:
            valid = validate_orders(valid)

        for item in rejects:
            db.add(
                RejectedRecord(
                    run_id=run.id,
                    source_id=source.source_id,
                    batch_id=batch_id,
                    order_id=item.get("order_id") or None,
                    reason=item["reason"],
                    payload=json.dumps(item.get("record", {}), default=str),
                )
            )

        loaded = 0
        seen_customers: set[str] = set()
        seen_products: set[str] = set()
        seen_dates: set[date] = set()
        for item in valid.to_dict(orient="records"):
            order_date = item["order_date"]
            customer_id = str(item["customer_id"])
            if (
                customer_id not in seen_customers
                and db.get(DimCustomer, customer_id) is None
            ):
                db.add(
                    DimCustomer(
                        customer_id=customer_id,
                        name=str(item["customer_name"]),
                        email=str(item["email"]),
                        region=str(item["region"]),
                    )
                )
            seen_customers.add(customer_id)
            product_id = str(item["product_id"])
            if (
                product_id not in seen_products
                and db.get(DimProduct, product_id) is None
            ):
                db.add(
                    DimProduct(
                        product_id=product_id,
                        name=str(item["product_name"]),
                        category=str(item["category"]),
                        unit_price=float(item["unit_price"]),
                    )
                )
            seen_products.add(product_id)
            if order_date not in seen_dates and db.get(DimDate, order_date) is None:
                db.add(
                    DimDate(
                        date_key=order_date,
                        year=order_date.year,
                        month=order_date.month,
                        day=order_date.day,
                    )
                )
            seen_dates.add(order_date)
            existing = db.scalar(
                select(FactOrder).where(FactOrder.order_id == str(item["order_id"]))
            )
            if existing is None:
                db.add(
                    FactOrder(
                        order_id=str(item["order_id"]),
                        customer_id=customer_id,
                        product_id=product_id,
                        order_date=order_date,
                        quantity=int(item["quantity"]),
                        revenue=float(item["revenue"]),
                        source_batch=batch_id,
                    )
                )
                loaded += 1

        run.status = "success"
        run.batch_id = batch_id
        run.fetched = len(rows)
        run.extracted = len(eligible) + len(watermark_rejects)
        run.loaded = loaded
        run.rejected = len(rejects)
        run.quality_score = round(
            100 * (run.extracted - len(rejects)) / max(run.extracted, 1), 2
        )
        run.finished_at = datetime.now(timezone.utc)
        run.duration_seconds = round(time.monotonic() - started, 3)
        if not rejects and not is_backfill and not valid.empty:
            candidates = pd.to_datetime(
                valid[source.watermark_field], utc=True, errors="coerce"
            ).dropna()
            if not candidates.empty:
                new_value = candidates.max().isoformat()
                if watermark is None:
                    watermark = SourceWatermark(
                        source_id=source.source_id,
                        watermark_field=source.watermark_field,
                        watermark_value=new_value,
                    )
                    db.add(watermark)
                elif _watermark_datetime(new_value) > _watermark_datetime(
                    watermark.watermark_value
                ):
                    watermark.watermark_value = new_value
                    watermark.updated_at = datetime.now(timezone.utc)
                run.watermark_after = watermark.watermark_value
        elif watermark:
            run.watermark_after = watermark.watermark_value
        source.last_ingested_at = datetime.now(timezone.utc)
        db.commit()
        db.refresh(run)
        return run
    except Exception as exc:
        db.rollback()
        run.status = "failed"
        run.quality_score = 0.0
        run.error = f"{type(exc).__name__}: pipeline operation failed"
        logger.error(
            json.dumps(
                {
                    "event": "pipeline_failed",
                    "run_id": run.id,
                    "source_id": source.source_id,
                    "error_type": type(exc).__name__,
                }
            )
        )
        run.finished_at = datetime.now(timezone.utc)
        run.duration_seconds = round(time.monotonic() - started, 3)
        db.add(run)
        db.commit()
        raise


def run_sample_pipeline(db: Session) -> PipelineRun:
    source = ensure_sample_source(db)
    return run_pipeline(db, source)
