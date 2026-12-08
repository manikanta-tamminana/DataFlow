from datetime import datetime, date, timezone
from sqlalchemy import (
    Boolean,
    Text,
    Date,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    String,
    UniqueConstraint,
    Index,
)
from sqlalchemy.orm import Mapped, mapped_column
from app.db.session import Base


class RawRecord(Base):
    __tablename__ = "raw_records"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    source: Mapped[str] = mapped_column(String(80), index=True)
    batch_id: Mapped[str] = mapped_column(String(36), index=True)
    payload: Mapped[str] = mapped_column(String)
    ingested_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(timezone.utc)
    )


class DataSource(Base):
    __tablename__ = "data_sources"
    source_id: Mapped[str] = mapped_column(String(80), primary_key=True)
    name: Mapped[str] = mapped_column(String(160), unique=True)
    source_type: Mapped[str] = mapped_column(String(20))
    location: Mapped[str] = mapped_column(String(1000))
    record_path: Mapped[str] = mapped_column(String(200), default="")
    page_param: Mapped[str | None] = mapped_column(String(80), nullable=True)
    page_size: Mapped[int] = mapped_column(Integer, default=100)
    watermark_field: Mapped[str] = mapped_column(String(80), default="order_date")
    enabled: Mapped[bool] = mapped_column(Boolean, default=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(timezone.utc)
    )
    last_ingested_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )


class SourceWatermark(Base):
    __tablename__ = "source_watermarks"
    source_id: Mapped[str] = mapped_column(String(80), primary_key=True)
    watermark_field: Mapped[str] = mapped_column(String(80))
    watermark_value: Mapped[str] = mapped_column(String(80))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(timezone.utc)
    )


class DimCustomer(Base):
    __tablename__ = "dim_customers"
    customer_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    name: Mapped[str] = mapped_column(String(160))
    email: Mapped[str] = mapped_column(String(200), index=True)
    region: Mapped[str] = mapped_column(String(80))


class DimProduct(Base):
    __tablename__ = "dim_products"
    product_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    name: Mapped[str] = mapped_column(String(160))
    category: Mapped[str] = mapped_column(String(100), index=True)
    unit_price: Mapped[float] = mapped_column(Float)


class DimDate(Base):
    __tablename__ = "dim_dates"
    date_key: Mapped[date] = mapped_column(Date, primary_key=True)
    year: Mapped[int] = mapped_column(Integer)
    month: Mapped[int] = mapped_column(Integer)
    day: Mapped[int] = mapped_column(Integer)


class FactOrder(Base):
    __tablename__ = "fact_orders"
    __table_args__ = (
        UniqueConstraint("order_id", name="uq_fact_order_id"),
        Index("ix_fact_orders_order_date", "order_date"),
    )
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    order_id: Mapped[str] = mapped_column(String(64), nullable=False)
    customer_id: Mapped[str] = mapped_column(
        ForeignKey("dim_customers.customer_id"), index=True
    )
    product_id: Mapped[str] = mapped_column(
        ForeignKey("dim_products.product_id"), index=True
    )
    order_date: Mapped[date] = mapped_column(ForeignKey("dim_dates.date_key"))
    quantity: Mapped[int] = mapped_column(Integer)
    revenue: Mapped[float] = mapped_column(Float)
    source_batch: Mapped[str] = mapped_column(String(36))


class PipelineRun(Base):
    __tablename__ = "pipeline_runs"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    pipeline_name: Mapped[str] = mapped_column(String(100), index=True)
    status: Mapped[str] = mapped_column(String(20), index=True)
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(timezone.utc)
    )
    finished_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    fetched: Mapped[int] = mapped_column(Integer, default=0)
    extracted: Mapped[int] = mapped_column(Integer, default=0)
    loaded: Mapped[int] = mapped_column(Integer, default=0)
    rejected: Mapped[int] = mapped_column(Integer, default=0)
    quality_score: Mapped[float] = mapped_column(Float, default=100)
    error: Mapped[str | None] = mapped_column(String, nullable=True)
    source_id: Mapped[str | None] = mapped_column(String(80), nullable=True, index=True)
    batch_id: Mapped[str | None] = mapped_column(String(36), nullable=True, index=True)
    is_backfill: Mapped[bool] = mapped_column(Boolean, default=False)
    backfill_start: Mapped[date | None] = mapped_column(Date, nullable=True)
    backfill_end: Mapped[date | None] = mapped_column(Date, nullable=True)
    watermark_before: Mapped[str | None] = mapped_column(String(80), nullable=True)
    watermark_after: Mapped[str | None] = mapped_column(String(80), nullable=True)
    duration_seconds: Mapped[float | None] = mapped_column(Float, nullable=True)


class RejectedRecord(Base):
    __tablename__ = "rejected_records"
    __table_args__ = (Index("ix_rejected_source_time", "source_id", "rejected_at"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    run_id: Mapped[int] = mapped_column(ForeignKey("pipeline_runs.id"), index=True)
    source_id: Mapped[str] = mapped_column(String(80), index=True)
    batch_id: Mapped[str] = mapped_column(String(36), index=True)
    order_id: Mapped[str | None] = mapped_column(String(100), nullable=True)
    reason: Mapped[str] = mapped_column(String(500))
    payload: Mapped[str] = mapped_column(Text)
    rejected_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(timezone.utc)
    )
