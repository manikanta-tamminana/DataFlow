from datetime import date
from typing import Literal
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class SourceCreate(BaseModel):
    name: str = Field(min_length=2, max_length=160)
    source_type: Literal["csv", "json", "rest"]
    location: str = Field(min_length=1, max_length=1000)
    record_path: str = Field(default="", max_length=200)
    page_param: str | None = Field(default=None, max_length=80)
    page_size: int = Field(default=100, ge=1, le=1000)
    watermark_field: str = Field(default="order_date", min_length=1, max_length=80)

    @field_validator("name", "location", "watermark_field", mode="before")
    @classmethod
    def trim_text(cls, value):
        return value.strip() if isinstance(value, str) else value


class SourceOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    source_id: str
    name: str
    source_type: str
    type: str
    location: str
    record_path: str
    page_param: str | None
    page_size: int
    watermark_field: str
    enabled: bool
    records_loaded: int = 0
    last_ingested_at: str | None = None


class PipelineRequest(BaseModel):
    source_id: str = "sample_orders"


class BackfillRequest(PipelineRequest):
    start_date: date
    end_date: date

    @model_validator(mode="after")
    def valid_range(self):
        if self.start_date > self.end_date:
            raise ValueError("start_date must be on or before end_date")
        if (self.end_date - self.start_date).days > 3660:
            raise ValueError("Backfill range cannot exceed ten years")
        return self


class SourceStatusUpdate(BaseModel):
    enabled: bool


class RunOut(BaseModel):
    id: int
    pipeline: str
    source_id: str | None
    batch_id: str | None
    status: str
    fetched: int
    extracted: int
    loaded: int
    rejected: int
    quality_score: float
    started_at: str
    finished_at: str | None
    duration_seconds: float | None
    is_backfill: bool
    backfill_start: str | None
    backfill_end: str | None
    watermark_before: str | None
    watermark_after: str | None
    error: str | None


class PipelineOut(BaseModel):
    name: str
    description: str
    schedule: str
    status: str
    last_run: str | None


class WarehouseTableOut(BaseModel):
    name: str
    description: str
    records: int


class RejectionOut(BaseModel):
    id: int
    run_id: int
    source_id: str
    batch_id: str
    order_id: str | None
    reason: str
    payload: dict
    rejected_at: str


class RejectionPage(BaseModel):
    total: int
    limit: int
    offset: int
    items: list[RejectionOut]
