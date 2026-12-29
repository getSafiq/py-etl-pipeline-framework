"""Pydantic v2 models for declarative YAML ETL DAGs and execution reports."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, Literal

from pydantic import BaseModel, Field


class SourceConfig(BaseModel):
    type: Literal["csv", "jsonl", "postgres", "http_api"]
    path: str | None = None
    dsn: str | None = None
    table: str | None = None
    query: str | None = None
    url: str | None = None
    records_key: str | None = None
    headers: dict[str, str] = Field(default_factory=dict)
    params: dict[str, Any] = Field(default_factory=dict)
    watermark_param: str | None = None
    delimiter: str = ","


class TransformConfig(BaseModel):
    op: Literal["rename", "cast", "filter", "deduplicate", "drop_nulls", "compute"]
    mapping: dict[str, str] = Field(default_factory=dict)
    column: str | None = None
    operator: Literal["eq", "ne", "gt", "gte", "lt", "lte", "in"] | None = None
    value: Any = None
    columns: list[str] = Field(default_factory=list)
    target: str | None = None
    expression: Literal["multiply", "add", "concat"] | None = None
    separator: str = " "


class QualityCheckConfig(BaseModel):
    type: Literal["not_null", "unique", "range", "regex", "accepted_values", "min_rows"]
    column: str | None = None
    min_value: float | None = None
    max_value: float | None = None
    pattern: str | None = None
    values: list[Any] = Field(default_factory=list)
    min_rows: int | None = None
    severity: Literal["error", "warn"] = "error"


class SinkConfig(BaseModel):
    type: Literal["csv", "json", "jsonl", "postgres"]
    path: str | None = None
    dsn: str | None = None
    table: str | None = None
    mode: Literal["overwrite", "append"] = "overwrite"
    primary_key: str | None = None


class TaskSpec(BaseModel):
    id: str = Field(min_length=1)
    depends_on: list[str] = Field(default_factory=list)
    source: SourceConfig
    transforms: list[TransformConfig] = Field(default_factory=list)
    quality_checks: list[QualityCheckConfig] = Field(default_factory=list)
    sink: SinkConfig
    incremental_column: str | None = None


class PipelineSpec(BaseModel):
    name: str = Field(min_length=1)
    description: str = ""
    tasks: list[TaskSpec] = Field(min_length=1)


class QualityViolation(BaseModel):
    check_type: str
    column: str | None
    severity: Literal["error", "warn"]
    message: str


class TaskRunReport(BaseModel):
    task_id: str
    rows_extracted: int
    rows_loaded: int
    previous_watermark: str | None = None
    new_watermark: str | None = None
    warnings: list[QualityViolation] = Field(default_factory=list)
    duration_ms: float


class PipelineRunReport(BaseModel):
    pipeline_name: str
    started_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    finished_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    task_reports: list[TaskRunReport] = Field(default_factory=list)
