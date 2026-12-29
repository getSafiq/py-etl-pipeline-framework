"""Pipeline YAML loader and DAG execution runner."""

from __future__ import annotations

import logging
import os
import re
import time
from datetime import UTC, datetime
from pathlib import Path

import httpx
import yaml

from etlflow.config import Settings
from etlflow.connectors import extract_rows, load_rows
from etlflow.dag import resolve_execution_order
from etlflow.models import PipelineRunReport, PipelineSpec, TaskRunReport
from etlflow.quality import DataQualityError, run_quality_checks
from etlflow.state import SQLiteStateStore, StateStore
from etlflow.transforms import apply_transforms

logger = logging.getLogger(__name__)
_ENV_VAR_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-(.*?))?\}")


def _expand_env(raw: str) -> str:
    def repl(match: re.Match[str]) -> str:
        var_name, default = match.group(1), match.group(2)
        val = os.getenv(var_name)
        if val is not None:
            return val
        if default is not None:
            return default
        return match.group(0)

    return _ENV_VAR_RE.sub(repl, raw)


def load_pipeline_yaml(path: str | Path) -> PipelineSpec:
    """Parse and validate a declarative YAML pipeline specification."""
    raw = Path(path).read_text(encoding="utf-8")
    expanded = _expand_env(raw)
    data = yaml.safe_load(expanded)
    return PipelineSpec.model_validate(data)


class PipelineRunner:
    """Executes YAML-defined ETL DAGs with incremental state and data-quality gates."""

    def __init__(
        self,
        *,
        state_store: StateStore | None = None,
        settings: Settings | None = None,
        http_transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.settings = settings or Settings()
        self.state_store = state_store or SQLiteStateStore(self.settings.state_db_path)
        self.http_transport = http_transport

    def run(self, spec: PipelineSpec, *, dry_run: bool = False) -> PipelineRunReport:
        """Extract, transform and check each task; dry runs skip loads and watermark updates."""
        started_at = datetime.now(UTC)
        ordered_tasks = resolve_execution_order(spec.tasks)
        reports: list[TaskRunReport] = []

        for task in ordered_tasks:
            t0 = time.perf_counter()
            prev_wm: str | None = None
            if task.incremental_column:
                prev_wm = self.state_store.get_watermark(spec.name, task.id)

            raw_rows = extract_rows(
                task.source,
                incremental_column=task.incremental_column,
                watermark=prev_wm,
                http_transport=self.http_transport,
                http_timeout=self.settings.http_timeout_seconds,
            )
            transformed = apply_transforms(raw_rows, task.transforms)
            errors, warnings = run_quality_checks(transformed, task.quality_checks)
            if errors:
                raise DataQualityError(errors)

            loaded_count = 0 if dry_run else load_rows(transformed, task.sink)

            new_wm = prev_wm
            if not dry_run and task.incremental_column and transformed:
                candidates = [
                    str(r[task.incremental_column])
                    for r in transformed
                    if r.get(task.incremental_column) is not None
                ]
                if candidates:
                    new_wm = max(candidates)
                    self.state_store.set_watermark(spec.name, task.id, new_wm)

            duration_ms = round((time.perf_counter() - t0) * 1000, 2)
            report = TaskRunReport(
                task_id=task.id,
                rows_extracted=len(raw_rows),
                rows_loaded=loaded_count,
                previous_watermark=prev_wm,
                new_watermark=new_wm,
                warnings=warnings,
                duration_ms=duration_ms,
            )
            reports.append(report)
            logger.info(
                "Task '%s' finished: extracted=%d loaded=%d duration_ms=%.2f",
                task.id,
                len(raw_rows),
                loaded_count,
                duration_ms,
            )

        return PipelineRunReport(
            pipeline_name=spec.name,
            started_at=started_at,
            finished_at=datetime.now(UTC),
            task_reports=reports,
        )
