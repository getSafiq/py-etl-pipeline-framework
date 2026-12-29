"""End-to-end tests for YAML DAGs, incremental watermarks, and HTTP API connector."""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from etlflow.models import (
    PipelineSpec,
    QualityCheckConfig,
    SinkConfig,
    SourceConfig,
    TaskSpec,
    TransformConfig,
)
from etlflow.quality import DataQualityError
from etlflow.runner import PipelineRunner, load_pipeline_yaml
from etlflow.state import InMemoryStateStore, SQLiteStateStore


def test_incremental_csv_pipeline_with_sqlite_state(tmp_path: Path) -> None:
    csv_path = tmp_path / "events.csv"
    out_path = tmp_path / "events_clean.json"
    state_db = tmp_path / "state.db"

    csv_path.write_text(
        "id,amount,updated_at\n1,10.0,2026-12-01T00:00:00Z\n2,25.5,2026-12-02T00:00:00Z\n",
        encoding="utf-8",
    )

    yaml_path = tmp_path / "pipeline.yaml"
    yaml_path.write_text(
        f"""
name: incremental_orders
tasks:
  - id: ingest_orders
    incremental_column: updated_at
    source:
      type: csv
      path: {csv_path}
    transforms:
      - op: cast
        mapping:
          amount: float
    quality_checks:
      - type: not_null
        column: id
    sink:
      type: json
      path: {out_path}
      mode: append
""",
        encoding="utf-8",
    )

    spec = load_pipeline_yaml(yaml_path)
    runner = PipelineRunner(state_store=SQLiteStateStore(state_db))

    r1 = runner.run(spec)
    assert r1.task_reports[0].rows_loaded == 2
    assert r1.task_reports[0].new_watermark == "2026-12-02T00:00:00Z"

    # Second run without new rows loads 0 rows
    r2 = runner.run(spec)
    assert r2.task_reports[0].rows_loaded == 0

    # Append a newer row and re-run
    with csv_path.open("a", encoding="utf-8") as fh:
        fh.write("3,99.0,2026-12-03T00:00:00Z\n")

    r3 = runner.run(spec)
    assert r3.task_reports[0].rows_loaded == 1
    assert r3.task_reports[0].new_watermark == "2026-12-03T00:00:00Z"

    loaded = json.loads(out_path.read_text(encoding="utf-8"))
    assert len(loaded) == 3


def test_incremental_jsonl_pipeline(tmp_path: Path) -> None:
    source = tmp_path / "events.ndjson"
    target = tmp_path / "out" / "events.jsonl"
    yaml_path = tmp_path / "pipeline.yaml"
    yaml_path.write_text(
        f"""
name: events
tasks:
  - id: copy
    incremental_column: updated_at
    source:
      type: jsonl
      path: {source}
    sink:
      type: jsonl
      path: {target}
      mode: append
""",
        encoding="utf-8",
    )
    spec = load_pipeline_yaml(yaml_path)
    runner = PipelineRunner(state_store=InMemoryStateStore())
    first = {"updated_at": "2026-01-02", "tags": ["café", None], "message": "a\nb"}
    source.write_text("\n" + json.dumps(first, ensure_ascii=False), encoding="utf-8")
    report = runner.run(spec).task_reports[0]
    assert report.rows_loaded == 1
    assert report.new_watermark == "2026-01-02"
    assert runner.run(spec).task_reports[0].rows_loaded == 0

    second = {"updated_at": "2026-01-03", "count": 2}
    with source.open("a", encoding="utf-8") as fh:
        fh.write('\n{"updated_at":"2026-01-01"}\n{"updated_at":null}\n' + json.dumps(second))
    report = runner.run(spec).task_reports[0]
    assert report.rows_extracted == report.rows_loaded == 1
    assert report.previous_watermark == "2026-01-02"
    assert report.new_watermark == "2026-01-03"
    lines = target.read_text(encoding="utf-8").splitlines()
    assert [json.loads(line) for line in lines] == [first, second]


def test_jsonl_append_without_final_newline_and_overwrite(tmp_path: Path) -> None:
    source = tmp_path / "input.jsonl"
    target = tmp_path / "output.jsonl"
    source.write_text('{"id": 2}\n', encoding="utf-8")
    target.write_text('{"id": 1}', encoding="utf-8")
    task = TaskSpec(
        id="copy",
        source=SourceConfig(type="jsonl", path=str(source)),
        sink=SinkConfig(type="jsonl", path=str(target), mode="append"),
    )
    spec = PipelineSpec(name="events", tasks=[task])
    runner = PipelineRunner(state_store=InMemoryStateStore())
    runner.run(spec)
    lines = target.read_text(encoding="utf-8").splitlines()
    assert [json.loads(line) for line in lines] == [{"id": 1}, {"id": 2}]

    task.sink.mode = "overwrite"
    runner.run(spec)
    assert json.loads(target.read_text(encoding="utf-8")) == {"id": 2}
    source.write_text("", encoding="utf-8")
    assert runner.run(spec).task_reports[0].rows_loaded == 0
    assert target.read_bytes() == b""


@pytest.mark.parametrize("bad_line", ["[]", "{"])
def test_invalid_jsonl_row_aborts_before_load(tmp_path: Path, bad_line: str) -> None:
    source = tmp_path / "bad.jsonl"
    target = tmp_path / "out.jsonl"
    source.write_text('{"id": 1}\n\n' + bad_line, encoding="utf-8")
    task = TaskSpec(
        id="copy",
        incremental_column="id",
        source=SourceConfig(type="jsonl", path=str(source)),
        sink=SinkConfig(type="jsonl", path=str(target)),
    )
    state = InMemoryStateStore()
    with pytest.raises(ValueError, match="line 3"):
        PipelineRunner(state_store=state).run(PipelineSpec(name="events", tasks=[task]))
    assert not target.exists()
    assert state.get_watermark("events", "copy") is None


def test_http_api_source_and_quality_gate(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "data": {
                    "items": [
                        {"sku": "A1", "price": 15.0},
                        {"sku": "B2", "price": 30.0},
                    ]
                }
            },
        )

    transport = httpx.MockTransport(handler)
    out_csv = tmp_path / "catalog.csv"
    spec = PipelineSpec(
        name="api_catalog",
        tasks=[
            TaskSpec(
                id="fetch_catalog",
                source=SourceConfig(
                    type="http_api",
                    url="https://api.example.test/v1/items",
                    records_key="data.items",
                ),
                transforms=[TransformConfig(op="cast", mapping={"price": "float"})],
                quality_checks=[QualityCheckConfig(type="min_rows", min_rows=2)],
                sink=SinkConfig(type="csv", path=str(out_csv)),
            )
        ],
    )
    runner = PipelineRunner(state_store=InMemoryStateStore(), http_transport=transport)
    report = runner.run(spec)
    assert report.task_reports[0].rows_loaded == 2
    assert out_csv.exists()


def test_blocking_quality_error_aborts_load(tmp_path: Path) -> None:
    csv_path = tmp_path / "bad.csv"
    out_path = tmp_path / "never.json"
    csv_path.write_text("id,val\n1,-10\n", encoding="utf-8")
    spec = PipelineSpec(
        name="strict_check",
        tasks=[
            TaskSpec(
                id="check",
                source=SourceConfig(type="csv", path=str(csv_path)),
                transforms=[TransformConfig(op="cast", mapping={"val": "int"})],
                quality_checks=[QualityCheckConfig(type="range", column="val", min_value=0)],
                sink=SinkConfig(type="json", path=str(out_path)),
            )
        ],
    )
    runner = PipelineRunner(state_store=InMemoryStateStore())
    with pytest.raises(DataQualityError):
        runner.run(spec)
    assert not out_path.exists()
