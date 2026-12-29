"""End-to-end tests for YAML DAGs, incremental watermarks, and HTTP API connector."""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from etlflow.cli import main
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

    before = out_path.read_bytes()
    preview = runner.run(spec, dry_run=True).task_reports[0]
    assert preview.rows_extracted == 1
    assert preview.rows_loaded == 0
    assert preview.previous_watermark == preview.new_watermark == "2026-12-02T00:00:00Z"
    assert out_path.read_bytes() == before

    # A preview must not consume the pending row.
    r3 = runner.run(spec)
    assert r3.task_reports[0].rows_loaded == 1
    assert r3.task_reports[0].new_watermark == "2026-12-03T00:00:00Z"

    loaded = json.loads(out_path.read_text(encoding="utf-8"))
    assert len(loaded) == 3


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


@pytest.mark.parametrize("dry_run", [False, True])
def test_blocking_quality_error_aborts_load(tmp_path: Path, dry_run: bool) -> None:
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
        runner.run(spec, dry_run=dry_run)
    assert not out_path.exists()


def test_cli_dry_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.chdir(tmp_path)
    Path("in.csv").write_text("id,amount\n1,20\n", encoding="utf-8")
    Path("preview.yaml").write_text(
        """
name: preview
tasks:
  - id: import
    source: {type: csv, path: in.csv}
    sink: {type: json, path: out/sales.json}
    incremental_column: id
""",
        encoding="utf-8",
    )
    monkeypatch.setattr("etlflow.cli.configure_logging", lambda level: None)

    main(["run", "preview.yaml", "--dry-run", "--state-db", "preview.db"])

    task = json.loads(capsys.readouterr().out)["task_reports"][0]
    assert task["rows_extracted"] == 1
    assert task["rows_loaded"] == 0
    assert task["new_watermark"] is None
    assert not (tmp_path / "out").exists()
    assert not (tmp_path / "preview.db").exists()
