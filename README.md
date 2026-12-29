# py-etl-pipeline-framework

[![CI](https://github.com/getSafiq/py-etl-pipeline-framework/actions/workflows/ci.yml/badge.svg)](https://github.com/getSafiq/py-etl-pipeline-framework/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.11+](https://img.shields.io/badge/python-3.11+-3776AB.svg)](https://www.python.org/downloads/)

A **declarative, lightweight Python ETL pipeline framework** driven by **YAML DAGs**, featuring topological dependency resolution, **SQLite-persisted incremental watermarks**, declarative row transforms, **blocking/warning data-quality gates**, and built-in **PostgreSQL, CSV, JSON, JSONL, and HTTP REST API** connectors.

---

## Why / Benefits

- **Config-first pipelines**: Define multi-step ETL workflows in clean, version-controlled YAML with `${ENV_VAR:-default}` interpolation instead of repetitive boilerplate scripts.
- **Safe incremental loads out of the box**: Tracks high-watermarks per `(pipeline, task)` in SQLite (or in-memory for tests) so repeated runs only process new or updated records.
- **Shift-left data quality**: Catch nulls, duplicates, out-of-range numbers, invalid regex patterns, or unexpected enum values *before* bad data reaches your warehouse.
- **Zero orchestrator lock-in**: Run locally via the `etlflow` CLI, inside Docker, cron, GitHub Actions, or Airflow/Prefect tasks.

## Real-World Use Cases

- **Daily SaaS / ERP warehouse syncs**: Pull incremental records from REST APIs or transactional PostgreSQL tables, normalize fields, validate constraints, and upsert into analytics tables.
- **CSV / flat-file ingestion**: Clean partner CSV drops, deduplicate rows, compute derived metrics, and block corrupt files automatically.
- **Lightweight CI data validation**: Validate pipeline schemas and DAG topology with `etlflow validate` in pull requests.

## Who It's For

- Data engineers, analytics engineers, and backend developers who want a clean, testable Python ETL engine without deploying a heavyweight Spark or Airflow cluster.
- Teams looking for a readable reference implementation of DAG resolution, watermark state management, and quality gates.

---

## Features

- **YAML DAG engine** with Kahn's topological sort, cycle detection, and missing-dependency errors
- **Connectors**: CSV, JSONL, JSON array output, HTTP REST API (with nested `records_key` & watermark query params), and PostgreSQL (`psycopg` with incremental `WHERE` & `ON CONFLICT DO UPDATE` upserts)
- **Declarative transforms**: `rename`, `cast`, `filter`, `deduplicate`, `drop_nulls`, `compute`
- **Data-quality engine**: `not_null`, `unique`, `range`, `regex`, `accepted_values`, `min_rows` with `error` (blocking) and `warn` severities
- **CLI**: `etlflow validate <yaml>` and `etlflow run <yaml>` outputting structured JSON run reports

## Architecture

```mermaid
flowchart LR
    YAML["Pipeline YAML\n(+ env expansion)"] --> DAG["DAG Topological Resolver\n(Cycle Detection)"]
    DAG --> Extract["Extractors\nCSV | JSONL | HTTP API | Postgres"]
    State[("Watermark State Store\nSQLite | InMemory")] <-->|read / advance watermark| Extract
    Extract --> Transform["Declarative Transforms\ncast | filter | dedupe | compute"]
    Transform --> Quality["Data-Quality Gate\nerror (abort) | warn"]
    Quality --> Load["Loaders\nCSV | JSON | JSONL | Postgres Upsert"]
```

## Quick Start

### Local CLI

```bash
git clone https://github.com/getSafiq/py-etl-pipeline-framework.git
cd py-etl-pipeline-framework
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"

etlflow validate examples/sales_pipeline.yaml
etlflow run examples/sales_pipeline.yaml
```

### Docker

```bash
docker compose up --build
```

## Configuration

| Variable | Default | Description |
| -------- | ------- | ----------- |
| `ETLFLOW_STATE_DB_PATH` | `.etlflow_state.db` | Path to SQLite watermark state file |
| `ETLFLOW_HTTP_TIMEOUT_SECONDS` | `30.0` | Timeout for HTTP API source requests |
| `ETLFLOW_LOG_LEVEL` | `INFO` | Structured JSON logging level |

### JSON Lines

Use `type: jsonl` for a UTF-8 file with one JSON object per line (`.jsonl` or `.ndjson`).

```yaml
name: events
tasks:
  - id: copy
    incremental_column: updated_at
    source: {type: jsonl, path: events.ndjson}
    sink: {type: jsonl, path: output/events.jsonl, mode: append}
```

The reader skips blank lines and filters records as it reads them. Use consistently
formatted timestamps because watermarks compare as strings. The runner holds the
selected rows in memory for transforms and quality checks. The sink writes one
record at a time. Use `append` to keep earlier batches or `overwrite` (the default)
to replace the file with the current batch.

## Testing

```bash
# Fast local suite
pytest -v

# Full suite including PostgreSQL 16 integration tests
TEST_DATABASE_URL=postgresql://etl:etlpassword@localhost:5432/warehouse pytest -v
```

## Project Structure

```text
py-etl-pipeline-framework/
├── examples/
│   ├── raw_sales.csv
│   └── sales_pipeline.yaml
├── src/etlflow/
│   ├── cli.py            # etlflow validate & run CLI
│   ├── config.py         # Pydantic Settings
│   ├── connectors.py     # CSV, JSON, JSONL, HTTP API, PostgreSQL connectors
│   ├── dag.py            # Topological sort & cycle detection
│   ├── logging_config.py # Structured JSON logging
│   ├── models.py         # YAML spec & report models
│   ├── quality.py        # Data-quality rules engine
│   ├── runner.py         # PipelineRunner & YAML env expansion
│   ├── state.py          # SQLite & InMemory watermark stores
│   └── transforms.py     # Row transformation ops
├── tests/
├── Dockerfile
├── docker-compose.yml
└── pyproject.toml
```

## Roadmap

- Parallel execution of independent DAG stages
- Parquet & S3 / GCS object-storage connectors
- Slack / webhook alerting on data-quality failures

---

## Contributing

Contributions are warmly welcome! See [CONTRIBUTING.md](CONTRIBUTING.md) and explore [`good first issue`](https://github.com/getSafiq/py-etl-pipeline-framework/labels/good%20first%20issue) for starter tasks.

## License

MIT License — see [LICENSE](LICENSE).

## Author

**MD. Safiqul Islam Sumon** — Senior Software Developer (Dhaka, Bangladesh)
- GitHub: [github.com/getSafiq](https://github.com/getSafiq)
- LinkedIn: [linkedin.com/in/safiqul-islam-sumon](https://www.linkedin.com/in/safiqul-islam-sumon/)
