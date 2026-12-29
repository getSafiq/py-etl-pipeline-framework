"""Integration tests for PostgreSQL source/sink and incremental loads (runs in CI)."""

from __future__ import annotations

import os

import psycopg
import pytest

from etlflow.models import PipelineSpec, SinkConfig, SourceConfig, TaskSpec
from etlflow.runner import PipelineRunner
from etlflow.state import InMemoryStateStore

TEST_PG_DSN = os.getenv("TEST_DATABASE_URL")


@pytest.mark.skipif(not TEST_PG_DSN, reason="TEST_DATABASE_URL not configured")
def test_postgres_incremental_etl() -> None:
    assert TEST_PG_DSN is not None
    with psycopg.connect(TEST_PG_DSN, autocommit=True) as conn:
        conn.execute("DROP TABLE IF EXISTS etl_src_orders, etl_dst_orders")
        conn.execute(
            """
            CREATE TABLE etl_src_orders (
                order_id TEXT PRIMARY KEY,
                total TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            INSERT INTO etl_src_orders (order_id, total, updated_at) VALUES
              ('ord-1', '100', '2026-12-01T00:00:00Z'),
              ('ord-2', '250', '2026-12-02T00:00:00Z')
            """
        )

    spec = PipelineSpec(
        name="pg_incremental",
        tasks=[
            TaskSpec(
                id="sync_orders",
                incremental_column="updated_at",
                source=SourceConfig(type="postgres", dsn=TEST_PG_DSN, table="etl_src_orders"),
                sink=SinkConfig(
                    type="postgres",
                    dsn=TEST_PG_DSN,
                    table="etl_dst_orders",
                    mode="append",
                    primary_key="order_id",
                ),
            )
        ],
    )
    runner = PipelineRunner(state_store=InMemoryStateStore())
    preview = runner.run(spec, dry_run=True).task_reports[0]
    assert preview.rows_extracted == 2
    assert preview.rows_loaded == 0
    with psycopg.connect(TEST_PG_DSN) as conn:
        assert conn.execute("SELECT to_regclass('etl_dst_orders')").fetchone() == (None,)

    r1 = runner.run(spec)
    assert r1.task_reports[0].rows_loaded == 2

    with psycopg.connect(TEST_PG_DSN, autocommit=True) as conn:
        conn.execute("INSERT INTO etl_src_orders VALUES ('ord-3', '400', '2026-12-03T00:00:00Z')")

    r2 = runner.run(spec)
    assert r2.task_reports[0].rows_loaded == 1
    assert r2.task_reports[0].new_watermark == "2026-12-03T00:00:00Z"
