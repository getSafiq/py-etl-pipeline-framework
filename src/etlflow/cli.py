"""CLI entrypoint for validating and running YAML ETL pipelines."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from etlflow.config import Settings
from etlflow.dag import resolve_execution_order
from etlflow.logging_config import configure_logging
from etlflow.runner import PipelineRunner, load_pipeline_yaml
from etlflow.state import InMemoryStateStore


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="etlflow", description="Declarative YAML ETL runner")
    sub = parser.add_subparsers(dest="command", required=True)

    run_cmd = sub.add_parser("run", help="Execute a YAML pipeline")
    run_cmd.add_argument("pipeline", help="Path to pipeline YAML file")
    run_cmd.add_argument("--state-db", default=None, help="Override SQLite watermark DB path")
    run_cmd.add_argument(
        "--dry-run",
        action="store_true",
        help="Check transformed rows without writing sinks or advancing watermarks",
    )

    val_cmd = sub.add_parser("validate", help="Validate YAML schema and DAG topology")
    val_cmd.add_argument("pipeline", help="Path to pipeline YAML file")

    args = parser.parse_args(argv)
    settings = Settings()
    if getattr(args, "state_db", None):
        settings.state_db_path = args.state_db
    configure_logging(settings.log_level)

    spec = load_pipeline_yaml(args.pipeline)
    if args.command == "validate":
        order = [t.id for t in resolve_execution_order(spec.tasks)]
        print(json.dumps({"valid": True, "pipeline": spec.name, "execution_order": order}))
        return

    if args.command == "run":
        # A first preview has no watermarks to read. Avoid creating an empty database.
        state = None
        if args.dry_run and not Path(settings.state_db_path).exists():
            state = InMemoryStateStore()
        runner = PipelineRunner(settings=settings, state_store=state)
        report = runner.run(spec, dry_run=args.dry_run)
        print(report.model_dump_json(indent=2))
        return

    sys.exit(1)


if __name__ == "__main__":
    main()
