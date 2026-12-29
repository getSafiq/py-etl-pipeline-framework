"""Extractors and loaders for CSV, JSON, JSONL, HTTP REST APIs, and PostgreSQL."""

from __future__ import annotations

import csv
import json
import re
from collections.abc import Iterator
from os import SEEK_END
from pathlib import Path
from typing import Any

import httpx
import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from etlflow.models import SinkConfig, SourceConfig

Row = dict[str, Any]
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _validate_ident(name: str) -> str:
    if not _IDENT_RE.match(name):
        raise ValueError(f"Unsafe SQL identifier: '{name}'")
    return name


def _iter_jsonl(path: Path) -> Iterator[Row]:
    """Read one object per nonblank line, reporting physical line numbers."""
    with path.open(encoding="utf-8") as fh:
        for number, line in enumerate(fh, start=1):
            if not line.strip():
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(f"Invalid JSON in {path} at line {number}: {exc.msg}") from exc
            if not isinstance(row, dict):
                raise ValueError(f"Expected a JSON object in {path} at line {number}")
            yield row


def extract_rows(
    source: SourceConfig,
    *,
    incremental_column: str | None = None,
    watermark: str | None = None,
    http_transport: httpx.BaseTransport | None = None,
    http_timeout: float = 30.0,
) -> list[Row]:
    """Extract CSV, JSONL, HTTP API, or PostgreSQL records with optional watermark filtering."""
    if source.type == "csv":
        if not source.path:
            raise ValueError("CSV source requires 'path'")
        with Path(source.path).open("r", encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh, delimiter=source.delimiter)
            rows: list[Row] = [dict(r) for r in reader]
        if incremental_column and watermark is not None:
            rows = [r for r in rows if str(r.get(incremental_column, "")) > watermark]
        return rows

    if source.type == "jsonl":
        if not source.path:
            raise ValueError("JSONL source requires 'path'")
        rows = []
        for row in _iter_jsonl(Path(source.path)):
            if incremental_column and watermark is not None:
                value = row.get(incremental_column)
                if value is None or str(value) <= watermark:
                    continue
            rows.append(row)
        return rows

    if source.type == "http_api":
        if not source.url:
            raise ValueError("http_api source requires 'url'")
        params = dict(source.params)
        if watermark is not None and source.watermark_param:
            params[source.watermark_param] = watermark
        with httpx.Client(transport=http_transport, timeout=http_timeout) as client:
            resp = client.get(source.url, headers=source.headers, params=params)
            resp.raise_for_status()
            payload = resp.json()
        if source.records_key:
            for part in source.records_key.split("."):
                payload = payload[part]
        if not isinstance(payload, list):
            raise ValueError("HTTP API response did not resolve to a list of records")
        rows = [dict(item) for item in payload]
        if incremental_column and watermark is not None and not source.watermark_param:
            rows = [r for r in rows if str(r.get(incremental_column, "")) > watermark]
        return rows

    if source.type == "postgres":
        if not source.dsn:
            raise ValueError("postgres source requires 'dsn'")
        with psycopg.connect(source.dsn, row_factory=dict_row) as conn:
            if source.query:
                if watermark is not None and "%s" in source.query:
                    cur = conn.execute(source.query, (watermark,))
                else:
                    cur = conn.execute(source.query)
            else:
                if not source.table:
                    raise ValueError("postgres source requires 'table' or 'query'")
                tbl = _validate_ident(source.table)
                if incremental_column and watermark is not None:
                    col = _validate_ident(incremental_column)
                    stmt = sql.SQL("SELECT * FROM {} WHERE {}::text > %s ORDER BY {}").format(
                        sql.Identifier(tbl), sql.Identifier(col), sql.Identifier(col)
                    )
                    cur = conn.execute(stmt, (watermark,))
                else:
                    stmt = sql.SQL("SELECT * FROM {}").format(sql.Identifier(tbl))
                    cur = conn.execute(stmt)
            return [dict(r) for r in cur.fetchall()]

    raise ValueError(f"Unsupported source type: {source.type}")


def load_rows(rows: list[Row], sink: SinkConfig) -> int:
    """Write rows to CSV, JSON, JSONL, or PostgreSQL (auto-creating table if needed)."""
    if sink.type == "csv":
        if not sink.path:
            raise ValueError("CSV sink requires 'path'")
        out_path = Path(sink.path)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        if not rows:
            return 0
        fieldnames = list(rows[0].keys())
        file_exists = out_path.exists() and out_path.stat().st_size > 0
        mode = "a" if sink.mode == "append" and file_exists else "w"
        with out_path.open(mode, encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=fieldnames)
            if mode == "w":
                writer.writeheader()
            writer.writerows(rows)
        return len(rows)

    if sink.type == "json":
        if not sink.path:
            raise ValueError("JSON sink requires 'path'")
        out_path = Path(sink.path)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        existing: list[Row] = []
        if sink.mode == "append" and out_path.exists():
            existing = json.loads(out_path.read_text(encoding="utf-8"))
        combined = existing + rows
        out_path.write_text(json.dumps(combined, indent=2, default=str), encoding="utf-8")
        return len(rows)

    if sink.type == "jsonl":
        if not sink.path:
            raise ValueError("JSONL sink requires 'path'")
        if sink.mode == "append" and not rows:
            return 0
        out_path = Path(sink.path)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        with out_path.open("a+b" if sink.mode == "append" else "wb") as fh:
            # An existing last record may have no terminating newline.
            if sink.mode == "append" and fh.tell():
                fh.seek(-1, SEEK_END)
                if fh.read(1) != b"\n":
                    fh.write(b"\n")
            for row in rows:
                line = json.dumps(row, ensure_ascii=False, default=str)
                fh.write((line + "\n").encode("utf-8"))
        return len(rows)

    if sink.type == "postgres":
        if not sink.dsn or not sink.table:
            raise ValueError("postgres sink requires 'dsn' and 'table'")
        if not rows:
            return 0
        tbl = _validate_ident(sink.table)
        cols = [_validate_ident(c) for c in rows[0]]
        pk = _validate_ident(sink.primary_key) if sink.primary_key else None

        with psycopg.connect(sink.dsn) as conn, conn.transaction():
            col_defs = [
                sql.SQL("{} TEXT{}").format(
                    sql.Identifier(c),
                    sql.SQL(" PRIMARY KEY") if pk == c else sql.SQL(""),
                )
                for c in cols
            ]
            conn.execute(
                sql.SQL("CREATE TABLE IF NOT EXISTS {} ({})").format(
                    sql.Identifier(tbl), sql.SQL(", ").join(col_defs)
                )
            )
            if sink.mode == "overwrite":
                conn.execute(sql.SQL("TRUNCATE TABLE {}").format(sql.Identifier(tbl)))

            placeholders = sql.SQL(", ").join(sql.Placeholder() for _ in cols)
            col_idents = sql.SQL(", ").join(sql.Identifier(c) for c in cols)
            if pk:
                non_pk = [c for c in cols if c != pk]
                if non_pk:
                    updates = sql.SQL(", ").join(
                        sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(c), sql.Identifier(c))
                        for c in non_pk
                    )
                    insert_stmt = sql.SQL(
                        "INSERT INTO {} ({}) VALUES ({}) ON CONFLICT ({}) DO UPDATE SET {}"
                    ).format(
                        sql.Identifier(tbl),
                        col_idents,
                        placeholders,
                        sql.Identifier(pk),
                        updates,
                    )
                else:
                    insert_stmt = sql.SQL(
                        "INSERT INTO {} ({}) VALUES ({}) ON CONFLICT ({}) DO NOTHING"
                    ).format(sql.Identifier(tbl), col_idents, placeholders, sql.Identifier(pk))
            else:
                insert_stmt = sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
                    sql.Identifier(tbl), col_idents, placeholders
                )

            for row in rows:
                values = [None if row.get(c) is None else str(row.get(c)) for c in cols]
                conn.execute(insert_stmt, values)
        return len(rows)

    raise ValueError(f"Unsupported sink type: {sink.type}")
