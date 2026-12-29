"""Shared paths, environment loading, and SQLite helpers for the FAA pipeline."""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from src_uploader import config_faa


PROJECT_ROOT = Path(__file__).resolve().parents[1]
PACKAGE_DIR = Path(__file__).resolve().parent
DB_PATH = PACKAGE_DIR / "faa_ingestion.sqlite3"
SUPPORTED_EXTENSIONS = {".pdf", ".docx", ".doc", ".htm", ".html", ".xml", ".xlsx"}

load_dotenv(PROJECT_ROOT / ".env")


def configured_path(value: str | Path) -> Path:
    """Resolve a configured relative path from the project root."""
    path = Path(value)
    return path if path.is_absolute() else PROJECT_ROOT / path


def config_path(name: str) -> Path:
    return configured_path(getattr(config_faa, name))


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def log_file_progress(stage: str, current: int, total: int, path: str | Path) -> None:
    remaining = max(total - current, 0)
    print(f"[{stage}] File {current}/{total} ({remaining} remaining): {path}", flush=True)


def log_step(stage: str, number: int, total: int, message: str) -> None:
    print(f"[{stage}]   Step {number}/{total}: {message}", flush=True)


def connect_db() -> sqlite3.Connection:
    """Open the FAA pipeline database and make sure its schema exists."""
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(DB_PATH)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    connection.executescript(
        """
        CREATE TABLE IF NOT EXISTS files (
            id INTEGER PRIMARY KEY,
            document_type TEXT NOT NULL,
            json_filename TEXT NOT NULL,
            json_path TEXT NOT NULL,
            document_guid TEXT NOT NULL,
            metadata_json TEXT NOT NULL,
            source_path TEXT NOT NULL DEFAULT '',
            txt_path TEXT,
            vector_path TEXT,
            setup_status TEXT NOT NULL DEFAULT 'pending',
            extract_status TEXT NOT NULL DEFAULT 'pending',
            embed_status TEXT NOT NULL DEFAULT 'pending',
            qdrant_status TEXT NOT NULL DEFAULT 'pending',
            cosmos_status TEXT NOT NULL DEFAULT 'pending',
            blob_status TEXT NOT NULL DEFAULT 'pending',
            chunk_count INTEGER,
            chunk_limit_exceeded INTEGER NOT NULL DEFAULT 0,
            setup_error TEXT,
            extract_error TEXT,
            embed_error TEXT,
            qdrant_error TEXT,
            cosmos_error TEXT,
            blob_error TEXT,
            qdrant_point_count INTEGER,
            cosmos_id TEXT,
            blob_name TEXT,
            blob_json_name TEXT,
            updated_at TEXT NOT NULL,
            UNIQUE(document_type, document_guid, source_path)
        );
        CREATE INDEX IF NOT EXISTS idx_files_pipeline
            ON files(setup_status, extract_status, embed_status);
        CREATE TABLE IF NOT EXISTS pipeline_events (
            id INTEGER PRIMARY KEY,
            phase TEXT NOT NULL,
            identifier TEXT NOT NULL,
            error TEXT NOT NULL,
            created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS pipeline_state (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        """
    )
    existing_columns = {row[1] for row in connection.execute("PRAGMA table_info(files)")}
    if "chunk_count" not in existing_columns:
        connection.execute("ALTER TABLE files ADD COLUMN chunk_count INTEGER")
    if "chunk_limit_exceeded" not in existing_columns:
        connection.execute(
            "ALTER TABLE files ADD COLUMN chunk_limit_exceeded INTEGER NOT NULL DEFAULT 0"
        )
    migrations = {
        "qdrant_status": "TEXT NOT NULL DEFAULT 'pending'",
        "cosmos_status": "TEXT NOT NULL DEFAULT 'pending'",
        "blob_status": "TEXT NOT NULL DEFAULT 'pending'",
        "qdrant_error": "TEXT",
        "cosmos_error": "TEXT",
        "blob_error": "TEXT",
        "qdrant_point_count": "INTEGER",
        "cosmos_id": "TEXT",
        "blob_name": "TEXT",
        "blob_json_name": "TEXT",
    }
    for column, declaration in migrations.items():
        if column not in existing_columns:
            connection.execute(f"ALTER TABLE files ADD COLUMN {column} {declaration}")
    connection.commit()
    return connection


def record_event(connection: sqlite3.Connection, phase: str, identifier: str, error: str) -> None:
    connection.execute(
        "INSERT INTO pipeline_events(phase, identifier, error, created_at) VALUES (?, ?, ?, ?)",
        (phase, identifier, error, utc_now()),
    )


def update_file_stage(
    connection: sqlite3.Connection,
    file_id: int,
    status_column: str,
    error_column: str,
    status: str,
    error: str | None = None,
    **values: Any,
) -> None:
    allowed = {
        "setup_status", "extract_status", "embed_status", "qdrant_status",
        "cosmos_status", "blob_status",
    }
    errors = {
        "setup_error", "extract_error", "embed_error", "qdrant_error",
        "cosmos_error", "blob_error",
    }
    if status_column not in allowed or error_column not in errors:
        raise ValueError("Invalid pipeline status column")
    assignments = [f"{status_column} = ?", f"{error_column} = ?", "updated_at = ?"]
    params: list[Any] = [status, error, utc_now()]
    for key, value in values.items():
        if key not in {
            "txt_path", "vector_path", "chunk_count", "chunk_limit_exceeded",
            "qdrant_point_count", "cosmos_id", "blob_name", "blob_json_name",
        }:
            raise ValueError(f"Invalid files column: {key}")
        assignments.append(f"{key} = ?")
        params.append(value)
    params.append(file_id)
    connection.execute(f"UPDATE files SET {', '.join(assignments)} WHERE id = ?", params)


def relative_to_root(path: Path) -> str:
    try:
        return path.resolve().relative_to(PROJECT_ROOT).as_posix()
    except ValueError:
        return path.resolve().as_posix()


def read_metadata_json(value: str) -> dict[str, Any]:
    parsed = json.loads(value)
    return parsed if isinstance(parsed, dict) else {}
