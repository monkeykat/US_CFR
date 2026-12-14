"""Shared source-database, tracking-database, and CFR identity helpers."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from . import config


ID_NAMESPACE = uuid.UUID("9bac58a6-69f0-4c8f-b0b4-7bc70f944755")

VECTOR_SCHEMA = """
CREATE TABLE IF NOT EXISTS pipeline_state (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS cfr_titles (
    title_number INTEGER PRIMARY KEY,
    title_name TEXT,
    metadata_hash TEXT NOT NULL,
    xml_sha256 TEXT,
    xml_blob_name TEXT,
    blob_status TEXT NOT NULL DEFAULT 'pending',
    blob_error TEXT,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS cfr_title_blobs (
    title_number INTEGER NOT NULL,
    xml_sha256 TEXT NOT NULL,
    blob_name TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL DEFAULT 'pending',
    is_current INTEGER NOT NULL DEFAULT 1,
    error TEXT,
    updated_at TEXT NOT NULL,
    PRIMARY KEY(title_number, xml_sha256)
);
CREATE TABLE IF NOT EXISTS cfr_xml_blobs (
    title_number INTEGER NOT NULL,
    unit_path TEXT NOT NULL,
    unit_type TEXT NOT NULL,
    unit_identifier TEXT,
    xml_sha256 TEXT NOT NULL,
    blob_name TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL DEFAULT 'pending',
    is_current INTEGER NOT NULL DEFAULT 1,
    error TEXT,
    updated_at TEXT NOT NULL,
    PRIMARY KEY(title_number, unit_path, xml_sha256)
);
CREATE INDEX IF NOT EXISTS cfr_xml_blobs_by_title_current
    ON cfr_xml_blobs(title_number, is_current, status);
CREATE TABLE IF NOT EXISTS cfr_stale_blob_names (
    title_number INTEGER NOT NULL,
    blob_name TEXT PRIMARY KEY,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS cfr_documents (
    document_key TEXT PRIMARY KEY,
    source_id INTEGER,
    title_number INTEGER NOT NULL,
    document_type TEXT NOT NULL,
    identifier TEXT,
    label TEXT,
    source_snapshot_date TEXT NOT NULL,
    body_sha256 TEXT NOT NULL,
    metadata_sha256 TEXT NOT NULL,
    embedding_context_sha256 TEXT NOT NULL,
    cosmos_id TEXT NOT NULL UNIQUE,
    metadata_json TEXT NOT NULL,
    xml_path TEXT,
    xml_blob_name TEXT,
    active INTEGER NOT NULL DEFAULT 1,
    embed_status TEXT NOT NULL DEFAULT 'pending',
    cosmos_status TEXT NOT NULL DEFAULT 'pending',
    qdrant_status TEXT NOT NULL DEFAULT 'pending',
    embed_error TEXT,
    cosmos_error TEXT,
    qdrant_error TEXT,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS cfr_documents_by_title ON cfr_documents(title_number, active);
CREATE INDEX IF NOT EXISTS cfr_documents_by_upload ON cfr_documents(active, embed_status, cosmos_status, qdrant_status);
CREATE TABLE IF NOT EXISTS cfr_chunks (
    chunk_id TEXT PRIMARY KEY,
    document_key TEXT NOT NULL,
    chunk_number INTEGER NOT NULL,
    is_current INTEGER NOT NULL DEFAULT 1,
    is_selected INTEGER NOT NULL DEFAULT 0,
    text TEXT NOT NULL,
    body_start INTEGER NOT NULL,
    body_end INTEGER NOT NULL,
    xml_locations_json TEXT NOT NULL,
    text_sha256 TEXT NOT NULL,
    embedding_input_sha256 TEXT NOT NULL,
    vector BLOB,
    vector_dimensions INTEGER,
    embedding_model TEXT,
    embedding_status TEXT NOT NULL DEFAULT 'pending',
    qdrant_status TEXT NOT NULL DEFAULT 'pending',
    qdrant_point_id TEXT NOT NULL,
    embedding_error TEXT,
    qdrant_error TEXT,
    updated_at TEXT NOT NULL,
    UNIQUE(document_key, chunk_number)
);
CREATE INDEX IF NOT EXISTS cfr_chunks_by_document ON cfr_chunks(document_key, is_current, chunk_number);
CREATE INDEX IF NOT EXISTS cfr_chunks_by_embedding ON cfr_chunks(is_current, embedding_status);
CREATE INDEX IF NOT EXISTS cfr_chunks_by_qdrant ON cfr_chunks(is_current, qdrant_status);
CREATE TABLE IF NOT EXISTS pipeline_events (
    id INTEGER PRIMARY KEY,
    phase TEXT NOT NULL,
    identifier TEXT NOT NULL,
    error TEXT NOT NULL,
    created_at TEXT NOT NULL
);
"""


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def sha256_json(value: Any) -> str:
    return sha256_text(json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")))


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def open_source_database(path: Path | None = None) -> sqlite3.Connection:
    source = (path or config.CFR_DATABASE).resolve()
    if not source.is_file():
        raise FileNotFoundError(f"CFR database not found: {source}")
    connection = sqlite3.connect(f"file:{source}?mode=ro", uri=True)
    connection.row_factory = sqlite3.Row
    return connection


def open_vector_database(path: Path | None = None) -> sqlite3.Connection:
    database_path = path or config.VECTOR_DATABASE
    database_path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(database_path)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    connection.execute("PRAGMA journal_mode = WAL")
    connection.execute("PRAGMA synchronous = NORMAL")
    connection.executescript(VECTOR_SCHEMA)
    chunk_columns = {
        row[1] for row in connection.execute("PRAGMA table_info(cfr_chunks)")
    }
    if "is_selected" not in chunk_columns:
        connection.execute(
            "ALTER TABLE cfr_chunks ADD COLUMN is_selected INTEGER NOT NULL DEFAULT 1"
        )
    if "qdrant_error" not in chunk_columns:
        connection.execute("ALTER TABLE cfr_chunks ADD COLUMN qdrant_error TEXT")
    connection.commit()
    return connection


def record_event(connection: sqlite3.Connection, phase: str, identifier: str, error: str) -> None:
    connection.execute(
        "INSERT INTO pipeline_events(phase, identifier, error, created_at) VALUES (?, ?, ?, ?)",
        (phase, identifier, error, utc_now()),
    )
    connection.commit()


def read_state(connection: sqlite3.Connection, key: str) -> str | None:
    row = connection.execute("SELECT value FROM pipeline_state WHERE key = ?", (key,)).fetchone()
    return row[0] if row else None


def write_state(connection: sqlite3.Connection, key: str, value: str) -> None:
    connection.execute(
        "INSERT INTO pipeline_state(key, value) VALUES (?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        (key, value),
    )


def stable_uuid(value: str) -> str:
    return str(uuid.uuid5(ID_NAMESPACE, value))


def cfr_title_group_id(group_uuid: str, title_number: int) -> str:
    return stable_uuid(f"cfr:title-group:{group_uuid}:{int(title_number)}")


def cosmos_document_id(group_uuid: str, document_key: str) -> str:
    return stable_uuid(f"cfr:cosmos:{group_uuid}:{document_key}")


def qdrant_point_id(document_key: str, chunk_number: int) -> str:
    return stable_uuid(f"cfr:point:{document_key}:{chunk_number}")


def chunk_id(document_key: str, chunk_number: int) -> str:
    return stable_uuid(f"cfr:chunk:{document_key}:{chunk_number}")


def mark_source_changes_uploaded(
    source_database: Path,
    title_numbers: set[int],
) -> int:
    """Acknowledge source changes only after all remote work for a title succeeds."""
    if not title_numbers:
        return 0
    connection = sqlite3.connect(source_database)
    try:
        placeholders = ",".join("?" for _ in title_numbers)
        cursor = connection.execute(
            f"UPDATE sync_changes SET upload_status = 'uploaded' "
            f"WHERE upload_status = 'pending' AND title_number IN ({placeholders})",
            sorted(title_numbers),
        )
        count = cursor.rowcount
        pending = connection.execute(
            "SELECT count(*) FROM sync_changes WHERE upload_status = 'pending'"
        ).fetchone()[0]
        connection.execute(
            "INSERT INTO metadata(key, value) VALUES ('pending_change_count', ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (str(pending),),
        )
        connection.commit()
        return count
    finally:
        connection.close()


def nested_value(item: dict[str, Any], path: str) -> Any:
    value: Any = item
    for part in [piece for piece in path.strip("/").split("/") if piece]:
        if not isinstance(value, dict):
            return None
        value = value.get(part)
    return value


def apply_partition_key_defaults(
    item: dict[str, Any], paths: list[str], fallback: Any
) -> dict[str, Any]:
    for path in paths:
        parts = [piece for piece in path.strip("/").split("/") if piece]
        if not parts or nested_value(item, path) is not None:
            continue
        target = item
        for part in parts[:-1]:
            child = target.setdefault(part, {})
            if not isinstance(child, dict):
                raise ValueError(f"Cosmos partition key {path!r} conflicts with item data")
            target = child
        target.setdefault(parts[-1], fallback)
    return item


def partition_key_for_item(item: dict[str, Any], paths: list[str], fallback: Any) -> Any:
    values = [nested_value(item, path) for path in paths]
    values = [fallback if value is None else value for value in values]
    if not values:
        return fallback
    return values[0] if len(values) == 1 else values
