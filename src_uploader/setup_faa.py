"""Discover enabled FAA records, match their local files, and populate SQLite.

Run from the project root with ``python -m src_uploader.setup_faa``.
"""

from __future__ import annotations

import json
from pathlib import Path
import sqlite3

from src_uploader import config_faa
from src_uploader.faa_common import (
    config_path,
    connect_db,
    log_file_progress,
    log_step,
    record_event,
    relative_to_root,
    utc_now,
)


def _json_files(json_root: Path, document_type: str) -> list[Path]:
    if not json_root.exists():
        return []
    return sorted(path for path in json_root.rglob("*.json") if path.stem == document_type)


def _save_file(
    connection: sqlite3.Connection,
    *,
    document_type: str,
    json_path: Path,
    guid: str,
    metadata: dict,
    source_path: Path | None,
    setup_error: str | None = None,
) -> None:
    source_text = relative_to_root(source_path) if source_path else ""
    status = "succeeded" if source_path else "failed"
    connection.execute(
        """
        INSERT INTO files (
            document_type, json_filename, json_path, document_guid, metadata_json,
            source_path, setup_status, setup_error, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(document_type, document_guid, source_path) DO UPDATE SET
            json_filename = excluded.json_filename,
            json_path = excluded.json_path,
            embed_status = CASE
                WHEN files.metadata_json <> excluded.metadata_json THEN 'pending'
                ELSE files.embed_status
            END,
            chunk_count = CASE
                WHEN files.metadata_json <> excluded.metadata_json THEN NULL
                ELSE files.chunk_count
            END,
            chunk_limit_exceeded = CASE
                WHEN files.metadata_json <> excluded.metadata_json THEN 0
                ELSE files.chunk_limit_exceeded
            END,
            qdrant_status = CASE
                WHEN files.metadata_json <> excluded.metadata_json THEN 'pending'
                ELSE files.qdrant_status
            END,
            qdrant_error = CASE
                WHEN files.metadata_json <> excluded.metadata_json THEN NULL
                ELSE files.qdrant_error
            END,
            qdrant_point_count = CASE
                WHEN files.metadata_json <> excluded.metadata_json THEN NULL
                ELSE files.qdrant_point_count
            END,
            cosmos_status = CASE
                WHEN files.metadata_json <> excluded.metadata_json THEN 'pending'
                ELSE files.cosmos_status
            END,
            cosmos_error = CASE
                WHEN files.metadata_json <> excluded.metadata_json THEN NULL
                ELSE files.cosmos_error
            END,
            metadata_json = excluded.metadata_json,
            setup_status = excluded.setup_status,
            setup_error = excluded.setup_error,
            updated_at = excluded.updated_at
        """,
        (
            document_type,
            json_path.name,
            relative_to_root(json_path),
            guid,
            json.dumps(metadata, ensure_ascii=False),
            source_text,
            status,
            setup_error,
            utc_now(),
        ),
    )


def run_setup() -> tuple[int, int]:
    json_root = config_path("JSONS_FOLDER")
    input_root = config_path("INPUT_FOLDER")
    connection = connect_db()
    discovered = 0
    failed = 0
    try:
        # A manifest can contain far more records than the downloaded subset.
        # Keep those entries out of the failed-file count; they are not local files.
        connection.execute(
            "UPDATE files SET setup_status = 'skipped', setup_error = NULL, updated_at = ? "
            "WHERE source_path = '' AND setup_status = 'failed'",
            (utc_now(),),
        )
        # Older runs logged these expected omissions as setup failures. Preserve
        # their history but label them as skipped for accurate failure reports.
        connection.execute(
            "UPDATE pipeline_events SET phase = 'setup_skipped' "
            "WHERE phase = 'setup' AND error LIKE 'No input file beginning with GUID %'"
        )

        manifest_jobs: list[tuple[str, Path]] = []
        for document_type, enabled in config_faa.DOCUMENT_TYPES.items():
            if not enabled:
                continue
            found_jsons = _json_files(json_root, document_type)
            if not found_jsons:
                message = f"Enabled document type has no {document_type}.json under {json_root}"
                record_event(connection, "setup", document_type, message)
                print(f"[setup] ERROR {message}")
                failed += 1
                continue
            manifest_jobs.extend((document_type, path) for path in found_jsons)

        matched_files: list[tuple[str, Path, str, dict, Path]] = []
        manifest_total = len(manifest_jobs)
        for manifest_number, (document_type, json_path) in enumerate(manifest_jobs, start=1):
            print(
                f"[setup] Manifest {manifest_number}/{manifest_total}: {relative_to_root(json_path)}",
                flush=True,
            )
            try:
                payload = json.loads(json_path.read_text(encoding="utf-8"))
                documents = payload.get("documents", []) if isinstance(payload, dict) else []
                if not isinstance(documents, list):
                    raise ValueError('Expected a list at the JSON "documents" key')
            except Exception as exc:
                message = f"Could not read {json_path}: {exc}"
                record_event(connection, "setup", relative_to_root(json_path), message)
                print(f"[setup] ERROR {message}", flush=True)
                failed += 1
                continue

            json_parent = json_path.parent.relative_to(json_root)
            type_input_dir = input_root / json_parent / json_path.stem
            for document in documents:
                if not isinstance(document, dict):
                    record_event(
                        connection,
                        "setup",
                        relative_to_root(json_path),
                        "A documents entry is not a JSON object",
                    )
                    failed += 1
                    continue
                guid = document.get("documentGuid")
                if not isinstance(guid, str) or not guid.strip():
                    record_event(
                        connection,
                        "setup",
                        relative_to_root(json_path),
                        'A documents entry has no non-empty "documentGuid"',
                    )
                    failed += 1
                    continue
                guid = guid.strip()
                matches = (
                    sorted(
                        path
                        for path in type_input_dir.iterdir()
                        if path.is_file() and path.name.startswith(guid)
                    )
                    if type_input_dir.is_dir()
                    else []
                )
                for source_path in matches:
                    matched_files.append((document_type, json_path, guid, document, source_path))

        file_total = len(matched_files)
        for file_number, (document_type, json_path, guid, metadata, source_path) in enumerate(
            matched_files, start=1
        ):
            log_file_progress("setup", file_number, file_total, relative_to_root(source_path))
            log_step("setup", 1, 3, f"Matched GUID {guid} to {json_path.name}")
            connection.execute(
                "DELETE FROM files WHERE document_type = ? AND document_guid = ? AND source_path = ''",
                (document_type, guid),
            )
            log_step("setup", 2, 3, "Store manifest metadata and file path in SQLite")
            _save_file(
                connection,
                document_type=document_type,
                json_path=json_path,
                guid=guid,
                metadata=metadata,
                source_path=source_path,
            )
            log_step("setup", 3, 3, "File record saved")
            discovered += 1
        connection.commit()
    finally:
        connection.close()
    print(f"[setup] Matched {discovered} files; recorded {failed} setup issue(s).")
    return discovered, failed


if __name__ == "__main__":
    run_setup()
