"""Upsert one Cosmos document item per successfully uploaded Blob file."""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from pathlib import Path
from typing import Any

from src_uploader.faa_common import (
    connect_db,
    log_file_progress,
    log_step,
    record_event,
    update_file_stage,
)
from src_uploader.upload_common_faa import (
    apply_partition_key_defaults,
    cosmos_container,
    cosmos_document_item_id,
    local_path,
    required_env,
)


def _set_status(
    connection: Any,
    rows: list[Any],
    status: str,
    error: str | None = None,
    document_id: str | None = None,
) -> None:
    for row in rows:
        update_file_stage(
            connection,
            row["id"],
            "cosmos_status",
            "cosmos_error",
            status,
            error,
            cosmos_id=document_id,
        )


def _existing_document(container: Any, document_id: str, group_uuid: str) -> dict[str, Any] | None:
    matches = container.query_items(
        query="SELECT * FROM c WHERE c.id = @id AND c.groupID = @groupID",
        parameters=[
            {"name": "@id", "value": document_id},
            {"name": "@groupID", "value": group_uuid},
        ],
        enable_cross_partition_query=True,
    )
    return next(iter(matches), None)


def _file_uuids(rows: list[Any]) -> list[str]:
    """Map Qdrant's per-file UUID payloads back to their Cosmos document item."""
    values: list[str] = []
    seen: set[str] = set()
    for row in rows:
        if row["embed_status"] != "succeeded" or not row["vector_path"]:
            continue
        try:
            vector_json = json.loads(local_path(row["vector_path"]).read_text(encoding="utf-8"))
            value = vector_json.get("uuid") if isinstance(vector_json, dict) else None
            if not isinstance(value, str):
                continue
            canonical = str(uuid.UUID(value))
        except (OSError, ValueError, json.JSONDecodeError, AttributeError):
            continue
        if canonical not in seen:
            seen.add(canonical)
            values.append(canonical)
    return values


def _document_name(row: Any) -> str:
    """Return the filename component of the Blob object uploaded for this row."""
    blob_name = row["blob_name"]
    if not isinstance(blob_name, str) or not blob_name.strip():
        raise ValueError(f"No successful Blob name is recorded for {row['source_path']}")
    return blob_name.rsplit("/", 1)[-1]


def _document_type_full_name(
    metadata_root: dict[str, Any], document_type: str
) -> str:
    specific = metadata_root.get("metadata_specific", {})
    definitions = (
        specific.get("include_vector_db", []) if isinstance(specific, dict) else []
    )
    if not isinstance(definitions, list):
        raise ValueError("metadata.json metadata_specific.include_vector_db must be a list")
    for definition in definitions:
        if not isinstance(definition, dict):
            continue
        name = definition.get("name:", definition.get("name"))
        if name == document_type:
            full_name = definition.get("full_name")
            if isinstance(full_name, str) and full_name.strip():
                return full_name
            raise ValueError(
                f"metadata.json has no full_name for document type {document_type}"
            )
    raise ValueError(f"metadata.json has no entry for document type {document_type}")


def run_cosmos_upload(force: bool = False) -> tuple[int, int]:
    metadata_root = json.loads(
        Path(__file__).with_name("metadata.json").read_text(encoding="utf-8")
    )
    if not isinstance(metadata_root, dict):
        raise RuntimeError("metadata.json root must be an object")
    group_uuid = required_env("GROUP_UUID")
    client, container, partition_paths = cosmos_container(
        "COSMOS_DOCS_CONTAINER", "documents"
    )
    connection = connect_db()
    succeeded = failed = 0
    try:
        rows = connection.execute(
            "SELECT * FROM files WHERE setup_status = 'succeeded' AND source_path <> '' "
            "AND blob_status = 'succeeded' ORDER BY source_path, id"
        ).fetchall()
        jobs = [
            row
            for row in rows
            if force or row["cosmos_status"] != "succeeded"
        ]
        total = len(jobs)
        for current, row in enumerate(jobs, start=1):
            document_guid = row["document_guid"]
            document_id = cosmos_document_item_id(group_uuid, row["source_path"])
            log_file_progress("cosmos", current, total, row["source_path"])
            log_step("cosmos", 1, 4, "Read manifest metadata for the document")
            _set_status(connection, [row], "pending", document_id=None)
            connection.commit()
            try:
                document = json.loads(row["metadata_json"])
                if not isinstance(document, dict):
                    raise ValueError("Stored manifest metadata is not a JSON object")
                log_step("cosmos", 2, 4, "Build the Cosmos document item")
                existing = _existing_document(container, document_id, group_uuid)
                item = (
                    {key: value for key, value in existing.items() if not key.startswith("_")}
                    if existing
                    else {}
                )
                item.update(
                    {
                        "id": document_id,
                        "groupID": group_uuid,
                        "documentGuid": document_guid,
                        "documentType": row["document_type"],
                        "fullName": _document_type_full_name(
                            metadata_root, row["document_type"]
                        ),
                        "title": document.get("drs:title"),
                        "documentNumber": document.get("drs:documentNumber"),
                        "documentName": _document_name(row),
                        "fileUUIDs": _file_uuids([row]),
                    }
                )
                apply_partition_key_defaults(item, partition_paths, fallback=group_uuid)
                log_step("cosmos", 3, 4, "Upsert the Cosmos document item")
                container.upsert_item(body=item)
                _set_status(connection, [row], "succeeded", document_id=document_id)
                log_step("cosmos", 4, 4, "Record upload status in SQLite")
                succeeded += 1
                print(
                    f"[cosmos]   Upserted {item['documentName']} as document id {document_id}",
                    flush=True,
                )
            except Exception as exc:
                message = str(exc)
                _set_status(connection, [row], "failed", error=message)
                record_event(connection, "cosmos", row["source_path"], message)
                print(
                    f"[cosmos] ERROR {row['source_path']}: {message}",
                    file=sys.stderr,
                    flush=True,
                )
                failed += 1
            connection.commit()
    finally:
        connection.close()
        client.close()
    print(f"[cosmos] Upserted {succeeded} document item(s); failed {failed}.")
    return succeeded, failed


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--force", action="store_true", help="upsert completed document items again")
    args = parser.parse_args()
    try:
        _, failures = run_cosmos_upload(force=args.force)
        raise SystemExit(1 if failures else 0)
    except Exception as exc:
        print(f"[cosmos] ERROR: {exc}", file=sys.stderr, flush=True)
        raise SystemExit(1)
