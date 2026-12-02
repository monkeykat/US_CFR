"""Upload FAA source files and their vector JSON files to Azure Blob Storage."""

from __future__ import annotations

import argparse
import sys
from collections import defaultdict

from azure.storage.blob import BlobServiceClient

from src_uploader.faa_common import (
    config_path,
    connect_db,
    log_file_progress,
    log_step,
    record_event,
    update_file_stage,
)
from src_uploader.upload_common_faa import local_path, required_env


def run_blob_upload(force: bool = False) -> tuple[int, int]:
    connection_string = required_env("AZURE_STORAGE_CONNECTION_STRING")
    container_name = required_env("AZURE_STORAGE_CONTAINER")
    group_uuid = required_env("GROUP_UUID")
    service = BlobServiceClient.from_connection_string(connection_string)
    container = service.get_container_client(container_name)
    connection = connect_db()
    succeeded = json_succeeded = failed = 0
    try:
        all_rows = connection.execute(
            "SELECT * FROM files WHERE setup_status = 'succeeded' "
            "AND extract_status = 'succeeded' AND source_path <> '' ORDER BY id"
        ).fetchall()
        names: dict[str, list] = defaultdict(list)
        for row in all_rows:
            names[local_path(row["source_path"]).name].append(row)
        rows = [
            row for row in all_rows
            if force
            or row["blob_status"] != "succeeded"
            or (row["embed_status"] == "succeeded" and not row["blob_json_name"])
        ]
        selected_ids = {row["id"] for row in rows}
        collisions = {
            name for name, matches in names.items()
            if len(matches) > 1 and any(match["id"] in selected_ids for match in matches)
        }
        total = len(rows)
        for current, row in enumerate(rows, start=1):
            source_path = local_path(row["source_path"])
            log_file_progress("blob", current, total, row["source_path"])
            log_step("blob", 1, 5, "Validate original source and vector JSON files")
            update_file_stage(
                connection,
                row["id"],
                "blob_status",
                "blob_error",
                "pending",
                blob_name=None,
                blob_json_name=None,
            )
            connection.commit()
            try:
                if source_path.name in collisions:
                    raise RuntimeError(
                        f"Blob name collision for '{source_path.name}'; the workflow path "
                        "uses only GROUP_UUID and filename"
                    )
                if not source_path.is_file():
                    raise FileNotFoundError(f"Original source file is missing: {source_path}")
                document_id = row["document_guid"]
                blob_name = f"{group_uuid}/{source_path.name}"
                vector_blob_name: str | None = None
                vector_path = None
                if row["embed_status"] == "succeeded":
                    if not row["vector_path"]:
                        raise FileNotFoundError(
                            f"No vector JSON path is recorded for {row['source_path']}"
                        )
                    vector_path = local_path(row["vector_path"])
                    if not vector_path.is_file():
                        raise FileNotFoundError(f"Vector JSON is missing: {vector_path}")
                    try:
                        vector_relative_path = vector_path.relative_to(
                            config_path("OUTPUT_VECTORS")
                        )
                    except ValueError as exc:
                        raise ValueError(
                            f"Vector JSON is outside OUTPUT_VECTORS: {vector_path}"
                        ) from exc
                    vector_blob_name = (
                        f"{group_uuid}_Jsons/{vector_relative_path.as_posix()}"
                    )

                log_step("blob", 2, 5, f"Open blob {blob_name}")
                blob = container.get_blob_client(blob_name)
                log_step("blob", 3, 5, "Upload original file and document metadata")
                with source_path.open("rb") as data:
                    blob.upload_blob(
                        data,
                        overwrite=True,
                        metadata={"group_id": group_uuid, "document_id": document_id},
                    )
                if vector_path is not None and vector_blob_name is not None:
                    log_step("blob", 4, 5, f"Upload vector JSON to blob {vector_blob_name}")
                    json_blob = container.get_blob_client(vector_blob_name)
                    with vector_path.open("rb") as data:
                        json_blob.upload_blob(
                            data,
                            overwrite=True,
                            metadata={
                                "group_id": group_uuid,
                                "document_id": document_id,
                                "artifact_type": "vector_json",
                            },
                        )
                else:
                    log_step("blob", 4, 5, "No vector JSON for this file; skip JSON upload")
                log_step("blob", 5, 5, "Record blob upload status in SQLite")
                update_file_stage(
                    connection,
                    row["id"],
                    "blob_status",
                    "blob_error",
                    "succeeded",
                    blob_name=blob_name,
                    blob_json_name=vector_blob_name,
                )
                print(f"[blob]   Uploaded {blob_name}", flush=True)
                if vector_blob_name:
                    print(f"[blob]   Uploaded {vector_blob_name}", flush=True)
                    json_succeeded += 1
                succeeded += 1
            except Exception as exc:
                message = str(exc)
                update_file_stage(
                    connection,
                    row["id"],
                    "blob_status",
                    "blob_error",
                    "failed",
                    message,
                )
                record_event(connection, "blob", row["source_path"], message)
                print(f"[blob] ERROR {row['source_path']}: {message}", file=sys.stderr, flush=True)
                failed += 1
            connection.commit()
    finally:
        connection.close()
        service.close()
    print(
        f"[blob] Uploaded {succeeded} original file(s) and {json_succeeded} vector "
        f"JSON file(s); failed {failed}."
    )
    return succeeded, failed


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--force", action="store_true", help="upload completed source files again")
    args = parser.parse_args()
    try:
        _, failures = run_blob_upload(force=args.force)
        raise SystemExit(1 if failures else 0)
    except Exception as exc:
        print(f"[blob] ERROR: {exc}", file=sys.stderr, flush=True)
        raise SystemExit(1)
