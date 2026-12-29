"""Upload FAA chunk embeddings and filter payloads to Qdrant."""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
import time
import uuid
from pathlib import Path
from typing import Any

from qdrant_client import QdrantClient, models

from src_uploader.faa_common import (
    connect_db,
    log_file_progress,
    log_step,
    record_event,
    update_file_stage,
)
from src_uploader.metadata_filters_faa import hierarchical_filter_nodes
from src_uploader.qdrant_sparse import (
    create_sparse_encoder,
    encode_sparse_vectors,
    ensure_sparse_vector,
)
from src_uploader.upload_common_faa import (
    cosmos_document_item_id,
    local_path,
    required_env,
)


POINT_NAMESPACE = uuid.UUID("843bc5f0-07b4-48fd-9a45-77af1805b96b")
UPSERT_BATCH_SIZE = 64
SCROLL_PAGE_SIZE = 256


def _compact_general_definition(definition: dict[str, Any]) -> dict[str, Any]:
    """Keep only display labels and this document's nested values for general filters."""
    values: list[dict[str, Any]] = []
    for value in definition.get("values", []):
        if not isinstance(value, dict) or "name" not in value:
            continue
        sub = value.get("sub", [])
        if isinstance(sub, dict):
            sub = _compact_general_definition(sub)
        elif isinstance(sub, list):
            sub = [
                _compact_general_definition(child)
                for child in sub
                if isinstance(child, dict)
            ]
        else:
            sub = []
        value_node: dict[str, Any] = {"name": value["name"]}
        if sub:
            value_node["sub"] = sub
        values.append(value_node)
    return {"display_name": definition.get("display_name", ""), "values": values}


def _omit_empty_sub(value: Any) -> Any:
    """Remove empty sub arrays recursively from a Qdrant payload value."""
    if isinstance(value, dict):
        return {
            key: _omit_empty_sub(child)
            for key, child in value.items()
            if not (key == "sub" and child == [])
        }
    if isinstance(value, list):
        return [_omit_empty_sub(child) for child in value]
    return value


def _document_metadata_payload(
    document_type: str,
    document: dict[str, Any],
    metadata_root: dict[str, Any],
) -> dict[str, Any]:
    """Build Cosmos-shaped metadata containing only this document's values."""
    payload: dict[str, Any] = {
        "document_type": document_type,
        "metadata_group": metadata_root.get("metadata_group", "FAA"),
    }

    general_items = metadata_root.get("metadata_general", [])
    if isinstance(general_items, list) and general_items:
        general_definitions: list[dict[str, Any]] = []
        for item in general_items:
            if not isinstance(item, dict):
                continue
            definitions = item.get("include_vector_db")
            if isinstance(definitions, list):
                valued_definitions = hierarchical_filter_nodes(
                    definitions,
                    [document],
                    general=True,
                )
                general_definitions.extend(
                    _compact_general_definition(definition)
                    for definition in valued_definitions
                )
        if general_definitions:
            payload["metadata_general"] = general_definitions

    return payload


def _point_id(document_uuid: str, chunk_number: int) -> str:
    return str(uuid.uuid5(POINT_NAMESPACE, f"{document_uuid}:{chunk_number}"))


def _read_vector_file(
    path: Path,
    *,
    vector_name: str | None,
    vector_size: int | None,
    sparse_vector_name: str,
    sparse_encoder: Any,
    document_type: str,
    cosmos_id: str,
    document_metadata: dict[str, Any],
    metadata_root: dict[str, Any],
) -> tuple[str, list[models.PointStruct]]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise RuntimeError(f"Could not read vector JSON {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise ValueError("Vector JSON root must be an object")
    document_uuid = data.get("uuid")
    if not isinstance(document_uuid, str) or not document_uuid.strip():
        raise ValueError("Vector JSON is missing its uuid")
    try:
        uuid.UUID(document_uuid)
    except ValueError as exc:
        raise ValueError("Vector JSON uuid is not a valid UUID") from exc
    chunks = data.get("chunks")
    if not isinstance(chunks, list):
        raise ValueError('Vector JSON is missing its "chunks" array')
    chunk_texts = []
    for index, chunk in enumerate(chunks, start=1):
        if not isinstance(chunk, dict):
            raise ValueError(f"Chunk {index} is not an object")
        chunk_text = chunk.get("text")
        if not isinstance(chunk_text, str):
            raise ValueError(f"Chunk {index} is missing its text")
        chunk_texts.append(chunk_text)
    sparse_vectors = encode_sparse_vectors(sparse_encoder, chunk_texts)
    metadata_payload = _document_metadata_payload(
        document_type,
        document_metadata,
        metadata_root,
    )

    points: list[models.PointStruct] = []
    for index, chunk in enumerate(chunks, start=1):
        if not isinstance(chunk, dict):
            raise ValueError(f"Chunk {index} is not an object")
        number = chunk.get("chunk_number", index)
        vector = chunk.get("vector")
        if not isinstance(number, int) or isinstance(number, bool) or number < 1:
            raise ValueError(f"Chunk {index} has an invalid chunk_number")
        if not isinstance(vector, list) or not vector:
            raise ValueError(f"Chunk {number} is missing a vector")
        if any(not isinstance(value, (int, float)) for value in vector):
            raise ValueError(f"Chunk {number} contains a non-numeric vector value")
        if any(not math.isfinite(value) for value in vector):
            raise ValueError(f"Chunk {number} contains a non-finite vector value")
        if vector_size is not None and len(vector) != vector_size:
            raise ValueError(
                f"Chunk {number} has {len(vector)} vector values; "
                f"the Qdrant collection expects {vector_size}"
            )
        start_page = chunk.get("start_page")
        end_page = chunk.get("end_page")
        if any(
            not isinstance(value, int) or isinstance(value, bool) or value < 1
            for value in (start_page, end_page)
        ):
            raise ValueError(f"Chunk {number} has an invalid page range")
        chunk_text = chunk.get("text")
        if not isinstance(chunk_text, str):
            raise ValueError(f"Chunk {number} is missing its text")
        payload: dict[str, Any] = {
            "uuid": document_uuid,
            "cosmos_id": cosmos_id,
            "chunk_number": number,
            "start_page": start_page,
            "end_page": end_page,
            "text": chunk_text,
        }
        section = data.get("specific_filters")
        filters = section.get("filters") if isinstance(section, dict) else None
        if isinstance(filters, list) and filters:
            payload["specific_filters"] = filters
        payload.update(metadata_payload)
        payload = _omit_empty_sub(payload)
        point_vector: dict[str, Any] = {
            vector_name or "": [float(value) for value in vector]
        }
        sparse_vector = sparse_vectors[len(points)]
        if sparse_vector is not None:
            point_vector[sparse_vector_name] = sparse_vector
        points.append(
            models.PointStruct(
                id=_point_id(document_uuid, number),
                vector=point_vector,
                payload=payload,
            )
        )
    if len({point.id for point in points}) != len(points):
        raise ValueError("Vector JSON contains duplicate chunk numbers")
    return document_uuid, points


def _existing_point_ids(client: QdrantClient, collection: str, document_uuid: str) -> set[Any]:
    selector = models.Filter(
        must=[models.FieldCondition(key="uuid", match=models.MatchValue(value=document_uuid))]
    )
    found: set[Any] = set()
    offset = None
    while True:
        points, offset = client.scroll(
            collection_name=collection,
            scroll_filter=selector,
            limit=SCROLL_PAGE_SIZE,
            offset=offset,
            with_payload=False,
            with_vectors=False,
        )
        found.update(point.id for point in points)
        if offset is None:
            break
    return found


def _collection_vector_target(
    client: QdrantClient, collection: str
) -> tuple[str | None, int | None]:
    """Resolve the collection's sole vector or configured named vector."""
    info = client.get_collection(collection)
    vectors = info.config.params.vectors
    requested_name = os.environ.get("QDRANT_VECTOR_NAME", "").strip()
    if isinstance(vectors, dict):
        names = list(vectors)
        if requested_name:
            if requested_name not in vectors:
                raise RuntimeError(
                    f"QDRANT_VECTOR_NAME '{requested_name}' is not in collection vectors: {names}"
                )
            vector_name = requested_name
        elif len(names) == 1:
            vector_name = names[0]
        else:
            raise RuntimeError(
                "The Qdrant collection has multiple named vectors. Set QDRANT_VECTOR_NAME "
                f"to one of: {names}"
            )
        size = getattr(vectors[vector_name], "size", None)
        return vector_name, size
    if requested_name:
        raise RuntimeError(
            "QDRANT_VECTOR_NAME is set but the collection uses an unnamed vector"
        )
    return None, getattr(vectors, "size", None)


def _delete_points(client: QdrantClient, collection: str, point_ids: list[Any]) -> None:
    for offset in range(0, len(point_ids), UPSERT_BATCH_SIZE):
        client.delete(
            collection_name=collection,
            points_selector=models.PointIdsList(points=point_ids[offset:offset + UPSERT_BATCH_SIZE]),
            wait=True,
        )


def run_qdrant_upload(force: bool = False) -> tuple[int, int]:
    metadata_root = json.loads(
        Path(__file__).with_name("metadata.json").read_text(encoding="utf-8")
    )
    if not isinstance(metadata_root, dict):
        raise RuntimeError("metadata.json root must be an object")
    url = required_env("QDRANT_URL")
    collection = required_env("QDRANT_COLLECTION")
    group_uuid = required_env("GROUP_UUID")
    timeout_text = required_env("QDRANT_TIMEOUT")
    try:
        timeout = float(timeout_text)
    except ValueError as exc:
        raise RuntimeError("QDRANT_TIMEOUT must be a number of seconds") from exc
    if timeout <= 0:
        raise RuntimeError("QDRANT_TIMEOUT must be greater than zero")
    client = QdrantClient(
        url=url,
        api_key=os.environ.get("QDRANT_API_KEY") or None,
        timeout=timeout,
    )
    if not client.collection_exists(collection):
        raise RuntimeError(f"Qdrant collection '{collection}' does not exist")
    vector_name, vector_size = _collection_vector_target(client, collection)
    sparse_vector_name = (
        os.environ.get("QDRANT_SPARSE_VECTOR_NAME", "").strip() or "text-sparse"
    )
    sparse_model_name = (
        os.environ.get("QDRANT_SPARSE_MODEL", "Qdrant/bm25").strip() or "Qdrant/bm25"
    )
    ensure_sparse_vector(client, collection, sparse_vector_name)
    sparse_encoder = create_sparse_encoder(sparse_model_name)
    if vector_name:
        print(f"[qdrant] Using collection vector '{vector_name}' ({vector_size} dimensions)", flush=True)
    else:
        print(f"[qdrant] Using the collection's unnamed vector ({vector_size} dimensions)", flush=True)

    connection = connect_db()
    succeeded = failed = 0
    try:
        qdrant_vector_state = json.dumps(
            {
                "version": "1",
                "dense_name": vector_name or "collection-default",
                "sparse_name": sparse_vector_name,
                "sparse_model": sparse_model_name,
            },
            sort_keys=True,
        )
        previous_vector_state = connection.execute(
            "SELECT value FROM pipeline_state WHERE key = 'qdrant_vector_schema'"
        ).fetchone()
        if (
            previous_vector_state is None
            or previous_vector_state["value"] != qdrant_vector_state
        ):
            cursor = connection.execute(
                "UPDATE files SET qdrant_status = 'pending', qdrant_error = NULL "
                "WHERE embed_status = 'succeeded'"
            )
            connection.execute(
                "INSERT OR REPLACE INTO pipeline_state(key, value) "
                "VALUES ('qdrant_vector_schema', ?)",
                (qdrant_vector_state,),
            )
            connection.commit()
            print(
                "[qdrant] Sparse vector configuration changed; queued "
                f"{cursor.rowcount:,} file(s) for vector refresh.",
                flush=True,
            )
        all_rows = connection.execute(
            "SELECT * FROM files WHERE setup_status = 'succeeded' "
            "AND extract_status = 'succeeded' AND embed_status = 'succeeded' "
            "ORDER BY id"
        ).fetchall()
        rows = [
            row for row in all_rows
            if force or row["qdrant_status"] != "succeeded"
        ]
        total = len(rows)
        for current, row in enumerate(rows, start=1):
            log_file_progress("qdrant", current, total, row["source_path"])
            log_step("qdrant", 1, 6, "Validate the vector JSON path")
            update_file_stage(
                connection, row["id"], "qdrant_status", "qdrant_error", "pending",
                qdrant_point_count=None,
            )
            connection.commit()
            try:
                if not row["vector_path"]:
                    raise FileNotFoundError("SQLite has no vector JSON path for this file")
                vector_path = local_path(row["vector_path"])
                if not vector_path.is_file():
                    raise FileNotFoundError(f"Vector JSON is missing: {vector_path}")
                log_step("qdrant", 2, 6, "Read embeddings and filter payloads")
                document_metadata = json.loads(row["metadata_json"])
                if not isinstance(document_metadata, dict):
                    raise ValueError("SQLite document metadata is not an object")
                document_uuid, points = _read_vector_file(
                    vector_path,
                    vector_name=vector_name,
                    vector_size=vector_size,
                    sparse_vector_name=sparse_vector_name,
                    sparse_encoder=sparse_encoder,
                    document_type=row["document_type"],
                    cosmos_id=cosmos_document_item_id(group_uuid, row["source_path"]),
                    document_metadata=document_metadata,
                    metadata_root=metadata_root,
                )
                log_step("qdrant", 3, 6, "Find existing points for this document UUID")
                old_ids = _existing_point_ids(client, collection, document_uuid)
                point_ids = [point.id for point in points]
                log_step("qdrant", 4, 6, f"Upsert {len(points)} chunk point(s)")
                batch_total = (len(points) + UPSERT_BATCH_SIZE - 1) // UPSERT_BATCH_SIZE
                for batch_number, offset in enumerate(
                    range(0, len(points), UPSERT_BATCH_SIZE),
                    start=1,
                ):
                    batch = points[offset:offset + UPSERT_BATCH_SIZE]
                    print(
                        f"[qdrant]   Sending batch {batch_number}/{batch_total} "
                        f"({len(batch)} point(s)); waiting for Qdrant",
                        flush=True,
                    )
                    batch_started = time.monotonic()
                    client.upsert(collection_name=collection, points=batch, wait=True)
                    print(
                        f"[qdrant]   Upserted batch {batch_number}/{batch_total} "
                        f"({len(batch)} point(s)) in "
                        f"{time.monotonic() - batch_started:.1f}s",
                        flush=True,
                    )
                stale_ids = list(old_ids.difference(point_ids))
                if stale_ids:
                    log_step("qdrant", 5, 6, "Remove stale points from an earlier chunk set")
                    _delete_points(client, collection, stale_ids)
                    print(f"[qdrant]   Removed {len(stale_ids)} stale point(s)", flush=True)
                log_step("qdrant", 6, 6, "Record upload status in SQLite")
                update_file_stage(
                    connection,
                    row["id"],
                    "qdrant_status",
                    "qdrant_error",
                    "succeeded",
                    qdrant_point_count=len(points),
                )
                print(f"[qdrant]   Uploaded {len(points)} point(s)", flush=True)
                succeeded += 1
            except Exception as exc:
                message = str(exc)
                update_file_stage(
                    connection, row["id"], "qdrant_status", "qdrant_error", "failed", message
                )
                record_event(connection, "qdrant", row["source_path"], message)
                print(f"[qdrant] ERROR {row['source_path']}: {message}", file=sys.stderr, flush=True)
                failed += 1
            connection.commit()
    finally:
        connection.close()
        client.close()
    print(f"[qdrant] Uploaded vectors for {succeeded} file(s); failed {failed}.")
    return succeeded, failed


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--force", action="store_true", help="upsert completed vector files again")
    args = parser.parse_args()
    try:
        _, failures = run_qdrant_upload(force=args.force)
        raise SystemExit(1 if failures else 0)
    except Exception as exc:
        print(f"[qdrant] ERROR: {exc}", file=sys.stderr, flush=True)
        raise SystemExit(1)
