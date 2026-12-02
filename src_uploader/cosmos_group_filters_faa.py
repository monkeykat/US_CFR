"""Aggregate FAA filter values and upsert them onto the Cosmos group item."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
from typing import Any

from src_uploader import config_faa
from src_uploader.faa_common import connect_db, log_file_progress
from src_uploader.metadata_filters_faa import hierarchical_filter_nodes
from src_uploader.upload_common_faa import (
    apply_partition_key_defaults,
    cosmos_container,
    local_path,
    required_env,
)


MAX_COSMOS_ITEM_BYTES = 2 * 1024 * 1024


def _specific_for(document_type: str, metadata_root: dict[str, Any]) -> dict[str, Any] | None:
    specific_root = metadata_root.get("metadata_specific", {})
    if not isinstance(specific_root, dict):
        return None
    for item in specific_root.get("include_vector_db", []):
        if isinstance(item, dict) and item.get("name:", item.get("name")) == document_type:
            return item
    return None


def _with_values(
    metadata_item: dict[str, Any],
    documents: list[dict[str, Any]],
    *,
    general: bool = False,
) -> dict[str, Any]:
    result = {key: value for key, value in metadata_item.items() if key != "include_vector_db"}
    definitions = metadata_item.get("include_vector_db")
    if isinstance(definitions, list):
        result["include_vector_db"] = hierarchical_filter_nodes(
            definitions,
            documents,
            general=general,
        )
    return result


def build_group_metadata() -> tuple[dict[str, Any], int]:
    metadata_root = json.loads(
        Path(__file__).with_name("metadata.json").read_text(encoding="utf-8")
    )
    general_items = [
        item for item in metadata_root.get("metadata_general", []) if isinstance(item, dict)
    ]
    specific_sources: list[tuple[str, dict[str, Any]]] = []
    documents_by_type: dict[str, list[dict[str, Any]]] = {}
    for document_type, enabled in config_faa.DOCUMENT_TYPES.items():
        if not enabled:
            continue
        metadata_item = _specific_for(document_type, metadata_root)
        if metadata_item is None:
            raise RuntimeError(f"metadata.json has no metadata_specific entry for {document_type}")
        definitions = metadata_item.get("include_vector_db", [])
        if not isinstance(definitions, list):
            definitions = []
        specific_sources.append((document_type, metadata_item))
        documents_by_type[document_type] = []

    connection = connect_db()
    try:
        documents = connection.execute(
            "SELECT document_type, metadata_json, source_path, vector_path FROM files "
            "WHERE setup_status = 'succeeded' AND extract_status = 'succeeded' "
            "AND embed_status = 'succeeded' "
            "ORDER BY id"
        ).fetchall()
    finally:
        connection.close()
    if not documents:
        raise RuntimeError("No successfully embedded FAA documents with chunks are available")

    document_total = 0
    general_documents: list[dict[str, Any]] = []
    for number, row in enumerate(documents, start=1):
        log_file_progress("cosmos-group", number, len(documents), row["source_path"])
        print("[cosmos-group]   Step 1/3: Check the generated vector file", flush=True)
        if not row["vector_path"]:
            raise RuntimeError(f"No vector JSON path is recorded for {row['source_path']}")
        vector_path = local_path(row["vector_path"])
        try:
            vector_data = json.loads(vector_path.read_text(encoding="utf-8"))
        except Exception as exc:
            raise RuntimeError(f"Could not read vector JSON {vector_path}: {exc}") from exc
        chunks = vector_data.get("chunks") if isinstance(vector_data, dict) else None
        if not isinstance(chunks, list):
            raise RuntimeError(f"Vector JSON has no chunks array: {vector_path}")
        if not chunks:
            continue
        print("[cosmos-group]   Step 2/3: Read saved document metadata", flush=True)
        document = json.loads(row["metadata_json"])
        if not isinstance(document, dict):
            raise RuntimeError(f"Stored metadata is not an object for {row['source_path']}")
        document_type = row["document_type"]
        print("[cosmos-group]   Step 3/3: Aggregate this document's filter values", flush=True)
        document_total += 1
        general_documents.append(document)
        if document_type in documents_by_type:
            documents_by_type[document_type].append(document)

    entry: dict[str, Any] = {"metadata_group": metadata_root.get("metadata_group", "FAA")}
    entry["metadata_general"] = [
        _with_values(item, general_documents, general=True)
        for item in general_items
    ]
    specific_root = metadata_root.get("metadata_specific", {})
    if not isinstance(specific_root, dict):
        raise RuntimeError("metadata.json metadata_specific must be an object")
    entry["metadata_specific"] = {
        key: value
        for key, value in specific_root.items()
        if key != "include_vector_db"
    }
    entry["metadata_specific"]["include_vector_db"] = [
        _with_values(item, documents_by_type[document_type])
        for document_type, item in specific_sources
    ]
    return entry, document_total


def _existing_group(container: Any, group_uuid: str) -> dict[str, Any] | None:
    query = container.query_items(
        query="SELECT * FROM c WHERE c.id = @id",
        parameters=[{"name": "@id", "value": group_uuid}],
        enable_cross_partition_query=True,
    )
    return next(iter(query), None)


def run_group_filter_upload() -> int:
    group_uuid = required_env("GROUP_UUID")
    metadata_entry, document_count = build_group_metadata()
    print("[cosmos-group] Step 1/3: Connect to the configured Cosmos group container", flush=True)
    client, container, partition_paths = cosmos_container(
        "COSMOS_GROUPS_CONTAINER", "groups"
    )
    try:
        existing = _existing_group(container, group_uuid)
        item = (
            {key: value for key, value in existing.items() if not key.startswith("_")}
            if existing
            else {"id": group_uuid}
        )
        item["id"] = group_uuid
        group_name = os.environ.get("DOCUMENT_GROUP_NAME", "").strip()
        item.setdefault("groupName", group_name or str(metadata_entry["metadata_group"]))
        item["groupID"] = group_uuid
        metadata = item.get("metadata", [])
        if not isinstance(metadata, list):
            raise RuntimeError("Existing Cosmos group 'metadata' field is not an array")
        metadata = [
            record
            for record in metadata
            if not isinstance(record, dict)
            or record.get("metadata_group") != metadata_entry["metadata_group"]
        ]
        metadata.append(metadata_entry)
        item["metadata"] = metadata
        print("[cosmos-group] Step 2/3: Merge the FAA metadata entry into the group", flush=True)
        apply_partition_key_defaults(
            item,
            partition_paths,
            fallback=item.get("groupName", metadata_entry["metadata_group"]),
        )
        size = len(json.dumps(item, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
        if size > MAX_COSMOS_ITEM_BYTES:
            raise RuntimeError(
                f"Aggregated Cosmos group item is {size:,} bytes, above the 2 MiB limit"
            )
        print("[cosmos-group] Step 3/3: Upsert the group item", flush=True)
        container.upsert_item(body=item)
    finally:
        client.close()
    print(
        f"[cosmos-group] Upserted FAA filter hierarchy for {document_count:,} embedded local documents "
        f"to group {group_uuid}."
    )
    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    try:
        raise SystemExit(run_group_filter_upload())
    except Exception as exc:
        print(f"[cosmos-group] ERROR: {exc}", file=sys.stderr, flush=True)
        raise SystemExit(1)
