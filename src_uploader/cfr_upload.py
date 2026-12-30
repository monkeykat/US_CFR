"""Upload CFR XML source, Cosmos metadata, and dense plus sparse vectors."""

from __future__ import annotations

import argparse
import array
import copy
import hashlib
import json
import re
import sqlite3
import sys
import time
from collections import defaultdict
from itertools import islice
from pathlib import Path
from typing import Any
import xml.etree.ElementTree as ET

from . import config
from .qdrant_sparse import (
    create_sparse_encoder,
    encode_sparse_vectors,
    ensure_sparse_vector,
)
from .cfr_common import (
    apply_partition_key_defaults,
    cfr_title_group_id,
    mark_source_changes_uploaded,
    open_source_database,
    open_vector_database,
    partition_key_for_item,
    read_state,
    record_event,
    sha256_file,
    utc_now,
    write_state,
)


QDRANT_PAYLOAD_SCHEMA_VERSION = "6"
# Bump when document ownership/group assignment changes so existing Cosmos
# records are upserted into their title-specific group partitions.
COSMOS_DOCUMENT_SCHEMA_VERSION = "7"
BLOB_ARTIFACT_SCHEMA_VERSION = "2"
QDRANT_VECTOR_SCHEMA_VERSION = "1"


def _hierarchy_filter_definition(
    definition: dict[str, Any], documents: list[dict[str, Any]]
) -> dict[str, Any] | list[dict[str, Any]]:
    field_name = definition["field"]
    documents_by_value: dict[str, list[dict[str, Any]]] = defaultdict(list)
    missing_documents = []
    for document in documents:
        value = document.get(field_name)
        if value is None or str(value).strip() == "":
            missing_documents.append(document)
        else:
            documents_by_value[str(value)].append(document)

    branches: list[dict[str, Any]] = []
    for value in sorted(documents_by_value, key=lambda item: (item.casefold(), item)):
        child = definition.get("child")
        child_node = (
            _hierarchy_filter_definition(child, documents_by_value[value])
            if child
            else []
        )
        branches.append({"name": value, "sub": child_node})

    output: list[dict[str, Any]] = []
    if branches:
        output.append(
            {
                "names": [field_name],
                "display_name": definition["display_name"],
                "values": branches,
            }
        )

    child = definition.get("child")
    if child and missing_documents:
        skipped_level = _hierarchy_filter_definition(child, missing_documents)
        if isinstance(skipped_level, list):
            output.extend(skipped_level)
        elif skipped_level:
            output.append(skipped_level)

    if len(output) == 1:
        return output[0]
    return output


def _require(value: str, name: str) -> str:
    if not value:
        raise RuntimeError(f"{name} is missing from the project-root .env file")
    return value


def _azure_clients():
    from azure.storage.blob import BlobServiceClient

    service = BlobServiceClient.from_connection_string(
        _require(config.AZURE_STORAGE_CONNECTION_STRING, "AZURE_STORAGE_CONNECTION_STRING"),
        max_block_size=config.AZURE_BLOB_MAX_BLOCK_SIZE,
        max_single_put_size=config.AZURE_BLOB_MAX_SINGLE_PUT_SIZE,
        retry_total=config.AZURE_BLOB_RETRY_COUNT,
        retry_connect=config.AZURE_BLOB_RETRY_COUNT,
        retry_read=config.AZURE_BLOB_RETRY_COUNT,
        retry_status=config.AZURE_BLOB_RETRY_COUNT,
        connection_timeout=config.AZURE_BLOB_CONNECTION_TIMEOUT,
        read_timeout=config.AZURE_BLOB_READ_TIMEOUT,
    )
    return service, service.get_container_client(
        _require(config.AZURE_STORAGE_CONTAINER, "AZURE_STORAGE_CONTAINER")
    )


def _cosmos_clients(container_name: str, kind: str):
    from azure.cosmos import CosmosClient, exceptions

    client = CosmosClient(
        _require(config.COSMOS_ENDPOINT, "COSMOS_ENDPOINT"),
        credential=_require(config.COSMOS_KEY, "COSMOS_KEY"),
    )
    database = client.get_database_client(config.CFR_COSMOS_DATABASE)
    try:
        database.read()
        container = database.get_container_client(container_name)
        properties = container.read()
    except exceptions.CosmosResourceNotFoundError as exc:
        client.close()
        raise RuntimeError(
            f"Cosmos {kind} container/database was not found: "
            f"{config.CFR_COSMOS_DATABASE}/{container_name}"
        ) from exc
    return client, container, properties.get("partitionKey", {}).get("paths", [])


def _existing_cosmos_item(container: Any, item_id: str) -> dict[str, Any] | None:
    rows = container.query_items(
        query="SELECT * FROM c WHERE c.id = @id",
        parameters=[{"name": "@id", "value": item_id}],
        enable_cross_partition_query=True,
    )
    return next(iter(rows), None)


def _cosmos_items_with_id(container: Any, item_id: str) -> list[dict[str, Any]]:
    rows = container.query_items(
        query="SELECT * FROM c WHERE c.id = @id",
        parameters=[{"name": "@id", "value": item_id}],
        enable_cross_partition_query=True,
    )
    return list(rows)


def _xml_shell(element: ET.Element) -> ET.Element:
    shell = ET.Element(element.tag, dict(element.attrib))
    if element.text and element.text.strip():
        shell.text = element.text
    for child in element:
        if str(child.tag).upper() == "HEAD":
            shell.append(copy.deepcopy(child))
    return shell


def _iter_xml_fragments(path: Path):
    """Yield Part fragments and standalone sections/appendices without a Part."""
    from src.ecfr_database import _XmlEntityReader

    stack: list[ET.Element] = []
    path_stack: list[str] = []
    child_counts: list[dict[str, int]] = []
    root_element = None
    root_path = None
    fragments_yielded = 0

    with path.open("rb") as stream:
        events = ET.iterparse(_XmlEntityReader(stream), events=("start", "end"))
        for event, element in events:
            if event == "start":
                tag = str(element.tag).upper()
                if child_counts:
                    counts = child_counts[-1]
                    counts[tag] = counts.get(tag, 0) + 1
                    element_path = f"{path_stack[-1]}/{tag}[{counts[tag]}]"
                else:
                    element_path = f"/{tag}[1]"
                    root_element = element
                    root_path = element_path
                stack.append(element)
                path_stack.append(element_path)
                child_counts.append({})
                continue

            node_type = str(element.attrib.get("TYPE", "")).upper()
            ancestor_types = [
                str(ancestor.attrib.get("TYPE", "")).upper()
                for ancestor in stack[:-1]
            ]
            has_part = "PART" in ancestor_types
            unit_type = None
            if node_type == "PART" and not has_part:
                unit_type = "part"
            elif node_type in {"SECTION", "APPENDIX"} and not has_part:
                unit_type = node_type.casefold()

            if unit_type:
                parent = stack[-2] if len(stack) > 1 else None
                wrapper = _xml_shell(stack[0])
                wrapper_parent = wrapper
                for ancestor in stack[1:-1]:
                    shell = _xml_shell(ancestor)
                    wrapper_parent.append(shell)
                    wrapper_parent = shell
                original_tail = element.tail
                element.tail = None
                wrapper_parent.append(element)
                payload = ET.tostring(wrapper, encoding="utf-8", xml_declaration=True)
                wrapper_parent.remove(element)
                element.tail = original_tail
                fragments_yielded += 1
                yield (
                    path_stack[-1],
                    unit_type,
                    element.attrib.get("N"),
                    payload,
                )
                if parent is not None:
                    parent.remove(element)
                element.clear()

            stack.pop()
            path_stack.pop()
            child_counts.pop()

    if fragments_yielded == 0 and root_element is not None:
        payload = ET.tostring(root_element, encoding="utf-8", xml_declaration=True)
        yield root_path or "/ECFR[1]", "title", path.stem.removeprefix("title-"), payload


def _xml_blob_name(
    title_number: int, unit_path: str, unit_type: str, identifier: str | None, xml_hash: str
) -> str:
    group_id = cfr_title_group_id(config.CFR_GROUP_UUID, title_number)
    label = re.sub(r"[^A-Za-z0-9]+", "-", identifier or "unlabeled").strip("-").lower()
    label = label[:36] or "unlabeled"
    path_hash = hashlib.sha256(unit_path.encode("utf-8")).hexdigest()[:10]
    return (
        f"{group_id}/title-{title_number}-{unit_type}-{label}-"
        f"{path_hash}-{xml_hash[:20]}.xml"
    )


def _path_prefixes(xml_path: str) -> list[str]:
    pieces = [piece for piece in xml_path.split("/") if piece]
    return ["/" + "/".join(pieces[:index]) for index in range(len(pieces), 0, -1)]


def _write_blob_files(
    source: sqlite3.Connection, vector: sqlite3.Connection
) -> tuple[int, int]:
    from azure.storage.blob import ContentSettings

    print("[cfr-blob] Connecting to Blob Storage", flush=True)
    service, container = _azure_clients()
    succeeded = failed = 0
    try:
        print(
            f"[cfr-blob] Transfer settings: block={config.AZURE_BLOB_MAX_BLOCK_SIZE:,} B, "
            f"single_put={config.AZURE_BLOB_MAX_SINGLE_PUT_SIZE:,} B, "
            f"retries={config.AZURE_BLOB_RETRY_COUNT}",
            flush=True,
        )
        titles = vector.execute(
            "SELECT title_number, xml_sha256 FROM cfr_titles "
            "WHERE xml_sha256 IS NOT NULL AND blob_status <> 'succeeded' "
            "ORDER BY title_number"
        ).fetchall()
        for title_index, title in enumerate(titles, start=1):
            title_number = int(title["title_number"])
            xml_path = config.DOWNLOADS_DIR / f"title-{title_number}.xml"
            title_failed = 0
            unit_blob_names: dict[str, str] = {}
            try:
                if not xml_path.is_file():
                    raise FileNotFoundError(f"Title XML is missing: {xml_path}")
                actual_hash = sha256_file(xml_path)
                if actual_hash != title["xml_sha256"]:
                    raise RuntimeError(
                        f"Title {title_number} changed after vectorization; rerun the CFR pipeline"
                    )
                vector.execute(
                    "UPDATE cfr_xml_blobs SET is_current = 0, updated_at = ? "
                    "WHERE title_number = ? AND is_current = 1",
                    (utc_now(), title_number),
                )
                vector.commit()
                print(
                    f"[cfr-blob] Splitting Title {title_number} ({xml_path.stat().st_size:,} bytes)",
                    flush=True,
                )
                for unit_index, (unit_path, unit_type, identifier, payload) in enumerate(
                    _iter_xml_fragments(xml_path), start=1
                ):
                    fragment_hash = hashlib.sha256(payload).hexdigest()
                    blob_name = _xml_blob_name(
                        title_number, unit_path, unit_type, identifier, fragment_hash
                    )
                    if unit_index == 1 or unit_index % 25 == 0 or len(payload) >= 8 * 1024 * 1024:
                        print(
                            f"[cfr-blob] Title {title_number} {unit_type} "
                            f"{identifier or unit_path}: fragment {unit_index:,}, "
                            f"{len(payload):,} bytes",
                            flush=True,
                        )
                    old = vector.execute(
                        "SELECT blob_name FROM cfr_xml_blobs WHERE title_number = ? "
                        "AND unit_path = ? AND xml_sha256 = ?",
                        (title_number, unit_path, fragment_hash),
                    ).fetchone()
                    if old and old[0] != blob_name:
                        vector.execute(
                            "INSERT OR IGNORE INTO cfr_stale_blob_names "
                            "(title_number, blob_name, updated_at) VALUES (?, ?, ?)",
                            (title_number, old[0], utc_now()),
                        )
                    vector.execute(
                        """INSERT INTO cfr_xml_blobs
                           (title_number, unit_path, unit_type, unit_identifier, xml_sha256,
                            blob_name, status, is_current, error, updated_at)
                           VALUES (?, ?, ?, ?, ?, ?, 'pending', 1, NULL, ?)
                           ON CONFLICT(title_number, unit_path, xml_sha256) DO UPDATE SET
                             unit_type = excluded.unit_type,
                             unit_identifier = excluded.unit_identifier,
                             status = CASE WHEN cfr_xml_blobs.blob_name <> excluded.blob_name
                                           THEN 'pending' ELSE cfr_xml_blobs.status END,
                             error = CASE WHEN cfr_xml_blobs.blob_name <> excluded.blob_name
                                          THEN NULL ELSE cfr_xml_blobs.error END,
                             blob_name = excluded.blob_name,
                             is_current = 1,
                             updated_at = excluded.updated_at""",
                        (
                            title_number,
                            unit_path,
                            unit_type,
                            identifier,
                            fragment_hash,
                            blob_name,
                            utc_now(),
                        ),
                    )
                    vector.commit()
                    try:
                        blob = container.get_blob_client(blob_name)
                        if not blob.exists():
                            blob.upload_blob(
                                payload,
                                overwrite=False,
                                metadata={
                                    "group_id": cfr_title_group_id(
                                        config.CFR_GROUP_UUID, title_number
                                    ),
                                    "title_number": str(title_number),
                                    "xml_sha256": fragment_hash,
                                    "xml_path": hashlib.sha256(
                                        unit_path.encode("utf-8")
                                    ).hexdigest(),
                                    "artifact_type": f"cfr_{unit_type}_xml",
                                },
                                content_settings=ContentSettings(
                                    content_type="application/xml; charset=utf-8"
                                ),
                                max_concurrency=1,
                            )
                        vector.execute(
                            "UPDATE cfr_xml_blobs SET status = 'succeeded', error = NULL, "
                            "updated_at = ? WHERE title_number = ? AND unit_path = ? "
                            "AND xml_sha256 = ?",
                            (utc_now(), title_number, unit_path, fragment_hash),
                        )
                        vector.commit()
                        unit_blob_names[unit_path] = blob_name
                        succeeded += 1
                    except Exception as exc:
                        vector.execute(
                            "UPDATE cfr_xml_blobs SET status = 'failed', error = ?, "
                            "updated_at = ? WHERE title_number = ? AND unit_path = ? "
                            "AND xml_sha256 = ?",
                            (str(exc), utc_now(), title_number, unit_path, fragment_hash),
                        )
                        vector.commit()
                        record_event(
                            vector,
                            "blob",
                            f"Title {title_number} {unit_type} {identifier or unit_path}",
                            str(exc),
                        )
                        title_failed += 1
                        failed += 1
                        print(
                            f"[cfr-blob] ERROR Title {title_number} {unit_type} "
                            f"{identifier or unit_path}: {exc}",
                            file=sys.stderr,
                            flush=True,
                        )

                node_paths = {
                    int(row[0]): row[1]
                    for row in source.execute(
                        "SELECT document_id, xml_path FROM xml_nodes "
                        "WHERE title_number = ? AND document_id IS NOT NULL "
                        "ORDER BY source_order",
                        (title_number,),
                    )
                }
                document_rows = vector.execute(
                    "SELECT document_key, source_id, xml_path, xml_blob_name "
                    "FROM cfr_documents WHERE title_number = ? AND active = 1",
                    (title_number,),
                ).fetchall()
                mappings = []
                unmapped = []
                for document in document_rows:
                    xml_path_value = document["xml_path"] or node_paths.get(
                        document["source_id"]
                    )
                    blob_name = next(
                        (
                            unit_blob_names[prefix]
                            for prefix in _path_prefixes(xml_path_value or "")
                            if prefix in unit_blob_names
                        ),
                        None,
                    )
                    if blob_name is None:
                        unmapped.append(document["document_key"])
                        continue
                    mappings.append(
                        (blob_name, int(blob_name != document["xml_blob_name"]), document["document_key"])
                    )
                if unmapped:
                    raise RuntimeError(
                        f"Could not map {len(unmapped):,} active source record(s) to a Part/standalone XML blob; "
                        f"first document key: {unmapped[0]}"
                    )
                vector.executemany(
                    "UPDATE cfr_documents SET xml_blob_name = ?, "
                    "cosmos_status = CASE WHEN ? = 1 AND EXISTS ("
                    "SELECT 1 FROM cfr_chunks c WHERE c.document_key = cfr_documents.document_key "
                    "AND c.is_current = 1 AND c.is_selected = 1) THEN 'pending' ELSE cosmos_status END, "
                    "cosmos_error = CASE WHEN ? = 1 THEN NULL ELSE cosmos_error END, "
                    "updated_at = ? WHERE document_key = ?",
                    [
                        (blob_name, changed, changed, utc_now(), document_key)
                        for blob_name, changed, document_key in mappings
                    ],
                )
                vector.commit()
                if title_failed:
                    raise RuntimeError(f"{title_failed:,} XML blob upload(s) failed")
                vector.execute(
                    "UPDATE cfr_titles SET xml_blob_name = NULL, blob_status = 'succeeded', "
                    "blob_error = NULL, updated_at = ? WHERE title_number = ?",
                    (utc_now(), title_number),
                )
                vector.commit()
                print(
                    f"[cfr-blob] Title {title_number}: prepared {len(unit_blob_names):,} "
                    f"Part/standalone XML blob(s) ({title_index:,}/{len(titles):,} titles)",
                    flush=True,
                )
            except Exception as exc:
                vector.execute(
                    "UPDATE cfr_titles SET blob_status = 'failed', blob_error = ?, "
                    "updated_at = ? WHERE title_number = ?",
                    (str(exc), utc_now(), title_number),
                )
                vector.commit()
                record_event(vector, "blob", str(title_number), str(exc))
                if not title_failed:
                    failed += 1
                print(
                    f"[cfr-blob] ERROR Title {title_number}: {exc}",
                    file=sys.stderr,
                    flush=True,
                )
    finally:
        service.close()
    return succeeded, failed


def _metadata_group(source: sqlite3.Connection, title_number: int) -> dict[str, Any]:
    title_row = source.execute(
        "SELECT name FROM titles WHERE number = ?", (title_number,)
    ).fetchone()
    title_name = title_row[0] if title_row else None
    hierarchy_documents = []
    for row in source.execute(
        "SELECT d.path_json FROM documents d "
        "WHERE lower(d.type) IN ('section', 'appendix') "
        "AND d.title_number = ? AND length(trim(d.body)) > 0 ORDER BY d.id",
        (title_number,),
    ):
        path = json.loads(row[0] or "{}")
        hierarchy_documents.append(
            {
                "title_filter": str(title_number),
                "subtitle": path.get("subtitle"),
                "chapter": path.get("chapter"),
                "subchapter": path.get("subchapter"),
                "part": path.get("part"),
                "subpart": path.get("subpart"),
                "section": path.get("section"),
            }
        )
    hierarchy_definition = {
        "field": "title_filter",
        "display_name": "Title",
        "child": {
            "field": "subtitle",
            "display_name": "Subtitle",
            "child": {
                "field": "chapter",
                "display_name": "Chapter",
                "child": {
                    "field": "subchapter",
                    "display_name": "Subchapter",
                    "child": {
                        "field": "part",
                        "display_name": "Part",
                        "child": {
                            "field": "subpart",
                            "display_name": "Subpart",
                            "child": {"field": "section", "display_name": "Section"},
                        },
                    },
                },
            },
        },
    }
    hierarchy_filter = _hierarchy_filter_definition(
        hierarchy_definition, hierarchy_documents
    )
    hierarchy_filters = (
        hierarchy_filter if isinstance(hierarchy_filter, list) else [hierarchy_filter]
    )
    return {
        "metadata_group": "CFR",
        "metadata_subgroup": f"Title {title_number}",
        "metadata_fullname": (
            f"Title {title_number} - {title_name}"
            if title_name
            else f"Title {title_number}"
        ),
        "metadata_general": [
            {
                "name:": "GENERAL",
                "full_name": "General Filters",
                "group": "CFR",
                "initial_on": True,
                "include_vector_db": hierarchy_filters,
            }
        ],
        "metadata_specific": {
            "display_name": "CFR Content Type",
            "include_vector_db": [
                {
                    "name:": "section",
                    "full_name": "CFR Sections",
                    "group": "Sections",
                    "initial_on": True,
                },
                {
                    "name:": "appendix",
                    "full_name": "CFR Appendices",
                    "group": "Appendices",
                    "initial_on": True,
                },
            ],
        },
    }


def _remove_legacy_cfr_group(
    container: Any, partition_paths: list[str], base_group_id: str
) -> None:
    existing = _existing_cosmos_item(container, base_group_id)
    if not existing or existing.get("groupID") != base_group_id:
        return
    metadata = existing.get("metadata", [])
    if not isinstance(metadata, list):
        raise ValueError("Legacy Cosmos group 'metadata' field must be an array")
    retained = [
        record
        for record in metadata
        if not isinstance(record, dict) or record.get("metadata_group") != "CFR"
    ]
    if retained:
        item = {key: value for key, value in existing.items() if not key.startswith("_")}
        item["metadata"] = retained
        container.upsert_item(body=item)
    else:
        container.delete_item(
            item=base_group_id,
            partition_key=partition_key_for_item(existing, partition_paths, base_group_id),
        )


def _retire_legacy_cfr_group() -> None:
    client, container, partition_paths = _cosmos_clients(
        config.COSMOS_GROUPS_CONTAINER, "group"
    )
    try:
        _remove_legacy_cfr_group(
            container,
            partition_paths,
            _require(config.CFR_GROUP_UUID, "GROUP_UUID"),
        )
    finally:
        client.close()


def _upload_group_metadata(source: sqlite3.Connection) -> None:
    print("[cfr-cosmos] Connecting to Title group container", flush=True)
    client, container, partition_paths = _cosmos_clients(
        config.COSMOS_GROUPS_CONTAINER, "group"
    )
    try:
        base_group_id = _require(config.CFR_GROUP_UUID, "GROUP_UUID")
        titles = source.execute(
            "SELECT number FROM titles WHERE reserved = 0 ORDER BY number"
        ).fetchall()
        failures = []
        for index, title in enumerate(titles, start=1):
            title_number = int(title[0])
            group_id = cfr_title_group_id(base_group_id, title_number)
            try:
                entry = _metadata_group(source, title_number)
                existing = _existing_cosmos_item(container, group_id)
                if existing and existing.get("groupID") not in (None, group_id):
                    raise RuntimeError(
                        f"Title {title_number} group ID already belongs to "
                        f"{existing.get('groupID')!r}"
                    )
                item = (
                    {key: value for key, value in existing.items() if not key.startswith("_")}
                    if existing
                    else {}
                )
                item.update(
                    {
                        "id": group_id,
                        "groupID": group_id,
                        "groupName": (
                            f"{config.CFR_DOCUMENT_GROUP_NAME} — Title {title_number}"
                        ),
                    }
                )
                metadata = item.get("metadata", [])
                if not isinstance(metadata, list):
                    raise ValueError("Cosmos group 'metadata' field must be an array")
                item["metadata"] = [
                    record
                    for record in metadata
                    if not isinstance(record, dict)
                    or record.get("metadata_group") != "CFR"
                ] + [entry]
                apply_partition_key_defaults(item, partition_paths, group_id)
                encoded_size = len(
                    json.dumps(item, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
                )
                if encoded_size > config.MAX_COSMOS_ITEM_BYTES:
                    raise ValueError(
                        f"Title {title_number} Cosmos group item is {encoded_size:,} bytes; "
                        "exceeds the configured safe limit"
                    )
                container.upsert_item(body=item)
                print(
                    f"[cfr-cosmos] Updated Title {title_number} group metadata "
                    f"({index:,}/{len(titles):,})",
                    flush=True,
                )
            except Exception as exc:
                failures.append(f"Title {title_number}: {exc}")
                print(
                    f"[cfr-cosmos] ERROR Title {title_number} group metadata: {exc}",
                    file=sys.stderr,
                    flush=True,
                )
        if failures:
            raise RuntimeError("CFR title group metadata failed: " + "; ".join(failures))
        print(
            f"[cfr-cosmos] Updated {len(titles):,} Title-specific CFR document-group items",
            flush=True,
        )
    finally:
        client.close()


XML_HIERARCHY_FIELDS = {
    "TITLE": "title",
    "CHAPTER": "chapter",
    "SUBCHAP": "subchapter",
    "SUBCHAPTER": "subchapter",
    "PART": "part",
    "SUBPART": "subpart",
    "SUBJGRP": "subject_group",
    "SECTION": "section",
    "APPENDIX": "appendix",
}


def _xml_hierarchy_nodes_by_title(
    source: sqlite3.Connection, title_number: int
) -> tuple[dict[int, dict[str, Any]], dict[int, dict[str, Any]]]:
    rows = [
        dict(row)
        for row in source.execute(
            "SELECT id, parent_id, document_id, type, identifier, heading "
            "FROM xml_nodes WHERE title_number = ? ORDER BY source_order",
            (title_number,),
        )
    ]
    by_id = {row["id"]: row for row in rows}
    by_document: dict[int, dict[str, Any]] = {}
    for row in rows:
        if row["document_id"] is not None:
            by_document.setdefault(row["document_id"], row)
    return by_id, by_document


def _document_xml_hierarchies(
    row: sqlite3.Row,
    nodes_by_id: dict[int, dict[str, Any]],
    nodes_by_document: dict[int, dict[str, Any]],
) -> tuple[dict[str, str], dict[str, str]]:
    metadata = json.loads(row["metadata_json"])
    ancestors = metadata.get("ancestors", [])
    ancestor_names = {
        str(ancestor.get("type") or "").casefold(): ancestor.get("label")
        for ancestor in ancestors
    }
    xml_hierarchy: dict[str, str] = {}
    full_name_hierarchy: dict[str, str] = {}
    node = nodes_by_document.get(row["source_id"])
    chain = []
    while node is not None:
        chain.append(node)
        node = nodes_by_id.get(node["parent_id"])

    for node in reversed(chain):
        field = XML_HIERARCHY_FIELDS.get(str(node["type"] or "").upper())
        if field is None:
            continue
        identifier = str(node["identifier"] or "").strip()
        heading = str(node["heading"] or "").strip()
        value = heading if field == "subject_group" else identifier
        if value:
            xml_hierarchy[field] = value
            full_name_hierarchy[field] = heading or ancestor_names.get(field) or value

    source_hierarchy = metadata.get("hierarchy", {})
    fallback_fields = (
        "title", "chapter", "subchapter", "part", "subpart", "subject_group",
        "section", "appendix",
    )
    for field in fallback_fields:
        if field in xml_hierarchy:
            continue
        value = source_hierarchy.get(field)
        if field == "subject_group":
            value = ancestor_names.get(field) or value
        elif field == "section" and not value:
            value = metadata.get("identifier")
        if value is None or str(value).strip() == "":
            continue
        value = str(value).strip()
        xml_hierarchy[field] = value
        full_name_hierarchy[field] = str(
            ancestor_names.get(field)
            or (metadata.get("label") if field in ("section", "appendix") else "")
            or value
        ).strip()

    return xml_hierarchy, full_name_hierarchy


def _cosmos_document(
    row: sqlite3.Row,
    blob_row: sqlite3.Row,
    xml_hierarchy: dict[str, str],
    full_name_xml_hierarchy: dict[str, str],
) -> dict[str, Any]:
    return {
        "id": row["cosmos_id"],
        "groupID": cfr_title_group_id(config.CFR_GROUP_UUID, row["title_number"]),
        "documentType": "CFR",
        "fullName": "U.S. Code of Federal Regulations",
        "documentName": blob_row["blob_name"].rsplit("/", 1)[-1],
        "xmlHierarchy": xml_hierarchy,
        "fullNameXmlHierarchy": full_name_xml_hierarchy,
    }


def _upsert_pending_cosmos_documents(
    source: sqlite3.Connection, vector: sqlite3.Connection
) -> tuple[int, int]:
    from threading import Event, Lock, Thread

    print(
        f"[cfr-cosmos] Target: "
        f"{config.CFR_COSMOS_DATABASE}/{config.CFR_COSMOS_DOCS_CONTAINER}",
        flush=True,
    )
    client, container, partition_paths = _cosmos_clients(
        config.CFR_COSMOS_DOCS_CONTAINER, "document"
    )
    succeeded = failed = 0
    total = 0
    started_at = time.monotonic()
    progress_state = {
        "completed": 0,
        "succeeded": 0,
        "failed": 0,
        "current": None,
    }
    progress_lock = Lock()
    stop_progress = Event()
    progress_thread = None

    def format_duration(seconds: float) -> str:
        total_seconds = max(0, int(seconds))
        hours, remainder = divmod(total_seconds, 3600)
        minutes, seconds = divmod(remainder, 60)
        if hours:
            return f"{hours}h{minutes:02}m"
        return f"{minutes}m{seconds:02}s"

    def report_progress(*, heartbeat: bool = False) -> None:
        with progress_lock:
            completed = progress_state["completed"]
            completed_ok = progress_state["succeeded"]
            completed_failed = progress_state["failed"]
            current = progress_state["current"]
        elapsed = max(time.monotonic() - started_at, 0.001)
        remaining = max(total - completed, 0)
        rate = completed / elapsed
        eta = format_duration(remaining / rate) if rate else "calculating"
        label = "Heartbeat" if heartbeat else "Progress"
        current_text = f"; working on {current}" if heartbeat and current else ""
        percent = completed / total * 100 if total else 100.0
        print(
            f"[cfr-cosmos] {label} {completed:,}/{total:,} ({percent:.1f}%); "
            f"succeeded={completed_ok:,}, failed={completed_failed:,}, "
            f"remaining={remaining:,}; rate={rate:.1f}/s; "
            f"elapsed={format_duration(elapsed)}, ETA={eta}{current_text}",
            flush=True,
        )

    def progress_heartbeat() -> None:
        while not stop_progress.wait(15):
            report_progress(heartbeat=True)

    try:
        rows = vector.execute(
            "SELECT d.*, t.blob_status AS title_blob_status FROM cfr_documents d "
            "JOIN cfr_titles t ON t.title_number = d.title_number "
            "WHERE d.active = 1 AND d.embed_status = 'succeeded' "
            "AND d.cosmos_status <> 'succeeded' AND t.blob_status = 'succeeded' "
            "AND EXISTS (SELECT 1 FROM cfr_chunks c "
            "WHERE c.document_key = d.document_key AND c.is_current = 1 "
            "AND c.is_selected = 1 AND c.embedding_status = 'succeeded') "
            "ORDER BY d.title_number, d.document_type, d.identifier"
        ).fetchall()
        total = len(rows)
        print(f"[cfr-cosmos] Upserting {total:,} source record(s)", flush=True)
        if total:
            progress_thread = Thread(target=progress_heartbeat, daemon=True)
            progress_thread.start()
        cached_title_number = None
        nodes_by_id: dict[int, dict[str, Any]] = {}
        nodes_by_document: dict[int, dict[str, Any]] = {}
        for index, row in enumerate(rows, start=1):
            current_item = (
                f"Title {row['title_number']} {row['document_type']} "
                f"{row['identifier']}"
            )
            with progress_lock:
                progress_state["current"] = current_item
            vector.execute(
                "UPDATE cfr_documents SET cosmos_status = 'pending', cosmos_error = NULL "
                "WHERE document_key = ?",
                (row["document_key"],),
            )
            vector.commit()
            try:
                chunk_rows = vector.execute(
                    "SELECT * FROM cfr_chunks WHERE document_key = ? "
                    "AND is_current = 1 AND is_selected = 1 "
                    "ORDER BY chunk_number",
                    (row["document_key"],),
                ).fetchall()
                if any(chunk["embedding_status"] != "succeeded" for chunk in chunk_rows):
                    raise RuntimeError("At least one current chunk does not have an embedding")
                blob_row = vector.execute(
                    "SELECT blob_name, xml_sha256 FROM cfr_xml_blobs "
                    "WHERE blob_name = ? AND title_number = ? AND is_current = 1 "
                    "AND status = 'succeeded'",
                    (row["xml_blob_name"], row["title_number"]),
                ).fetchone()
                if blob_row is None:
                    raise RuntimeError(
                        "Chapter/part XML has not been uploaded successfully"
                    )
                title_number = int(row["title_number"])
                if title_number != cached_title_number:
                    nodes_by_id, nodes_by_document = _xml_hierarchy_nodes_by_title(
                        source, title_number
                    )
                    cached_title_number = title_number
                xml_hierarchy, full_name_xml_hierarchy = _document_xml_hierarchies(
                    row, nodes_by_id, nodes_by_document
                )
                item = _cosmos_document(
                    row, blob_row, xml_hierarchy, full_name_xml_hierarchy
                )
                expected_group_id = item["groupID"]
                apply_partition_key_defaults(item, partition_paths, expected_group_id)
                size = len(json.dumps(item, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
                if size > config.MAX_COSMOS_ITEM_BYTES:
                    raise ValueError(
                        f"Cosmos item is {size:,} bytes; exceeds the configured safe limit"
                    )
                legacy_items = []
                for existing_item in _cosmos_items_with_id(container, item["id"]):
                    existing_group_id = existing_item.get("groupID")
                    if existing_group_id == expected_group_id:
                        continue
                    if existing_group_id != config.CFR_GROUP_UUID:
                        raise RuntimeError(
                            f"Cosmos item {item['id']} belongs to unexpected group "
                            f"{existing_group_id!r}"
                        )
                    legacy_items.append(existing_item)
                container.upsert_item(body=item)
                for existing_item in legacy_items:
                    container.delete_item(
                        item=item["id"],
                        partition_key=partition_key_for_item(
                            existing_item,
                            partition_paths,
                            existing_item.get("groupID"),
                        ),
                    )
                vector.execute(
                    "UPDATE cfr_documents SET cosmos_status = 'succeeded', cosmos_error = NULL, "
                    "xml_blob_name = ?, updated_at = ? WHERE document_key = ?",
                    (blob_row["blob_name"], utc_now(), row["document_key"]),
                )
                vector.commit()
                succeeded += 1
            except Exception as exc:
                vector.execute(
                    "UPDATE cfr_documents SET cosmos_status = 'failed', cosmos_error = ?, "
                    "updated_at = ? WHERE document_key = ?",
                    (str(exc), utc_now(), row["document_key"]),
                )
                vector.commit()
                record_event(vector, "cosmos", row["document_key"], str(exc))
                failed += 1
                print(
                    f"[cfr-cosmos] ERROR {row['document_key']}: {exc}",
                    file=sys.stderr,
                    flush=True,
                )
            with progress_lock:
                progress_state["completed"] = index
                progress_state["succeeded"] = succeeded
                progress_state["failed"] = failed
                progress_state["current"] = None
            if index % 250 == 0 or index == total:
                report_progress()
    finally:
        stop_progress.set()
        if progress_thread is not None:
            progress_thread.join(timeout=1)
        client.close()
    return succeeded, failed


def _qdrant_client_and_target():
    from qdrant_client import QdrantClient

    client = QdrantClient(
        url=_require(config.QDRANT_URL, "QDRANT_URL"),
        api_key=config.QDRANT_API_KEY,
        timeout=config.QDRANT_TIMEOUT,
    )
    collection = _require(config.CFR_QDRANT_COLLECTION, "QDRANT_COLLECTION")
    if not client.collection_exists(collection):
        client.close()
        raise RuntimeError(f"Qdrant collection '{collection}' does not exist")
    info = client.get_collection(collection)
    vectors = info.config.params.vectors
    if isinstance(vectors, dict):
        names = list(vectors)
        if config.CFR_QDRANT_VECTOR_NAME:
            if config.CFR_QDRANT_VECTOR_NAME not in vectors:
                client.close()
                raise RuntimeError(
                    f"CFR_QDRANT_VECTOR_NAME is not in the collection: {names}"
                )
            vector_name = config.CFR_QDRANT_VECTOR_NAME
        elif len(names) == 1:
            vector_name = names[0]
        else:
            client.close()
            raise RuntimeError(
                "Set CFR_QDRANT_VECTOR_NAME for a collection with multiple vectors"
            )
        size = getattr(vectors[vector_name], "size", None)
    else:
        if config.CFR_QDRANT_VECTOR_NAME:
            client.close()
            raise RuntimeError(
                "CFR_QDRANT_VECTOR_NAME was set, but the collection has an unnamed vector"
            )
        vector_name = None
        size = getattr(vectors, "size", None)
    if size is not None and int(size) != config.EMBEDDING_DIMENSIONS:
        client.close()
        raise RuntimeError(
            f"Qdrant expects {size} dimensions, but configured embeddings have "
            f"{config.EMBEDDING_DIMENSIONS}"
        )
    return client, collection, vector_name, size


def _ensure_qdrant_indexes(client: Any, collection: str) -> None:
    from qdrant_client import models

    indexes = {
        "metadata_group": models.PayloadSchemaType.KEYWORD,
        "cosmos_id": models.PayloadSchemaType.KEYWORD,
        "document_type": models.PayloadSchemaType.KEYWORD,
        "title_number": models.PayloadSchemaType.INTEGER,
        "subtitle": models.PayloadSchemaType.KEYWORD,
        "chapter": models.PayloadSchemaType.KEYWORD,
        "subchapter": models.PayloadSchemaType.KEYWORD,
        "part": models.PayloadSchemaType.KEYWORD,
        "subpart": models.PayloadSchemaType.KEYWORD,
        "section": models.PayloadSchemaType.KEYWORD,
        "appendix": models.PayloadSchemaType.KEYWORD,
    }
    existing = client.get_collection(collection).payload_schema or {}
    for removed_field in ("document_key", "identifier", "paragraph_paths"):
        if removed_field in existing:
            client.delete_payload_index(
                collection_name=collection,
                field_name=removed_field,
                wait=True,
            )
    for name, schema in indexes.items():
        if name not in existing:
            client.create_payload_index(
                collection_name=collection,
                field_name=name,
                field_schema=schema,
                wait=True,
            )


def _decode_vector(blob: bytes, expected_dimensions: int) -> list[float]:
    values = array.array("f")
    values.frombytes(blob)
    if sys.byteorder != "little":
        values.byteswap()
    if len(values) != expected_dimensions:
        raise ValueError(
            f"Stored vector has {len(values)} dimensions; expected {expected_dimensions}"
        )
    return values.tolist()


def _qdrant_payload(row: sqlite3.Row, chunk: sqlite3.Row) -> dict[str, Any]:
    metadata = json.loads(row["metadata_json"])
    hierarchy = metadata.get("hierarchy", {})
    payload: dict[str, Any] = {
        "metadata_group": "CFR",
        "cosmos_id": row["cosmos_id"],
        "chunk_number": chunk["chunk_number"],
        "text": chunk["text"],
        "title_number": row["title_number"],
        "document_type": row["document_type"],
    }
    for key in ("subtitle", "chapter", "subchapter", "part", "subpart", "section", "appendix"):
        value = hierarchy.get(key)
        if value is not None:
            payload[key] = str(value)
    return payload


def _upsert_pending_qdrant(vector: sqlite3.Connection) -> tuple[int, int]:
    from qdrant_client import models

    if config.QDRANT_BATCH_SIZE < 1:
        raise ValueError("QDRANT_BATCH_SIZE must be positive")
    print("[cfr-qdrant] Connecting to Qdrant collection", flush=True)
    client, collection, vector_name, vector_size = _qdrant_client_and_target()
    succeeded = failed = 0
    try:
        print(
            f"[cfr-qdrant] Configuring sparse vector '{config.CFR_QDRANT_SPARSE_VECTOR_NAME}'",
            flush=True,
        )
        ensure_sparse_vector(client, collection, config.CFR_QDRANT_SPARSE_VECTOR_NAME)
        print(
            f"[cfr-qdrant] Loading sparse model '{config.QDRANT_SPARSE_MODEL}' "
            "(first use may download it)",
            flush=True,
        )
        sparse_encoder = create_sparse_encoder(config.QDRANT_SPARSE_MODEL)
        print("[cfr-qdrant] Sparse model ready", flush=True)
        _ensure_qdrant_indexes(client, collection)
        cursor = vector.execute(
            "SELECT d.*, c.chunk_id, c.chunk_number, c.text, c.vector, "
            "c.vector_dimensions, c.qdrant_point_id FROM cfr_documents d "
            "JOIN cfr_chunks c ON c.document_key = d.document_key "
            "WHERE d.active = 1 AND d.embed_status = 'succeeded' "
            "AND d.cosmos_status = 'succeeded' "
            "AND (d.qdrant_status <> 'succeeded' OR c.qdrant_status <> 'succeeded') "
            "AND c.is_current = 1 AND c.embedding_status = 'succeeded' "
            "AND c.is_selected = 1 "
            "ORDER BY d.title_number, d.document_key, c.chunk_number"
        )
        while True:
            rows = cursor.fetchmany(config.QDRANT_BATCH_SIZE)
            if not rows:
                break
            points = []
            try:
                sparse_vectors = encode_sparse_vectors(
                    sparse_encoder, [row["text"] for row in rows]
                )
                for row in rows:
                    if row["vector"] is None:
                        raise ValueError(f"No vector saved for chunk {row['chunk_id']}")
                    vector_values = _decode_vector(
                        row["vector"], int(vector_size or config.EMBEDDING_DIMENSIONS)
                    )
                    point_vector: Any = {vector_name or "": vector_values}
                    sparse_vector = sparse_vectors[len(points)]
                    if sparse_vector is not None:
                        point_vector[config.CFR_QDRANT_SPARSE_VECTOR_NAME] = sparse_vector
                    points.append(
                        models.PointStruct(
                            id=row["qdrant_point_id"],
                            vector=point_vector,
                            payload=_qdrant_payload(row, row),
                        )
                    )
                client.upsert(collection_name=collection, points=points, wait=True)
                for row in rows:
                    vector.execute(
                        "UPDATE cfr_chunks SET qdrant_status = 'succeeded', qdrant_error = NULL, updated_at = ? "
                        "WHERE chunk_id = ?",
                        (utc_now(), row["chunk_id"]),
                    )
                vector.commit()
                succeeded += len(rows)
                print(f"[cfr-qdrant] Upserted {succeeded:,} chunk point(s)", flush=True)
            except Exception as exc:
                for row in rows:
                    vector.execute(
                        "UPDATE cfr_chunks SET qdrant_status = 'failed', "
                        "qdrant_error = ?, updated_at = ? WHERE chunk_id = ?",
                        (str(exc), utc_now(), row["chunk_id"]),
                    )
                vector.commit()
                record_event(vector, "qdrant", rows[0]["chunk_id"], str(exc))
                failed += len(rows)
                print(f"[cfr-qdrant] Batch failed: {exc}", file=sys.stderr, flush=True)
                break

        vector.execute(
            "UPDATE cfr_documents SET qdrant_status = CASE WHEN EXISTS ("
            "SELECT 1 FROM cfr_chunks c WHERE c.document_key = cfr_documents.document_key "
            "AND c.is_current = 1 AND c.is_selected = 1 "
            "AND c.qdrant_status <> 'succeeded') "
            "THEN 'pending' ELSE 'succeeded' END, updated_at = ? "
            "WHERE active = 1 AND embed_status = 'succeeded' AND cosmos_status = 'succeeded'",
            (utc_now(),),
        )
        vector.commit()
    finally:
        client.close()
    return succeeded, failed


def _delete_qdrant_points(vector: sqlite3.Connection) -> tuple[int, int]:
    from qdrant_client import models

    rows = vector.execute(
        "SELECT c.chunk_id, c.qdrant_point_id FROM cfr_chunks c "
        "JOIN cfr_documents d ON d.document_key = c.document_key "
        "WHERE d.active = 0 OR (d.active = 1 AND c.is_current = 0 "
        "AND d.qdrant_status = 'succeeded') OR (d.active = 1 "
        "AND c.is_selected = 0 AND c.qdrant_status IN ('succeeded', 'failed') "
        "AND d.qdrant_status = 'succeeded') "
        "ORDER BY d.title_number, d.document_key, c.chunk_number"
    ).fetchall()
    if not rows:
        return 0, 0
    client, collection, _, _ = _qdrant_client_and_target()
    deleted = failed = 0
    try:
        for offset in range(0, len(rows), config.QDRANT_BATCH_SIZE):
            batch = rows[offset:offset + config.QDRANT_BATCH_SIZE]
            try:
                client.delete(
                    collection_name=collection,
                    points_selector=models.PointIdsList(
                        points=[row["qdrant_point_id"] for row in batch]
                    ),
                    wait=True,
                )
                vector.executemany(
                    "DELETE FROM cfr_chunks WHERE chunk_id = ? AND (is_current = 0 "
                    "OR EXISTS (SELECT 1 FROM cfr_documents d "
                    "WHERE d.document_key = cfr_chunks.document_key AND d.active = 0))",
                    [(row["chunk_id"],) for row in batch],
                )
                vector.executemany(
                    "UPDATE cfr_chunks SET vector = NULL, vector_dimensions = NULL, "
                    "embedding_model = NULL, embedding_status = 'pending', "
                    "qdrant_status = 'pending', qdrant_error = NULL, updated_at = ? "
                    "WHERE chunk_id = ? AND is_current = 1 AND is_selected = 0",
                    [(utc_now(), row["chunk_id"]) for row in batch],
                )
                vector.commit()
                deleted += len(batch)
            except Exception as exc:
                vector.executemany(
                    "UPDATE cfr_documents SET qdrant_status = 'failed', "
                    "qdrant_error = ?, updated_at = ? WHERE document_key = "
                    "(SELECT document_key FROM cfr_chunks WHERE chunk_id = ?)",
                    [(str(exc), utc_now(), row["chunk_id"]) for row in batch],
                )
                vector.commit()
                record_event(vector, "qdrant_delete", batch[0]["chunk_id"], str(exc))
                failed += len(batch)
                print(f"[cfr-qdrant] Delete batch failed: {exc}", file=sys.stderr)
                break
    finally:
        client.close()
    return deleted, failed


def _delete_inactive_cosmos_documents(vector: sqlite3.Connection) -> tuple[int, int]:
    client, container, partition_paths = _cosmos_clients(
        config.CFR_COSMOS_DOCS_CONTAINER, "document"
    )
    deleted = failed = 0
    try:
        rows = vector.execute(
            "SELECT document_key, cosmos_id, title_number FROM cfr_documents WHERE active = 0 "
            "AND NOT EXISTS (SELECT 1 FROM cfr_chunks c "
            "WHERE c.document_key = cfr_documents.document_key) "
            "ORDER BY title_number, document_key"
        ).fetchall()
        for row in rows:
            try:
                item = _existing_cosmos_item(container, row["cosmos_id"])
                title_group_id = cfr_title_group_id(
                    config.CFR_GROUP_UUID, row["title_number"]
                )
                if item and item.get("groupID") in {
                    config.CFR_GROUP_UUID,
                    title_group_id,
                }:
                    partition_key = partition_key_for_item(
                        item, partition_paths, item.get("groupID")
                    )
                    container.delete_item(item=row["cosmos_id"], partition_key=partition_key)
                vector.execute(
                    "DELETE FROM cfr_chunks WHERE document_key = ?", (row["document_key"],)
                )
                vector.execute(
                    "DELETE FROM cfr_documents WHERE document_key = ?", (row["document_key"],)
                )
                vector.commit()
                deleted += 1
            except Exception as exc:
                vector.execute(
                    "UPDATE cfr_documents SET cosmos_status = 'failed', cosmos_error = ?, "
                    "updated_at = ? WHERE document_key = ?",
                    (str(exc), utc_now(), row["document_key"]),
                )
                vector.commit()
                record_event(vector, "cosmos_delete", row["document_key"], str(exc))
                failed += 1
                print(
                    f"[cfr-cosmos] Delete failed for {row['document_key']}: {exc}",
                    file=sys.stderr,
                )
    finally:
        client.close()
    return deleted, failed


def _prune_unselected_cosmos_documents(vector: sqlite3.Connection) -> tuple[int, int]:
    """Remove active CFR source records that no longer contain selected chunks."""
    rows = vector.execute(
        "SELECT document_key, cosmos_id, title_number FROM cfr_documents d "
        "WHERE d.active = 1 AND d.cosmos_status IN ('succeeded', 'failed') "
        "AND d.xml_blob_name IS NOT NULL "
        "AND NOT EXISTS (SELECT 1 FROM cfr_chunks c "
        "WHERE c.document_key = d.document_key AND c.is_current = 1 "
        "AND c.is_selected = 1) ORDER BY d.title_number, d.document_key"
    ).fetchall()
    vector.execute(
        "UPDATE cfr_documents SET cosmos_status = 'succeeded', cosmos_error = NULL, "
        "xml_blob_name = NULL, updated_at = ? WHERE active = 1 "
        "AND cosmos_status = 'pending' AND NOT EXISTS ("
        "SELECT 1 FROM cfr_chunks c WHERE c.document_key = cfr_documents.document_key "
        "AND c.is_current = 1 AND c.is_selected = 1)",
        (utc_now(),),
    )
    vector.commit()
    if not rows:
        return 0, 0

    client, container, partition_paths = _cosmos_clients(
        config.CFR_COSMOS_DOCS_CONTAINER, "document"
    )
    deleted = failed = 0
    total = len(rows)
    print(
        f"[cfr-cosmos] Pruning {total:,} previously uploaded source record(s) "
        "without selected chunks",
        flush=True,
    )
    try:
        for index, row in enumerate(rows, start=1):
            try:
                item = _existing_cosmos_item(container, row["cosmos_id"])
                title_group_id = cfr_title_group_id(
                    config.CFR_GROUP_UUID, row["title_number"]
                )
                if item and item.get("groupID") in {
                    config.CFR_GROUP_UUID,
                    title_group_id,
                }:
                    partition_key = partition_key_for_item(
                        item, partition_paths, item.get("groupID")
                    )
                    container.delete_item(
                        item=row["cosmos_id"], partition_key=partition_key
                    )
                elif item:
                    print(
                        f"[cfr-cosmos] Skipping foreign item with CFR id "
                        f"{row['cosmos_id']}",
                        file=sys.stderr,
                        flush=True,
                    )
                vector.execute(
                    "UPDATE cfr_documents SET cosmos_status = 'succeeded', "
                    "cosmos_error = NULL, xml_blob_name = NULL, updated_at = ? "
                    "WHERE document_key = ?",
                    (utc_now(), row["document_key"]),
                )
                vector.commit()
                deleted += 1
            except Exception as exc:
                vector.execute(
                    "UPDATE cfr_documents SET cosmos_status = 'failed', cosmos_error = ?, "
                    "updated_at = ? WHERE document_key = ?",
                    (str(exc), utc_now(), row["document_key"]),
                )
                vector.commit()
                record_event(vector, "cosmos_prune", row["document_key"], str(exc))
                failed += 1
                print(
                    f"[cfr-cosmos] Prune failed for {row['document_key']}: {exc}",
                    file=sys.stderr,
                    flush=True,
                )
            if index % 1000 == 0 or index == total:
                print(
                    f"[cfr-cosmos] Prune progress {index:,}/{total:,}; "
                    f"succeeded={deleted:,}, failed={failed:,}",
                    flush=True,
                )
    finally:
        client.close()
    return deleted, failed


def _remove_stale_blobs(vector: sqlite3.Connection) -> tuple[int, int]:
    service, container = _azure_clients()
    deleted = failed = 0
    try:
        rows = vector.execute(
            "SELECT b.title_number, b.xml_sha256, b.blob_name, "
            "'title_blobs' AS source, NULL AS unit_path "
            "FROM cfr_title_blobs b WHERE b.is_current = 0 AND NOT EXISTS ("
            "SELECT 1 FROM cfr_documents d WHERE d.active = 1 "
            "AND d.xml_blob_name = b.blob_name) AND NOT EXISTS ("
            "SELECT 1 FROM cfr_documents d WHERE d.title_number = b.title_number "
            "AND (d.active = 0 OR (d.active = 1 AND "
            "(d.embed_status <> 'succeeded' OR d.cosmos_status <> 'succeeded' "
            "OR d.qdrant_status <> 'succeeded')))) UNION ALL "
            "SELECT b.title_number, b.xml_sha256, b.blob_name, "
            "'xml_blobs' AS source, b.unit_path FROM cfr_xml_blobs b "
            "WHERE b.is_current = 0 AND NOT EXISTS ("
            "SELECT 1 FROM cfr_documents d WHERE d.active = 1 "
            "AND d.xml_blob_name = b.blob_name) AND NOT EXISTS ("
            "SELECT 1 FROM cfr_documents d WHERE d.title_number = b.title_number "
            "AND (d.active = 0 OR (d.active = 1 AND "
            "(d.embed_status <> 'succeeded' OR d.cosmos_status <> 'succeeded' "
            "OR d.qdrant_status <> 'succeeded')))) UNION ALL "
            "SELECT b.title_number, NULL AS xml_sha256, b.blob_name, "
            "'stale_names' AS source, NULL AS unit_path FROM cfr_stale_blob_names b "
            "WHERE NOT EXISTS ("
            "SELECT 1 FROM cfr_documents d WHERE d.active = 1 "
            "AND d.xml_blob_name = b.blob_name) AND NOT EXISTS ("
            "SELECT 1 FROM cfr_documents d WHERE d.title_number = b.title_number "
            "AND (d.active = 0 OR (d.active = 1 AND "
            "(d.embed_status <> 'succeeded' OR d.cosmos_status <> 'succeeded' "
            "OR d.qdrant_status <> 'succeeded')))) ORDER BY title_number"
        ).fetchall()
        for row in rows:
            try:
                container.get_blob_client(row["blob_name"]).delete_blob(
                    delete_snapshots="include"
                )
                if row["source"] == "title_blobs":
                    vector.execute(
                        "DELETE FROM cfr_title_blobs WHERE title_number = ? "
                        "AND xml_sha256 = ?",
                        (row["title_number"], row["xml_sha256"]),
                    )
                elif row["source"] == "xml_blobs":
                    vector.execute(
                        "DELETE FROM cfr_xml_blobs WHERE title_number = ? "
                        "AND unit_path = ? AND xml_sha256 = ?",
                        (row["title_number"], row["unit_path"], row["xml_sha256"]),
                    )
                else:
                    vector.execute(
                        "DELETE FROM cfr_stale_blob_names WHERE blob_name = ?",
                        (row["blob_name"],),
                    )
                vector.commit()
                deleted += 1
            except Exception as exc:
                # A missing blob is already in the desired state; retain the
                # tracking row only for genuine storage errors.
                try:
                    if not container.get_blob_client(row["blob_name"]).exists():
                        if row["source"] == "title_blobs":
                            vector.execute(
                                "DELETE FROM cfr_title_blobs WHERE title_number = ? "
                                "AND xml_sha256 = ?",
                                (row["title_number"], row["xml_sha256"]),
                            )
                        elif row["source"] == "xml_blobs":
                            vector.execute(
                                "DELETE FROM cfr_xml_blobs WHERE title_number = ? "
                                "AND unit_path = ? AND xml_sha256 = ?",
                                (row["title_number"], row["unit_path"], row["xml_sha256"]),
                            )
                        else:
                            vector.execute(
                                "DELETE FROM cfr_stale_blob_names WHERE blob_name = ?",
                                (row["blob_name"],),
                            )
                        vector.commit()
                        deleted += 1
                        continue
                except Exception:
                    pass
                record_event(vector, "blob_delete", row["blob_name"], str(exc))
                failed += 1
                print(f"[cfr-blob] Could not remove stale XML {row['blob_name']}: {exc}", file=sys.stderr)
    finally:
        service.close()
    return deleted, failed


def _acknowledge_complete_titles(source: sqlite3.Connection, vector: sqlite3.Connection) -> int:
    pending_titles = {
        int(row[0])
        for row in source.execute(
            "SELECT DISTINCT title_number FROM sync_changes WHERE upload_status = 'pending'"
        )
    }
    complete: set[int] = set()
    for title_number in pending_titles:
        incomplete = vector.execute(
            "SELECT 1 FROM cfr_documents d WHERE title_number = ? AND ("
            "active = 0 OR (active = 1 AND EXISTS ("
            "SELECT 1 FROM cfr_chunks c WHERE c.document_key = d.document_key "
            "AND c.is_current = 1 AND c.is_selected = 1) AND ("
            "embed_status <> 'succeeded' OR cosmos_status <> 'succeeded' "
            "OR qdrant_status <> 'succeeded'))) LIMIT 1",
            (title_number,),
        ).fetchone()
        title = vector.execute(
            "SELECT blob_status FROM cfr_titles WHERE title_number = ?",
            (title_number,),
        ).fetchone()
        if incomplete is None and (title is None or title[0] == "succeeded"):
            complete.add(title_number)
    return mark_source_changes_uploaded(config.CFR_DATABASE, complete)


def run_uploads() -> dict[str, int]:
    from threading import Event, Thread

    started_at = time.monotonic()
    stop_heartbeat = Event()
    heartbeat_state = {"stage": "opening local source and vector databases"}

    def report_heartbeat() -> None:
        while not stop_heartbeat.wait(15):
            elapsed = int(time.monotonic() - started_at)
            minutes, seconds = divmod(elapsed, 60)
            print(
                f"[cfr-upload] Heartbeat: still running in "
                f"{heartbeat_state['stage']} ({minutes}m{seconds:02d}s elapsed)",
                flush=True,
            )

    heartbeat_thread = Thread(target=report_heartbeat, daemon=True)
    heartbeat_thread.start()
    source = None
    vector = None
    totals = {
        "blob_uploaded": 0,
        "blob_failed": 0,
        "cosmos_upserted": 0,
        "cosmos_failed": 0,
        "cosmos_pruned": 0,
        "cosmos_prune_failed": 0,
        "qdrant_upserted": 0,
        "qdrant_failed": 0,
        "qdrant_deleted": 0,
        "qdrant_delete_failed": 0,
        "cosmos_deleted": 0,
        "cosmos_delete_failed": 0,
        "blobs_deleted": 0,
        "blob_delete_failed": 0,
        "changes_acknowledged": 0,
    }
    try:
        print("[cfr-upload] Opening local source and vector databases", flush=True)
        _require(config.CFR_GROUP_UUID, "GROUP_UUID")
        source = open_source_database()
        vector = open_vector_database()
        heartbeat_state["stage"] = "checking upload state in SQLite"
        print("[cfr-upload] Preparing Blob, Cosmos, and Qdrant upload state", flush=True)
        cosmos_target = (
            f"{config.CFR_COSMOS_DATABASE}/{config.CFR_COSMOS_DOCS_CONTAINER}"
        )
        if (
            read_state(vector, "cfr_cosmos_docs_target") != cosmos_target
            or read_state(vector, "cfr_cosmos_docs_target_verified") != cosmos_target
        ):
            cursor = vector.execute(
                "UPDATE cfr_documents SET cosmos_status = 'pending', cosmos_error = NULL, "
                "updated_at = ? WHERE active = 1",
                (utc_now(),),
            )
            write_state(vector, "cfr_cosmos_docs_target", cosmos_target)
            write_state(vector, "cfr_cosmos_docs_target_verified", cosmos_target)
            vector.commit()
            print(
                f"[cfr-cosmos] Target set to {cosmos_target}; reset local status for "
                f"{cursor.rowcount:,} CFR document(s). Only selected documents will upsert.",
                flush=True,
            )
        blob_target = config.AZURE_STORAGE_CONTAINER
        if read_state(vector, "cfr_blob_container_target") != blob_target:
            cursor = vector.execute(
                "UPDATE cfr_titles SET blob_status = 'pending', blob_error = NULL "
                "WHERE xml_sha256 IS NOT NULL"
            )
            write_state(vector, "cfr_blob_container_target", blob_target)
            vector.commit()
            print(
                f"[cfr-blob] Target set to container {blob_target}; queued "
                f"{cursor.rowcount:,} title(s) for blob availability checks.",
                flush=True,
            )
        if (
            read_state(vector, "cfr_xml_blob_schema_version")
            != BLOB_ARTIFACT_SCHEMA_VERSION
            or read_state(vector, "cfr_blob_group_uuid") != config.CFR_GROUP_UUID
        ):
            cursor = vector.execute(
                "UPDATE cfr_titles SET xml_blob_name = NULL, blob_status = 'pending', "
                "blob_error = NULL WHERE xml_sha256 IS NOT NULL"
            )
            vector.execute(
                "UPDATE cfr_title_blobs SET is_current = 0, updated_at = ? "
                "WHERE is_current = 1",
                (utc_now(),),
            )
            vector.execute(
                "UPDATE cfr_documents SET cosmos_status = 'pending', cosmos_error = NULL, "
                "updated_at = ? WHERE active = 1 AND EXISTS ("
                "SELECT 1 FROM cfr_chunks c WHERE c.document_key = cfr_documents.document_key "
                "AND c.is_current = 1 AND c.is_selected = 1)",
                (utc_now(),),
            )
            write_state(
                vector,
                "cfr_xml_blob_schema_version",
                BLOB_ARTIFACT_SCHEMA_VERSION,
            )
            write_state(vector, "cfr_blob_group_uuid", config.CFR_GROUP_UUID)
            vector.commit()
            print(
                "[cfr-blob] Switched to Part-level XML blobs; queued "
                f"{cursor.rowcount:,} title(s) for fragment generation.",
                flush=True,
            )
        if (
            read_state(vector, "cfr_cosmos_document_schema_version")
            != COSMOS_DOCUMENT_SCHEMA_VERSION
        ):
            cursor = vector.execute(
                "UPDATE cfr_documents SET cosmos_status = 'pending', cosmos_error = NULL "
                "WHERE active = 1 AND EXISTS (SELECT 1 FROM cfr_chunks c "
                "WHERE c.document_key = cfr_documents.document_key "
                "AND c.is_current = 1 AND c.is_selected = 1)"
            )
            write_state(
                vector,
                "cfr_cosmos_document_schema_version",
                COSMOS_DOCUMENT_SCHEMA_VERSION,
            )
            vector.commit()
            print(
                "[cfr-cosmos] Updated document schema; queued "
                f"{cursor.rowcount:,} selected source record(s) for replacement.",
                flush=True,
            )
        if read_state(vector, "cfr_payload_schema_version") != QDRANT_PAYLOAD_SCHEMA_VERSION:
            vector.execute(
                "UPDATE cfr_documents SET "
                "cosmos_status = CASE WHEN EXISTS (SELECT 1 FROM cfr_chunks c "
                "WHERE c.document_key = cfr_documents.document_key "
                "AND c.is_current = 1 AND c.is_selected = 1) "
                "THEN 'pending' ELSE cosmos_status END, "
                "qdrant_status = CASE WHEN EXISTS (SELECT 1 FROM cfr_chunks c "
                "WHERE c.document_key = cfr_documents.document_key "
                "AND c.is_current = 1 AND c.is_selected = 1) "
                "THEN 'pending' ELSE qdrant_status END WHERE active = 1"
            )
            write_state(
                vector,
                "cfr_payload_schema_version",
                QDRANT_PAYLOAD_SCHEMA_VERSION,
            )
            vector.commit()
        qdrant_vector_state = json.dumps(
            {
                "version": QDRANT_VECTOR_SCHEMA_VERSION,
                "dense_name": config.CFR_QDRANT_VECTOR_NAME or "collection-default",
                "sparse_name": config.CFR_QDRANT_SPARSE_VECTOR_NAME,
                "sparse_model": config.QDRANT_SPARSE_MODEL,
            },
            sort_keys=True,
        )
        if read_state(vector, "cfr_qdrant_vector_schema") != qdrant_vector_state:
            print(
                "[cfr-qdrant] Queuing selected chunks for sparse-vector refresh",
                flush=True,
            )
            cursor = vector.execute(
                "UPDATE cfr_chunks SET qdrant_status = 'pending', qdrant_error = NULL "
                "WHERE is_current = 1 AND is_selected = 1 "
                "AND embedding_status = 'succeeded'"
            )
            write_state(vector, "cfr_qdrant_vector_schema", qdrant_vector_state)
            vector.commit()
            print(
                "[cfr-qdrant] Sparse vector configuration changed; queued "
                f"{cursor.rowcount:,} chunk(s) for vector refresh.",
                flush=True,
            )
        heartbeat_state["stage"] = "checking and uploading CFR XML fragments"
        print("[cfr-blob] Checking and uploading CFR XML fragments", flush=True)
        b_ok, b_fail = _write_blob_files(source, vector)
        totals["blob_uploaded"], totals["blob_failed"] = b_ok, b_fail
        group_upload_ok = True
        try:
            heartbeat_state["stage"] = "updating CFR Title group metadata in Cosmos"
            print("[cfr-cosmos] Updating CFR Title group metadata", flush=True)
            _upload_group_metadata(source)
        except Exception as exc:
            group_upload_ok = False
            record_event(vector, "cosmos_group", config.CFR_GROUP_UUID, str(exc))
            totals["cosmos_failed"] += 1
            print(f"[cfr-cosmos] Group metadata failed: {exc}", file=sys.stderr)

        if group_upload_ok:
            heartbeat_state["stage"] = "upserting CFR source records to Cosmos"
            c_ok, c_fail = _upsert_pending_cosmos_documents(source, vector)
            totals["cosmos_upserted"] += c_ok
            totals["cosmos_failed"] += c_fail
            cp_ok, cp_fail = _prune_unselected_cosmos_documents(vector)
            totals["cosmos_pruned"], totals["cosmos_prune_failed"] = cp_ok, cp_fail
            pending_cosmos = vector.execute(
                "SELECT count(*) FROM cfr_documents d "
                "JOIN cfr_titles t ON t.title_number = d.title_number "
                "WHERE d.active = 1 AND EXISTS (SELECT 1 FROM cfr_chunks c "
                "WHERE c.document_key = d.document_key AND c.is_current = 1 "
                "AND c.is_selected = 1) AND (d.embed_status <> 'succeeded' "
                "OR d.cosmos_status <> 'succeeded' OR t.blob_status <> 'succeeded' "
                "OR EXISTS (SELECT 1 FROM cfr_chunks c WHERE c.document_key = d.document_key "
                "AND c.is_current = 1 AND c.is_selected = 1 "
                "AND c.embedding_status <> 'succeeded'))"
            ).fetchone()[0]
            if c_fail == 0 and cp_fail == 0 and pending_cosmos == 0:
                try:
                    _retire_legacy_cfr_group()
                except Exception as exc:
                    group_upload_ok = False
                    totals["cosmos_failed"] += 1
                    record_event(vector, "cosmos_group_retire", config.CFR_GROUP_UUID, str(exc))
                    print(
                        f"[cfr-cosmos] Could not retire the legacy shared group: {exc}",
                        file=sys.stderr,
                        flush=True,
                    )
            else:
                group_upload_ok = False
                print(
                    "[cfr-cosmos] Keeping the legacy shared group until all selected "
                    "Title documents are migrated successfully.",
                    flush=True,
                )
        else:
            print(
                "[cfr-cosmos] Skipping source-item migration because one or more "
                "Title group records failed.",
                flush=True,
            )
        heartbeat_state["stage"] = "uploading dense and sparse vectors to Qdrant"
        print("[cfr-qdrant] Uploading dense and sparse chunk vectors", flush=True)
        q_ok, q_fail = _upsert_pending_qdrant(vector)
        totals["qdrant_upserted"], totals["qdrant_failed"] = q_ok, q_fail
        qd_ok, qd_fail = _delete_qdrant_points(vector)
        totals["qdrant_deleted"], totals["qdrant_delete_failed"] = qd_ok, qd_fail
        cd_ok, cd_fail = _delete_inactive_cosmos_documents(vector)
        totals["cosmos_deleted"], totals["cosmos_delete_failed"] = cd_ok, cd_fail
        stale_ok, stale_fail = _remove_stale_blobs(vector)
        totals["blobs_deleted"], totals["blob_delete_failed"] = stale_ok, stale_fail
        if group_upload_ok:
            totals["changes_acknowledged"] = _acknowledge_complete_titles(source, vector)
    finally:
        stop_heartbeat.set()
        heartbeat_thread.join(timeout=1)
        if source is not None:
            source.close()
        if vector is not None:
            vector.close()
    print("[cfr-upload] " + "; ".join(f"{key}={value:,}" for key, value in totals.items()))
    return totals


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    try:
        result = run_uploads()
        failures = sum(
            value
            for key, value in result.items()
            if "failed" in key
        )
        raise SystemExit(1 if failures else 0)
    except Exception as exc:
        print(f"[cfr-upload] ERROR: {exc}", file=sys.stderr, flush=True)
        raise SystemExit(1)
