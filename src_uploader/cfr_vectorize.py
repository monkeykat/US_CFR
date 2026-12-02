"""Create and track CFR section/appendix chunks and dense embeddings."""

from __future__ import annotations

import argparse
import array
from bisect import bisect_right
import json
import sqlite3
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

from openai import OpenAI

from . import config
from .cfr_common import (
    chunk_id,
    cosmos_document_id,
    cfr_title_group_id,
    open_source_database,
    open_vector_database,
    qdrant_point_id,
    read_state,
    record_event,
    sha256_file,
    sha256_json,
    sha256_text,
    utc_now,
    write_state,
)


TEXT_TYPES = {"section", "appendix"}


def _title_blob_name(title_number: int, xml_hash: str) -> str:
    group_id = cfr_title_group_id(config.CFR_GROUP_UUID, title_number)
    return f"{group_id}/title-{title_number}-{xml_hash}.xml"


def _embedding_config_hash() -> str:
    return sha256_json(
        {
            "model": config.EMBEDDING_MODEL,
            "dimensions": config.EMBEDDING_DIMENSIONS,
            "chunk_size": config.CHUNK_SIZE,
            "chunk_overlap": config.CHUNK_OVERLAP,
            "chunker_version": config.CHUNKER_VERSION,
        }
    )


def _normalise_xml_path(base_path: str | None, relative_path: str) -> str | None:
    if not base_path:
        return None
    if relative_path in ("", "."):
        return base_path
    return base_path + (relative_path[1:] if relative_path.startswith(".") else relative_path)


def _get_changed_titles(source: sqlite3.Connection, vector: sqlite3.Connection) -> set[int]:
    titles = {
        int(row[0])
        for row in source.execute(
            "SELECT number FROM titles WHERE reserved = 0 ORDER BY number"
        )
    }
    changed = {
        int(row[0])
        for row in source.execute(
            "SELECT DISTINCT title_number FROM sync_changes WHERE upload_status = 'pending'"
        )
    }
    if read_state(vector, "initial_scan_completed") != "true":
        return titles | changed
    source_titles = {
        int(row[0]): sha256_json(json.loads(row[1]))
        for row in source.execute("SELECT number, raw_json FROM titles")
    }
    source_xml_hashes = dict(
        source.execute(
            "SELECT source_key, sha256 FROM source_hashes "
            "WHERE source_key GLOB 'title-*.xml'"
        )
    )
    for title_number, digest in source_titles.items():
        prior = vector.execute(
            "SELECT metadata_hash, xml_sha256, xml_blob_name FROM cfr_titles "
            "WHERE title_number = ?",
            (title_number,),
        ).fetchone()
        if prior is None or prior[0] != digest:
            changed.add(title_number)
        downloaded_xml_hash = source_xml_hashes.get(f"title-{title_number}.xml")
        if downloaded_xml_hash and (prior is None or prior[1] != downloaded_xml_hash):
            changed.add(title_number)
        if prior is not None and prior[1] and prior[2] != _title_blob_name(
            title_number, prior[1]
        ):
            changed.add(title_number)

    agencies = source.execute(
        "SELECT payload_json FROM api_payloads WHERE endpoint = 'admin/agencies.json'"
    ).fetchone()
    agency_hash = sha256_json(json.loads(agencies[0])) if agencies else ""
    if read_state(vector, "agency_payload_sha256") != agency_hash:
        changed.update(titles)

    embedding_config_hash = _embedding_config_hash()
    if read_state(vector, "embedding_config_sha256") != embedding_config_hash:
        changed.update(titles)
    return changed


def _title_rows(source: sqlite3.Connection, title_number: int) -> tuple[dict[int, dict[str, Any]], dict[int, list[dict[str, Any]]]]:
    all_rows = [
        dict(row)
        for row in source.execute(
            "SELECT d.*, t.name AS title_name FROM documents AS d "
            "LEFT JOIN titles AS t ON t.number = d.title_number "
            "WHERE d.title_number = ? ORDER BY d.id",
            (title_number,),
        )
    ]
    by_id = {row["id"]: row for row in all_rows}
    agencies: dict[int, list[dict[str, Any]]] = defaultdict(list)
    agency_references: dict[int, list[dict[str, Any]]] = defaultdict(list)
    seen_agencies: dict[int, set[str]] = defaultdict(set)
    for row in source.execute(
        "SELECT da.document_id, a.slug, a.name, r.raw_json FROM document_agencies AS da "
        "JOIN agencies AS a ON a.slug = da.agency_slug "
        "JOIN agency_cfr_references AS r ON r.id = da.reference_id "
        "WHERE da.document_id IN (SELECT id FROM documents WHERE title_number = ?) "
        "ORDER BY a.name, a.slug",
        (title_number,),
    ):
        if row[1] not in seen_agencies[row[0]]:
            agencies[row[0]].append({"slug": row[1], "name": row[2]})
            seen_agencies[row[0]].add(row[1])
        reference = json.loads(row[3])
        reference["agency_slug"] = row[1]
        agency_references[row[0]].append(reference)
    title_raw = source.execute(
        "SELECT raw_json FROM titles WHERE number = ?", (title_number,)
    ).fetchone()
    title_metadata = json.loads(title_raw[0]) if title_raw else {}
    for document in all_rows:
        if document["type"].casefold() not in TEXT_TYPES or not (document["body"] or "").strip():
            continue
        document["agencies"] = agencies.get(document["id"], [])
        document["agency_references"] = agency_references.get(document["id"], [])
        document["title_metadata"] = title_metadata
        ancestors = []
        parent_id = document["parent_id"]
        seen: set[int] = set()
        while parent_id is not None and parent_id in by_id and parent_id not in seen:
            seen.add(parent_id)
            parent = by_id[parent_id]
            ancestors.append(
                {
                    "type": parent["type"],
                    "identifier": parent["identifier"],
                    "label": parent["label"],
                }
            )
            parent_id = parent["parent_id"]
        document["ancestors"] = list(reversed(ancestors))
        node = source.execute(
            "SELECT xml_path FROM xml_nodes WHERE document_id = ? "
            "ORDER BY source_order LIMIT 1",
            (document["id"],),
        ).fetchone()
        document["xml_path"] = node[0] if node else None
        locations = []
        for location in source.execute(
            "SELECT relative_xml_path, xml_tag, body_start, body_end "
            "FROM xml_text_locations WHERE document_id = ? "
            "AND body_start IS NOT NULL AND body_end IS NOT NULL "
            "ORDER BY source_order",
            (document["id"],),
        ):
            absolute_path = _normalise_xml_path(document["xml_path"], location[0])
            if absolute_path:
                locations.append(
                    {
                        "xml_path": absolute_path,
                        "xml_tag": location[1],
                        "body_start": int(location[2]),
                        "body_end": int(location[3]),
                    }
                )
        document["xml_locations"] = locations
    return by_id, agencies


def _document_metadata(document: dict[str, Any]) -> dict[str, Any]:
    path = json.loads(document["path_json"] or "{}")
    return {
        "title_number": int(document["title_number"]),
        "title_name": document.get("title_name") or "",
        "document_type": document["type"].casefold(),
        "identifier": document.get("identifier") or "",
        "label": document.get("label") or "",
        "hierarchy": {
            "title": path.get("title") or str(document["title_number"]),
            "subtitle": path.get("subtitle"),
            "chapter": path.get("chapter"),
            "subchapter": path.get("subchapter"),
            "part": path.get("part"),
            "subpart": path.get("subpart"),
            "section": path.get("section"),
            "appendix": path.get("appendix"),
        },
        "ancestors": document.get("ancestors", []),
        "agencies": document.get("agencies", []),
        "agency_references": document.get("agency_references", []),
        "title_metadata": document.get("title_metadata", {}),
        "raw_structure": json.loads(document.get("raw_json") or "{}"),
        "issue_date": document.get("issue_date"),
        "amendment_date": document.get("amendment_date"),
        "last_modified_on": document.get("last_modified_on"),
        "source_date": document.get("source_date"),
        "xml_path": document.get("xml_path"),
    }


def _embedding_context(metadata: dict[str, Any]) -> str:
    hierarchy = metadata["hierarchy"]
    labels = [
        f"Title {hierarchy['title']}: {metadata['title_name']}".strip(),
    ]
    for ancestor in metadata["ancestors"]:
        kind = str(ancestor.get("type") or "").replace("_", " ").title()
        if kind.casefold() == "title":
            continue
        identifier = ancestor.get("identifier")
        label = ancestor.get("label")
        if kind and (identifier or label):
            prefix = f"{kind} {identifier}" if identifier else kind
            labels.append(prefix + (f": {label}" if label else ""))
    kind = "Appendix" if metadata["document_type"] == "appendix" else "Section"
    labels.append(f"{kind} {metadata['identifier']}: {metadata['label']}".strip())
    agency_names = sorted({item["name"] for item in metadata["agencies"] if item.get("name")})
    if agency_names:
        labels.append("Agencies: " + ", ".join(agency_names))
    return "\n".join(labels)


def _chunk_ranges(body: str, locations: list[dict[str, Any]]) -> list[tuple[int, int]]:
    size = config.CHUNK_SIZE
    overlap = config.CHUNK_OVERLAP
    if size < 1 or overlap < 0 or overlap >= size:
        raise ValueError("CFR chunk size must be positive and overlap smaller than chunk size")
    if not body.strip():
        return []
    location_ends = sorted(
        {
            int(location["body_end"])
            for location in locations
            if 0 < int(location["body_end"]) <= len(body)
        }
    )
    ranges = []
    start = 0
    while start < len(body):
        limit = min(start + size, len(body))
        end = limit
        if limit < len(body):
            lower = start + max(1, int(size * 0.65))
            first = bisect_right(location_ends, lower - 1)
            after_last = bisect_right(location_ends, limit)
            if after_last > first:
                end = location_ends[after_last - 1]
            else:
                whitespace = body.rfind(" ", lower, limit)
                if whitespace > start:
                    end = whitespace
        left = start
        right = end
        while left < right and body[left].isspace():
            left += 1
        while right > left and body[right - 1].isspace():
            right -= 1
        if left < right:
            ranges.append((left, right))
        if end >= len(body):
            break
        next_start = max(start + 1, end - overlap)
        while next_start < end and body[next_start].isspace():
            next_start += 1
        start = next_start
    return ranges


def _locations_for_range(
    locations: list[dict[str, Any]], start: int, end: int, fallback: str | None
) -> list[dict[str, Any]]:
    matches = [
        {"xml_path": location["xml_path"], "xml_tag": location["xml_tag"]}
        for location in locations
        if start < location["body_end"] and end > location["body_start"]
    ]
    unique = []
    seen = set()
    for item in matches:
        key = (item["xml_path"], item["xml_tag"])
        if key not in seen:
            unique.append(item)
            seen.add(key)
    if not unique and fallback:
        unique.append({"xml_path": fallback, "xml_tag": "DIV"})
    return unique


def _store_document(
    source_document: dict[str, Any],
    snapshot_date: str,
    vector: sqlite3.Connection,
    force_rechunk: bool = False,
) -> tuple[bool, bool]:
    document_key = source_document["document_key"]
    body = source_document["body"] or ""
    metadata = _document_metadata(source_document)
    body_hash = sha256_text(body)
    metadata_hash = sha256_json(metadata)
    context = _embedding_context(metadata)
    previous = vector.execute(
        "SELECT * FROM cfr_documents WHERE document_key = ?", (document_key,)
    ).fetchone()
    group_uuid = config.CFR_GROUP_UUID
    cosmos_id = cosmos_document_id(group_uuid, document_key)
    metadata_changed = (
        previous is None
        or previous["metadata_sha256"] != metadata_hash
        or not previous["active"]
    )
    body_changed = previous is None or previous["body_sha256"] != body_hash
    old_qdrant_status = previous["qdrant_status"] if previous else "pending"
    old_cosmos_status = previous["cosmos_status"] if previous else "pending"
    was_selected = bool(
        previous
        and vector.execute(
            "SELECT 1 FROM cfr_chunks WHERE document_key = ? "
            "AND is_current = 1 AND is_selected = 1 LIMIT 1",
            (document_key,),
        ).fetchone()
    )
    vector.execute(
        """INSERT INTO cfr_documents
           (document_key, source_id, title_number, document_type, identifier, label,
            source_snapshot_date, body_sha256, metadata_sha256,
            embedding_context_sha256, cosmos_id, metadata_json, xml_path, active,
            embed_status, cosmos_status, qdrant_status, updated_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 'pending', ?, ?, ?)
           ON CONFLICT(document_key) DO UPDATE SET
             source_id = excluded.source_id,
             title_number = excluded.title_number,
             document_type = excluded.document_type,
             identifier = excluded.identifier,
             label = excluded.label,
             source_snapshot_date = excluded.source_snapshot_date,
             body_sha256 = excluded.body_sha256,
             metadata_sha256 = excluded.metadata_sha256,
             embedding_context_sha256 = excluded.embedding_context_sha256,
             cosmos_id = excluded.cosmos_id,
             metadata_json = excluded.metadata_json,
             xml_path = excluded.xml_path,
             active = 1,
             cosmos_status = excluded.cosmos_status,
             qdrant_status = excluded.qdrant_status,
             updated_at = excluded.updated_at""",
        (
            document_key,
            source_document["id"],
            source_document["title_number"],
            source_document["type"].casefold(),
            source_document["identifier"],
            source_document["label"],
            snapshot_date,
            body_hash,
            metadata_hash,
            sha256_text(context),
            cosmos_id,
            json.dumps(metadata, ensure_ascii=False, separators=(",", ":")),
            metadata.get("xml_path"),
            "pending"
            if was_selected and (metadata_changed or body_changed or force_rechunk)
            else old_cosmos_status,
            "pending" if was_selected and metadata_changed else old_qdrant_status,
            utc_now(),
        ),
    )

    vector.execute(
        "UPDATE cfr_chunks SET is_current = 0 WHERE document_key = ?", (document_key,)
    )
    ranges = _chunk_ranges(body, source_document.get("xml_locations", []))
    prior_chunks = {
        row["chunk_number"]: row
        for row in vector.execute(
            "SELECT * FROM cfr_chunks WHERE document_key = ?", (document_key,)
        )
    }
    chunks_need_embedding = False
    for number, (start, end) in enumerate(ranges, start=1):
        text_value = body[start:end]
        embedding_input = f"{context}\n\n{text_value}"
        embedding_hash = sha256_text(embedding_input)
        old_chunk = prior_chunks.get(number)
        reusable = bool(
            old_chunk
            and old_chunk["embedding_input_sha256"] == embedding_hash
            and old_chunk["embedding_model"] == config.EMBEDDING_MODEL
            and old_chunk["vector_dimensions"] == config.EMBEDDING_DIMENSIONS
            and old_chunk["vector"] is not None
        )
        vector_blob = old_chunk["vector"] if reusable else None
        embed_status = "succeeded" if reusable else "pending"
        qdrant_status = (
            "pending"
            if metadata_changed or not reusable or not old_chunk
            else old_chunk["qdrant_status"]
        )
        chunk_locations = _locations_for_range(
            source_document.get("xml_locations", []),
            start,
            end,
            metadata.get("xml_path"),
        )
        cid = chunk_id(document_key, number)
        point_id = qdrant_point_id(document_key, number)
        vector.execute(
            """INSERT INTO cfr_chunks
               (chunk_id, document_key, chunk_number, is_current, text,
                body_start, body_end, xml_locations_json,
                text_sha256, embedding_input_sha256, vector, vector_dimensions,
                embedding_model, embedding_status, qdrant_status,
                qdrant_point_id, embedding_error, updated_at)
               VALUES (?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?)
               ON CONFLICT(document_key, chunk_number) DO UPDATE SET
                 chunk_id = excluded.chunk_id,
                 is_current = 1,
                 text = excluded.text,
                 body_start = excluded.body_start,
                 body_end = excluded.body_end,
                 xml_locations_json = excluded.xml_locations_json,
                 text_sha256 = excluded.text_sha256,
                 embedding_input_sha256 = excluded.embedding_input_sha256,
                 vector = excluded.vector,
                 vector_dimensions = CASE WHEN excluded.vector IS NULL THEN NULL ELSE cfr_chunks.vector_dimensions END,
                 embedding_model = CASE WHEN excluded.vector IS NULL THEN NULL ELSE cfr_chunks.embedding_model END,
                 embedding_status = excluded.embedding_status,
                 qdrant_status = excluded.qdrant_status,
                 qdrant_point_id = excluded.qdrant_point_id,
                 embedding_error = NULL,
                 updated_at = excluded.updated_at""",
            (
                cid,
                document_key,
                number,
                text_value,
                start,
                end,
                json.dumps(chunk_locations, ensure_ascii=False, separators=(",", ":")),
                sha256_text(text_value),
                embedding_hash,
                vector_blob,
                old_chunk["vector_dimensions"] if reusable else None,
                old_chunk["embedding_model"] if reusable else None,
                embed_status,
                qdrant_status,
                point_id,
                utc_now(),
            ),
        )
        chunks_need_embedding = chunks_need_embedding or not reusable
    embed_status = "pending" if chunks_need_embedding else "succeeded"
    vector.execute(
        "UPDATE cfr_documents SET embed_status = ?, embed_error = NULL, updated_at = ? "
        "WHERE document_key = ?",
        (embed_status, utc_now(), document_key),
    )
    if metadata_changed or body_changed or chunks_need_embedding:
        vector.execute(
            "UPDATE cfr_documents SET qdrant_status = 'pending' WHERE document_key = ?",
            (document_key,),
        )
    return metadata_changed or body_changed or chunks_need_embedding, metadata_changed


def _prepare_title(
    source: sqlite3.Connection,
    vector: sqlite3.Connection,
    title_number: int,
    snapshot_date: str,
    force_rechunk: bool = False,
) -> tuple[int, int, set[str]]:
    title_row = source.execute(
        "SELECT name, raw_json, reserved FROM titles WHERE number = ?", (title_number,)
    ).fetchone()
    prior_title = vector.execute(
        "SELECT * FROM cfr_titles WHERE title_number = ?", (title_number,)
    ).fetchone()
    if title_row is None or bool(title_row[2]):
        old_keys = {
            row[0]
            for row in vector.execute(
                "SELECT document_key FROM cfr_documents WHERE title_number = ? AND active = 1",
                (title_number,),
            )
        }
        vector.execute(
            "UPDATE cfr_documents SET active = 0, cosmos_status = 'pending', "
            "qdrant_status = 'pending', updated_at = ? WHERE title_number = ? AND active = 1",
            (utc_now(), title_number),
        )
        vector.execute(
            "UPDATE cfr_titles SET xml_blob_name = NULL, blob_status = 'succeeded', "
            "blob_error = NULL, updated_at = ? WHERE title_number = ?",
            (utc_now(), title_number),
        )
        vector.execute(
            "UPDATE cfr_title_blobs SET is_current = 0, updated_at = ? WHERE title_number = ?",
            (utc_now(), title_number),
        )
        return 0, len(old_keys), old_keys

    xml_path = config.DOWNLOADS_DIR / f"title-{title_number}.xml"
    if not xml_path.is_file():
        raise FileNotFoundError(f"Downloaded XML missing for Title {title_number}: {xml_path}")
    xml_hash = sha256_file(xml_path)
    blob_name = _title_blob_name(title_number, xml_hash)
    title_hash = sha256_json(json.loads(title_row[1]))
    previous_xml_hash = prior_title["xml_sha256"] if prior_title else None
    previous_title_hash = prior_title["metadata_hash"] if prior_title else None
    previous_blob_name = prior_title["xml_blob_name"] if prior_title else None
    xml_changed = previous_xml_hash != xml_hash
    blob_path_changed = previous_blob_name != blob_name
    metadata_changed = previous_title_hash != title_hash

    prior_blob = vector.execute(
        "SELECT blob_name FROM cfr_title_blobs WHERE title_number = ? "
        "AND xml_sha256 = ?",
        (title_number, xml_hash),
    ).fetchone()
    if prior_blob and prior_blob[0] != blob_name:
        vector.execute(
            "INSERT OR IGNORE INTO cfr_stale_blob_names "
            "(title_number, blob_name, updated_at) VALUES (?, ?, ?)",
            (title_number, prior_blob[0], utc_now()),
        )
    if (
        previous_xml_hash == xml_hash
        and previous_blob_name
        and previous_blob_name != blob_name
    ):
        vector.execute(
            "INSERT OR IGNORE INTO cfr_stale_blob_names "
            "(title_number, blob_name, updated_at) VALUES (?, ?, ?)",
            (title_number, previous_blob_name, utc_now()),
        )

    vector.execute(
        """INSERT INTO cfr_titles(title_number, title_name, metadata_hash, xml_sha256,
                                  xml_blob_name, blob_status, blob_error, updated_at)
           VALUES (?, ?, ?, ?, NULL, 'pending', NULL, ?)
           ON CONFLICT(title_number) DO UPDATE SET
             title_name = excluded.title_name,
             metadata_hash = excluded.metadata_hash,
             xml_sha256 = excluded.xml_sha256,
             xml_blob_name = CASE
                WHEN ? THEN NULL
                ELSE cfr_titles.xml_blob_name END,
             blob_status = CASE
                WHEN ?
                  OR cfr_titles.blob_status <> 'succeeded'
                THEN 'pending' ELSE cfr_titles.blob_status END,
             blob_error = CASE
                WHEN ? THEN NULL
                ELSE cfr_titles.blob_error END,
             updated_at = excluded.updated_at""",
        (
            title_number,
            title_row[0],
            title_hash,
            xml_hash,
            utc_now(),
            int(xml_changed or blob_path_changed),
            int(xml_changed or blob_path_changed),
            int(xml_changed or blob_path_changed),
        ),
    )
    vector.execute(
        "UPDATE cfr_title_blobs SET is_current = 0, updated_at = ? "
        "WHERE title_number = ? AND xml_sha256 <> ?",
        (utc_now(), title_number, xml_hash),
    )
    vector.execute(
        """INSERT INTO cfr_title_blobs
           (title_number, xml_sha256, blob_name, status, is_current, updated_at)
           VALUES (?, ?, ?, 'pending', 1, ?)
           ON CONFLICT(title_number, xml_sha256) DO UPDATE SET
             status = CASE WHEN cfr_title_blobs.blob_name IS NOT excluded.blob_name
                           THEN 'pending' ELSE cfr_title_blobs.status END,
             error = CASE WHEN cfr_title_blobs.blob_name IS NOT excluded.blob_name
                          THEN NULL ELSE cfr_title_blobs.error END,
             blob_name = excluded.blob_name,
             is_current = 1,
             updated_at = excluded.updated_at""",
        (title_number, xml_hash, blob_name, utc_now()),
    )
    if blob_path_changed:
        vector.execute(
            "UPDATE cfr_documents SET cosmos_status = 'pending', cosmos_error = NULL, "
            "updated_at = ? WHERE title_number = ? AND active = 1 AND EXISTS ("
            "SELECT 1 FROM cfr_chunks c WHERE c.document_key = cfr_documents.document_key "
            "AND c.is_current = 1 AND c.is_selected = 1)",
            (utc_now(), title_number),
        )

    by_id, _ = _title_rows(source, title_number)
    current_documents = {
        row["document_key"]: row
        for row in by_id.values()
        if row["type"].casefold() in TEXT_TYPES and (row["body"] or "").strip()
    }
    old_keys = {
        row[0]
        for row in vector.execute(
            "SELECT document_key FROM cfr_documents WHERE title_number = ? AND active = 1",
            (title_number,),
        )
    }
    removed_keys = old_keys - set(current_documents)
    if removed_keys:
        vector.executemany(
            "UPDATE cfr_documents SET active = 0, cosmos_status = 'pending', "
            "qdrant_status = 'pending', updated_at = ? WHERE document_key = ?",
            [(utc_now(), key) for key in removed_keys],
        )
    updated = 0
    metadata_updates = 0
    for key, document in current_documents.items():
        previous = vector.execute(
            "SELECT body_sha256, metadata_sha256, active FROM cfr_documents WHERE document_key = ?",
            (key,),
        ).fetchone()
        body_hash = sha256_text(document["body"] or "")
        metadata_hash = sha256_json(_document_metadata(document))
        if (
            previous is None
            or previous[0] != body_hash
            or previous[1] != metadata_hash
            or not previous[2]
            or xml_changed
            or metadata_changed
            or force_rechunk
        ):
            changed, changed_metadata = _store_document(
                document,
                snapshot_date,
                vector,
                force_rechunk=force_rechunk,
            )
            if xml_changed:
                vector.execute(
                    "UPDATE cfr_documents SET cosmos_status = 'pending' "
                    "WHERE document_key = ?",
                    (key,),
                )
            updated += int(changed or xml_changed or metadata_changed)
            metadata_updates += int(changed_metadata or xml_changed or metadata_changed)
        elif previous[2] == 0:
            vector.execute(
                "UPDATE cfr_documents SET active = 1 WHERE document_key = ?", (key,)
            )
    vector.commit()
    return updated, metadata_updates, removed_keys


def _embed_pending(vector: sqlite3.Connection) -> tuple[int, int]:
    if not config.OPENAI_API_KEY:
        raise RuntimeError("OPENAI_API_KEY is missing from the project-root .env file")
    if config.EMBEDDING_BATCH_SIZE < 1:
        raise ValueError("EMBEDDING_BATCH_SIZE must be positive")
    client = OpenAI(api_key=config.OPENAI_API_KEY)
    embedded = failed = 0
    try:
        while True:
            rows = vector.execute(
                "SELECT c.chunk_id, c.text, d.metadata_json FROM cfr_chunks c "
                "JOIN cfr_documents d ON d.document_key = c.document_key "
                "WHERE c.is_current = 1 AND d.active = 1 "
                "AND c.is_selected = 1 "
                "AND c.embedding_status IN ('pending', 'failed') "
                "ORDER BY c.document_key, c.chunk_number LIMIT ?",
                (config.EMBEDDING_BATCH_SIZE,),
            ).fetchall()
            if not rows:
                break
            embedding_inputs = [
                f"{_embedding_context(json.loads(row['metadata_json']))}\n\n{row['text']}"
                for row in rows
            ]
            try:
                request_options = {}
                if config.EMBEDDING_MODEL.startswith("text-embedding-3"):
                    request_options["dimensions"] = config.EMBEDDING_DIMENSIONS
                response = client.embeddings.create(
                    model=config.EMBEDDING_MODEL,
                    input=embedding_inputs,
                    **request_options,
                )
                vectors = sorted(response.data, key=lambda item: item.index)
                if len(vectors) != len(rows):
                    raise RuntimeError("OpenAI returned a different number of embeddings than requested")
                for row, result in zip(rows, vectors):
                    if len(result.embedding) != config.EMBEDDING_DIMENSIONS:
                        raise RuntimeError(
                            f"Embedding returned {len(result.embedding)} dimensions; "
                            f"configured for {config.EMBEDDING_DIMENSIONS}"
                        )
                    values = array.array("f", result.embedding)
                    if sys.byteorder != "little":
                        values.byteswap()
                    vector.execute(
                        "UPDATE cfr_chunks SET vector = ?, vector_dimensions = ?, "
                        "embedding_model = ?, embedding_status = 'succeeded', "
                        "embedding_error = NULL, qdrant_error = NULL, "
                        "qdrant_status = 'pending', updated_at = ? "
                        "WHERE chunk_id = ?",
                        (
                            values.tobytes(),
                            len(result.embedding),
                            config.EMBEDDING_MODEL,
                            utc_now(),
                            row["chunk_id"],
                        ),
                    )
                vector.commit()
                embedded += len(rows)
                print(f"[cfr-embed] Embedded {embedded:,} chunk(s)", flush=True)
            except Exception as exc:
                for row in rows:
                    vector.execute(
                        "UPDATE cfr_chunks SET embedding_status = 'failed', "
                        "embedding_error = ?, updated_at = ? WHERE chunk_id = ?",
                        (str(exc), utc_now(), row["chunk_id"]),
                    )
                vector.commit()
                record_event(vector, "embedding", rows[0]["chunk_id"], str(exc))
                failed += len(rows)
                print(f"[cfr-embed] Batch failed: {exc}", file=sys.stderr, flush=True)
                break
    finally:
        client.close()

    vector.execute(
        "UPDATE cfr_documents SET embed_status = CASE WHEN EXISTS ("
        "SELECT 1 FROM cfr_chunks c WHERE c.document_key = cfr_documents.document_key "
        "AND c.is_current = 1 AND c.is_selected = 1 "
        "AND c.embedding_status <> 'succeeded') "
        "THEN 'pending' ELSE 'succeeded' END, updated_at = ? WHERE active = 1",
        (utc_now(),),
    )
    vector.commit()
    return embedded, failed


def _apply_chunk_limit(vector: sqlite3.Connection) -> int:
    """Select a stable prefix of current chunks and refresh affected stage states."""
    if config.MAX_CHUNKS < 0:
        raise ValueError("CFR_MAX_CHUNKS must be zero (unlimited) or a positive integer")

    if config.MAX_CHUNKS == 0:
        changed_documents = [
            row[0]
            for row in vector.execute(
                "SELECT DISTINCT c.document_key FROM cfr_chunks c "
                "JOIN cfr_documents d ON d.document_key = c.document_key "
                "WHERE c.is_current = 1 AND d.active = 1 AND c.is_selected = 0"
            )
        ]
        vector.execute(
            "UPDATE cfr_chunks SET is_selected = 1 WHERE is_current = 1 "
            "AND document_key IN (SELECT document_key FROM cfr_documents WHERE active = 1)"
        )
        vector.execute(
            "UPDATE cfr_chunks SET is_selected = 0 WHERE is_current = 1 "
            "AND document_key IN (SELECT document_key FROM cfr_documents WHERE active = 0)"
        )
    else:
        vector.execute(
            "CREATE TEMP TABLE IF NOT EXISTS cfr_selected_chunks "
            "(chunk_id TEXT PRIMARY KEY)"
        )
        vector.execute("DELETE FROM cfr_selected_chunks")
        vector.execute(
            "INSERT INTO cfr_selected_chunks(chunk_id) "
            "SELECT c.chunk_id FROM cfr_chunks c "
            "JOIN cfr_documents d ON d.document_key = c.document_key "
            "WHERE c.is_current = 1 AND d.active = 1 "
            "ORDER BY d.title_number, d.document_key, c.chunk_number LIMIT ?",
            (config.MAX_CHUNKS,),
        )
        changed_documents = [
            row[0]
            for row in vector.execute(
                "SELECT DISTINCT c.document_key FROM cfr_chunks c "
                "WHERE c.is_current = 1 AND ("
                "(c.is_selected = 1 AND NOT EXISTS ("
                "SELECT 1 FROM cfr_selected_chunks s WHERE s.chunk_id = c.chunk_id)) "
                "OR (c.is_selected = 0 AND EXISTS ("
                "SELECT 1 FROM cfr_selected_chunks s WHERE s.chunk_id = c.chunk_id)))"
            )
        ]
        vector.execute(
            "UPDATE cfr_chunks SET qdrant_status = 'failed' "
            "WHERE is_current = 1 AND is_selected = 1 AND NOT EXISTS ("
            "SELECT 1 FROM cfr_selected_chunks s WHERE s.chunk_id = cfr_chunks.chunk_id)"
        )
        vector.execute(
            "UPDATE cfr_chunks SET is_selected = CASE WHEN EXISTS ("
            "SELECT 1 FROM cfr_selected_chunks s WHERE s.chunk_id = cfr_chunks.chunk_id) "
            "THEN 1 ELSE 0 END WHERE is_current = 1"
        )
    if changed_documents:
        vector.executemany(
            "UPDATE cfr_documents SET embed_status = CASE WHEN EXISTS ("
            "SELECT 1 FROM cfr_chunks c WHERE c.document_key = cfr_documents.document_key "
            "AND c.is_current = 1 AND c.is_selected = 1 "
            "AND c.embedding_status <> 'succeeded') THEN 'pending' ELSE 'succeeded' END, "
            "cosmos_status = CASE WHEN EXISTS (SELECT 1 FROM cfr_chunks c "
            "WHERE c.document_key = cfr_documents.document_key "
            "AND c.is_current = 1 AND c.is_selected = 1) THEN 'pending' "
            "ELSE cosmos_status END, "
            "qdrant_status = CASE WHEN EXISTS (SELECT 1 FROM cfr_chunks c "
            "WHERE c.document_key = cfr_documents.document_key "
            "AND c.is_current = 1 AND c.is_selected = 1) THEN 'pending' "
            "ELSE qdrant_status END, "
            "embed_error = NULL, cosmos_error = NULL, qdrant_error = NULL, updated_at = ? "
            "WHERE document_key = ?",
            [(utc_now(), document_key) for document_key in changed_documents],
        )
    vector.commit()
    return len(changed_documents)


def estimate_embedding_load() -> dict[str, int]:
    source = open_source_database()
    documents = chunks = characters = 0
    vector_bytes = 0
    try:
        cursor = source.execute(
            "SELECT d.id, d.body, l.relative_xml_path, l.xml_tag, l.body_start, l.body_end, "
            "n.xml_path FROM documents d LEFT JOIN xml_text_locations l "
            "ON l.document_id = d.id LEFT JOIN xml_nodes n ON n.document_id = d.id "
            "AND n.type IN ('SECTION', 'APPENDIX') "
            "WHERE lower(d.type) IN ('section', 'appendix') AND length(trim(d.body)) > 0 "
            "ORDER BY d.id, l.source_order"
        )
        current_id = None
        body = ""
        locations: list[dict[str, Any]] = []
        for row in cursor:
            # A grouped SQL cursor would duplicate the body; the small in-memory
            # accumulator counts one source unit at a time instead.
            document_id = row[0]
            if document_id != current_id and current_id is not None:
                documents += 1
                characters += len(body)
                chunks += len(_chunk_ranges(body, locations))
                current_id = document_id
                body = row[1]
                locations = []
            elif current_id is None:
                current_id = document_id
                body = row[1]
            if row[4] is not None and row[5] is not None:
                locations.append(
                    {"body_start": row[4], "body_end": row[5], "xml_tag": row[3]}
                )
        if current_id is not None:
            documents += 1
            characters += len(body)
            chunks += len(_chunk_ranges(body, locations))
        if config.MAX_CHUNKS < 0:
            raise ValueError("CFR_MAX_CHUNKS must be zero or a positive integer")
        if config.MAX_CHUNKS:
            chunks = min(chunks, config.MAX_CHUNKS)
        vector_bytes = chunks * config.EMBEDDING_DIMENSIONS * 4
        return {
            "documents": documents,
            "chunks": chunks,
            "source_characters": characters,
            "vector_bytes": vector_bytes,
            "estimated_embedding_requests": (chunks + config.EMBEDDING_BATCH_SIZE - 1)
            // config.EMBEDDING_BATCH_SIZE,
        }
    finally:
        source.close()


def run_vectorization() -> tuple[int, int, int]:
    if config.MAX_CHUNKS < 0:
        raise ValueError("CFR_MAX_CHUNKS must be zero (unlimited) or a positive integer")
    if not config.CFR_GROUP_UUID:
        raise RuntimeError("GROUP_UUID is missing from the project-root .env file")
    if not config.OPENAI_API_KEY:
        raise RuntimeError("OPENAI_API_KEY is missing from the project-root .env file")
    source = open_source_database()
    vector = open_vector_database()
    try:
        snapshot_row = source.execute(
            "SELECT value FROM metadata WHERE key = 'snapshot_date'"
        ).fetchone()
        if not snapshot_row:
            raise RuntimeError("CFR database has no snapshot_date metadata")
        snapshot_date = snapshot_row[0]
        embedding_config_changed = (
            read_state(vector, "embedding_config_sha256") != _embedding_config_hash()
        )
        changed_titles = _get_changed_titles(source, vector)
        print(
            f"[cfr-prepare] Snapshot {snapshot_date}; preparing {len(changed_titles)} "
            f"title(s); CFR_MAX_CHUNKS={config.MAX_CHUNKS} "
            "(0 means unlimited)",
            flush=True,
        )
        updated_docs = metadata_docs = removed_docs = 0
        for index, title_number in enumerate(sorted(changed_titles), start=1):
            print(
                f"[cfr-prepare] Title {title_number} ({index}/{len(changed_titles)})",
                flush=True,
            )
            updated, metadata_updates, removed = _prepare_title(
                source,
                vector,
                title_number,
                snapshot_date,
                force_rechunk=embedding_config_changed,
            )
            updated_docs += updated
            metadata_docs += metadata_updates
            removed_docs += len(removed)

        agencies = source.execute(
            "SELECT payload_json FROM api_payloads "
            "WHERE endpoint = 'admin/agencies.json'"
        ).fetchone()
        write_state(
            vector,
            "agency_payload_sha256",
            sha256_json(json.loads(agencies[0])) if agencies else "",
        )
        write_state(vector, "embedding_config_sha256", _embedding_config_hash())
        selection_changes = _apply_chunk_limit(vector)
        selected_chunks = vector.execute(
            "SELECT count(*) FROM cfr_chunks WHERE is_current = 1 AND is_selected = 1"
        ).fetchone()[0]
        print(
            f"[cfr-embed] Selected {selected_chunks:,} chunk(s); sending at most "
            "that many to OpenAI.",
            flush=True,
        )
        write_state(vector, "initial_scan_completed", "true")
        vector.commit()

        embedded, failed = _embed_pending(vector)
        print(
            f"[cfr-embed] Updated {updated_docs:,} source record(s), refreshed "
            f"{metadata_docs:,} metadata record(s), found {removed_docs:,} removal(s); "
            f"selected chunks changed for {selection_changes:,} record(s), "
            f"{selected_chunks:,} chunk(s) selected, embedded {embedded:,}, "
            f"failed {failed:,}.",
            flush=True,
        )
        return updated_docs, embedded, failed
    finally:
        source.close()
        vector.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--estimate-only",
        action="store_true",
        help="count text-bearing source records/chunks without embedding or uploading",
    )
    args = parser.parse_args()
    try:
        if args.estimate_only:
            estimate = estimate_embedding_load()
            print(
                "[cfr-embed] Estimate: "
                f"{estimate['documents']:,} source records, "
                f"{estimate['chunks']:,} chunks, "
                f"{estimate['source_characters']:,} source characters, "
                f"{estimate['estimated_embedding_requests']:,} embedding requests, "
                f"{estimate['vector_bytes'] / (1024 ** 3):.2f} GiB raw float32 vectors."
            )
            raise SystemExit(0)
        _, _, failures = run_vectorization()
        raise SystemExit(1 if failures else 0)
    except Exception as exc:
        print(f"[cfr-embed] ERROR: {exc}", file=sys.stderr, flush=True)
        raise SystemExit(1)
