"""Chunk FAA text files, attach metadata, and create OpenAI embeddings.

Run from the project root with ``python -m src_uploader.chunk_embed_faa``.
Pass ``--rebuild`` to regenerate embeddings for every extracted file.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import uuid
from typing import Any, Callable

from openai import OpenAI

from src_uploader import config_faa
from src_uploader.faa_common import (
    PROJECT_ROOT,
    config_path,
    connect_db,
    log_file_progress,
    log_step,
    read_metadata_json,
    relative_to_root,
    utc_now,
    update_file_stage,
)
from src_uploader.metadata_filters_faa import filter_nodes


PAGE_HEADING = re.compile(r"^\s*===\s*Page\s+(\d+)\s*===\s*$", re.IGNORECASE)
EMBED_BATCH_SIZE = 64


class ChunkLimitExceeded(Exception):
    def __init__(self, count: int, limit: int) -> None:
        self.count = count
        self.limit = limit
        super().__init__(f"Chunk cap exceeded: {count} chunks is above the configured limit of {limit}")


def read_pages(txt_path: Path) -> list[tuple[int, str]]:
    lines = txt_path.read_text(encoding="utf-8", errors="replace").splitlines()
    if lines:
        lines = lines[1:]  # The first line is the source filename, not document text.
    pages: list[tuple[int, list[str]]] = []
    page_number: int | None = None
    page_lines: list[str] = []
    has_markers = False
    for line in lines:
        match = PAGE_HEADING.match(line)
        if match:
            has_markers = True
            if page_number is not None:
                pages.append((page_number, page_lines))
            page_number = int(match.group(1))
            page_lines = []
        else:
            page_lines.append(line)
    if page_number is not None:
        pages.append((page_number, page_lines))
    if has_markers:
        return [(number, "\n".join(body).strip()) for number, body in pages]
    return [(1, "\n".join(lines).strip())]


def make_chunks(pages: list[tuple[int, str]]) -> list[dict[str, Any]]:
    nonempty = [(number, text) for number, text in pages if text.strip()]
    if config_faa.CHUNK_BY == "Pages":
        return [
            {"text": text, "start_page": number, "end_page": number}
            for number, text in nonempty
        ]
    if config_faa.CHUNK_BY != "Chunks":
        raise ValueError('CHUNK_BY must be either "Chunks" or "Pages"')
    chunk_size = int(config_faa.CHUNK_SIZE)
    overlap = int(config_faa.OVERLAP_SIZE)
    if chunk_size < 1:
        raise ValueError("CHUNK_SIZE must be at least 1")
    if overlap < 0 or overlap >= chunk_size:
        raise ValueError("OVERLAP_SIZE must be non-negative and smaller than CHUNK_SIZE")

    combined_parts: list[str] = []
    ranges: list[tuple[int, int, int]] = []
    cursor = 0
    for page_index, (number, text) in enumerate(nonempty):
        if page_index:
            combined_parts.append("\n\n")
            cursor += 2
        start = cursor
        combined_parts.append(text)
        cursor += len(text)
        ranges.append((start, cursor, number))
    combined = "".join(combined_parts)
    if not combined.strip():
        return []

    chunks: list[dict[str, Any]] = []
    start = 0
    step = chunk_size - overlap
    while start < len(combined):
        end = min(start + chunk_size, len(combined))
        chunk_text = combined[start:end].strip()
        if chunk_text:
            touched = [number for page_start, page_end, number in ranges if start < page_end and end > page_start]
            if not touched:
                nearest = min(ranges, key=lambda item: abs(item[0] - start))[2]
                touched = [nearest]
            chunks.append(
                {
                    "text": chunk_text,
                    "start_page": touched[0],
                    "end_page": touched[-1],
                }
            )
        if end == len(combined):
            break
        start += step
    return chunks


def _metadata_for(
    document_type: str,
    document: dict[str, Any],
    metadata_root: dict[str, Any],
) -> dict[str, Any]:
    specific_root = metadata_root.get("metadata_specific", {})
    specific_items = (
        specific_root.get("include_vector_db", [])
        if isinstance(specific_root, dict)
        else []
    )
    specific = next(
        (
            item
            for item in specific_items
            if isinstance(item, dict) and item.get("name:", item.get("name")) == document_type
        ),
        None,
    )
    if specific is None:
        raise KeyError(f"No metadata_specific entry for document type {document_type}")

    specific_output = {key: value for key, value in specific.items() if key != "include_vector_db"}
    specific_defs = specific.get("include_vector_db", [])
    specific_output["filters"] = filter_nodes(
        specific_defs if isinstance(specific_defs, list) else [], document
    )

    general_items = metadata_root.get("metadata_general", [])
    general_item = next((item for item in general_items if isinstance(item, dict)), None)
    if general_item is None:
        return {"specific_filters": specific_output}
    general_output = {key: value for key, value in general_item.items() if key != "include_vector_db"}
    general_defs = general_item.get("include_vector_db", [])
    general_output["filters"] = filter_nodes(
        general_defs if isinstance(general_defs, list) else [], document, general=True
    )
    return {
        "specific_filters": specific_output,
        "general_filters": general_output,
    }


def _existing_uuid(vector_path: Path) -> str:
    if vector_path.is_file():
        try:
            candidate = json.loads(vector_path.read_text(encoding="utf-8")).get("uuid")
            if isinstance(candidate, str):
                return str(uuid.UUID(candidate))
        except (OSError, ValueError, json.JSONDecodeError, AttributeError):
            pass
    return str(uuid.uuid4())


def _refresh_existing_filters(
    vector_path: Path,
    document_type: str,
    document: dict[str, Any],
    metadata_root: dict[str, Any],
) -> bool:
    """Refresh metadata in a completed vector file without re-embedding chunks."""
    output = json.loads(vector_path.read_text(encoding="utf-8"))
    if not isinstance(output, dict) or not isinstance(output.get("chunks"), list):
        raise ValueError("Existing vector JSON is incomplete")
    if any(
        not isinstance(chunk, dict) or not isinstance(chunk.get("vector"), list)
        for chunk in output["chunks"]
    ):
        raise ValueError("Existing vector JSON contains a chunk without an embedding")
    metadata = _metadata_for(document_type, document, metadata_root)
    changed = any(output.get(key) != value for key, value in metadata.items())
    changed = changed or any(
        key in output and key not in metadata for key in ("specific_filters", "general_filters")
    )
    if not changed:
        return False
    output.pop("specific_filters", None)
    output.pop("general_filters", None)
    output.update(metadata)
    temp_path = vector_path.with_suffix(vector_path.suffix + ".tmp")
    temp_path.write_text(json.dumps(output, ensure_ascii=False, indent=2), encoding="utf-8")
    temp_path.replace(vector_path)
    return True


def _embed_chunks(
    client: OpenAI,
    model: str,
    chunks: list[dict[str, Any]],
    report: Callable[[str], None],
) -> None:
    batch_total = (len(chunks) + EMBED_BATCH_SIZE - 1) // EMBED_BATCH_SIZE
    if not batch_total:
        report("No nonempty chunks to embed")
        return
    for batch_number, offset in enumerate(range(0, len(chunks), EMBED_BATCH_SIZE), start=1):
        batch = chunks[offset:offset + EMBED_BATCH_SIZE]
        report(f"Embedding batch {batch_number}/{batch_total} ({len(batch)} chunk(s))")
        response = client.embeddings.create(model=model, input=[chunk["text"] for chunk in batch])
        for item in sorted(response.data, key=lambda record: record.index):
            batch[item.index]["vector"] = item.embedding


def _process_file(
    row: Any,
    client: OpenAI,
    model: str,
    metadata_root: dict[str, Any],
    report_step: Callable[[int, str], None],
    report_detail: Callable[[str], None],
) -> tuple[str, int]:
    report_step(1, "Validate extracted text path")
    txt_path = Path(row["txt_path"])
    if not txt_path.is_absolute():
        txt_path = PROJECT_ROOT / txt_path
    if not txt_path.is_file():
        raise FileNotFoundError(f"Extracted text file is missing: {txt_path}")
    txt_root = config_path("TXT_FOLDER")
    relative = txt_path.relative_to(txt_root)
    vector_path = (config_path("OUTPUT_VECTORS") / relative).with_suffix(".json")

    report_step(2, "Read page markers and create chunks")
    chunks = make_chunks(read_pages(txt_path))
    chunk_limit = int(config_faa.MAX_CHUNKS_PER_FILE)
    if chunk_limit < 1:
        raise ValueError("MAX_CHUNKS_PER_FILE must be at least 1")
    if len(chunks) > chunk_limit:
        raise ChunkLimitExceeded(len(chunks), chunk_limit)
    report_step(3, f"Chunk count {len(chunks)} is within the limit of {chunk_limit}")
    report_step(4, "Build specific and general metadata filters")
    metadata = _metadata_for(
        row["document_type"],
        read_metadata_json(row["metadata_json"]),
        metadata_root,
    )
    report_step(5, f"Embed {len(chunks)} chunk(s) with OpenAI")
    _embed_chunks(client, model, chunks, report_detail)
    for number, chunk in enumerate(chunks, start=1):
        chunk["chunk_number"] = number

    vector_path.parent.mkdir(parents=True, exist_ok=True)
    report_step(6, f"Write vector JSON to {relative_to_root(vector_path)}")
    output = {
        "original_filename": Path(row["source_path"]).name,
        "uuid": _existing_uuid(vector_path),
        **metadata,
        "chunks": chunks,
    }
    temp_path = vector_path.with_suffix(vector_path.suffix + ".tmp")
    temp_path.write_text(json.dumps(output, ensure_ascii=False, indent=2), encoding="utf-8")
    temp_path.replace(vector_path)
    return relative_to_root(vector_path), len(chunks)


def run_chunking(rebuild: bool = False) -> tuple[int, int]:
    api_key = os.environ.get("OPENAI_API_KEY")
    model = os.environ.get("OPENAI_EMBEDDING_MODEL")
    if not api_key:
        raise RuntimeError("OPENAI_API_KEY is missing from the environment/.env file")
    if not model:
        raise RuntimeError("OPENAI_EMBEDDING_MODEL is missing from the environment/.env file")
    client = OpenAI(api_key=api_key)
    metadata_path = Path(__file__).resolve().with_name("metadata.json")
    metadata_root = json.loads(metadata_path.read_text(encoding="utf-8"))

    connection = connect_db()
    succeeded = skipped = failed = 0
    try:
        all_rows = connection.execute(
            "SELECT * FROM files WHERE setup_status = 'succeeded' AND extract_status = 'succeeded' "
            "ORDER BY id"
        ).fetchall()
        rows = [
            row
            for row in all_rows
            if config_faa.DOCUMENT_TYPES.get(row["document_type"], False)
        ]
        total = len(rows)
        for file_number, row in enumerate(rows, start=1):
            log_file_progress("embed", file_number, total, row["source_path"])
            existing_vector = Path(row["vector_path"]) if row["vector_path"] else None
            if (
                not rebuild
                and row["embed_status"] == "succeeded"
                and existing_vector is not None
                and (existing_vector if existing_vector.is_absolute() else PROJECT_ROOT / existing_vector).is_file()
            ):
                existing_vector_path = (
                    existing_vector
                    if existing_vector.is_absolute()
                    else PROJECT_ROOT / existing_vector
                )
                try:
                    filters_changed = _refresh_existing_filters(
                        existing_vector_path,
                        row["document_type"],
                        read_metadata_json(row["metadata_json"]),
                        metadata_root,
                    )
                except Exception as exc:
                    print(
                        f"[embed]   Existing vector JSON needs rebuilding: {exc}",
                        flush=True,
                    )
                else:
                    if filters_changed:
                        connection.execute(
                            "UPDATE files SET qdrant_status = 'pending', qdrant_error = NULL, "
                            "qdrant_point_count = NULL, updated_at = ? WHERE id = ?",
                            (utc_now(), row["id"]),
                        )
                        connection.commit()
                        print(
                            "[embed]   Refreshed normalized filter metadata; retained existing embeddings",
                            flush=True,
                        )
                    else:
                        print("[embed]   Skipped: vector JSON is already complete", flush=True)
                    continue
            if (
                not rebuild
                and row["embed_status"] == "skipped"
                and row["chunk_limit_exceeded"]
                and int(row["chunk_count"] or 0) > int(config_faa.MAX_CHUNKS_PER_FILE)
            ):
                print(
                    f"[embed]   Skipped: {row['chunk_count']} chunks exceeds "
                    f"MAX_CHUNKS_PER_FILE={config_faa.MAX_CHUNKS_PER_FILE}",
                    flush=True,
                )
                skipped += 1
                continue
            update_file_stage(
                connection,
                row["id"],
                "embed_status",
                "embed_error",
                "pending",
                vector_path=None,
                chunk_count=None,
                chunk_limit_exceeded=0,
            )
            connection.commit()
            try:
                vector_path, chunk_count = _process_file(
                    row,
                    client,
                    model,
                    metadata_root,
                    report_step=lambda step, message: log_step("embed", step, 7, message),
                    report_detail=lambda message: print(f"[embed]      {message}", flush=True),
                )
                log_step("embed", 7, 7, "Record embedding status in SQLite")
                update_file_stage(
                    connection,
                    row["id"],
                    "embed_status",
                    "embed_error",
                    "succeeded",
                    vector_path=vector_path,
                    chunk_count=chunk_count,
                    chunk_limit_exceeded=0,
                )
                connection.execute(
                    "UPDATE files SET qdrant_status = 'pending', qdrant_error = NULL, "
                    "qdrant_point_count = NULL, updated_at = ? WHERE id = ?",
                    (utc_now(), row["id"]),
                )
                succeeded += 1
            except ChunkLimitExceeded as exc:
                log_step("embed", 3, 7, str(exc))
                update_file_stage(
                    connection,
                    row["id"],
                    "embed_status",
                    "embed_error",
                    "skipped",
                    str(exc),
                    chunk_count=exc.count,
                    chunk_limit_exceeded=1,
                )
                print(f"[embed] SKIP {row['source_path']}: {exc}", flush=True)
                skipped += 1
            except Exception as exc:
                update_file_stage(
                    connection,
                    row["id"],
                    "embed_status",
                    "embed_error",
                    "failed",
                    str(exc),
                    chunk_count=None,
                    chunk_limit_exceeded=0,
                )
                print(f"[embed] ERROR {row['source_path']}: {exc}")
                failed += 1
            connection.commit()
    finally:
        connection.close()
    print(f"[embed] Created vectors for {succeeded} files; skipped {skipped} over the chunk cap; failed {failed}.")
    return succeeded, failed


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rebuild", action="store_true", help="re-embed all extracted FAA files")
    args = parser.parse_args()
    run_chunking(rebuild=args.rebuild)
