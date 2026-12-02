"""Create payload indexes needed by FAA Qdrant point filters."""

from __future__ import annotations

import os
import sys

from qdrant_client import QdrantClient, models

from src_uploader.upload_common_faa import required_env


KEYWORD_FIELDS = (
    "document_type",
    "metadata_group",
    "metadata_general[].display_name",
    "metadata_general[].values[].name",
    "metadata_general[].values[].sub.display_name",
    "metadata_general[].values[].sub.values[].name",
    "metadata_general[].values[].sub.values[].sub.display_name",
    "metadata_general[].values[].sub.values[].sub.values[].name",
    # Retained specific_filters array from the existing vector JSON payload.
    "specific_filters[].display_name",
    "specific_filters[].values",
    "specific_filters[].sub[].display_name",
    "specific_filters[].sub[].values",
    "specific_filters[].sub[].sub[].display_name",
    "specific_filters[].sub[].sub[].values",
)
INDEX_FIELDS = {
    "uuid": models.PayloadSchemaType.UUID,
    **{field: models.PayloadSchemaType.KEYWORD for field in KEYWORD_FIELDS},
}


def create_payload_indexes() -> None:
    collection = required_env("QDRANT_COLLECTION")
    timeout_text = required_env("QDRANT_TIMEOUT")
    try:
        timeout = float(timeout_text)
    except ValueError as exc:
        raise RuntimeError("QDRANT_TIMEOUT must be a number of seconds") from exc
    if timeout <= 0:
        raise RuntimeError("QDRANT_TIMEOUT must be greater than zero")

    client = QdrantClient(
        url=required_env("QDRANT_URL"),
        api_key=os.environ.get("QDRANT_API_KEY") or None,
        timeout=timeout,
    )
    try:
        if not client.collection_exists(collection):
            raise RuntimeError(f"Qdrant collection '{collection}' does not exist")
        existing_fields = client.get_collection(collection).payload_schema or {}
        for field, schema in INDEX_FIELDS.items():
            if field in existing_fields:
                print(f"Index already exists: {field}", flush=True)
                continue
            client.create_payload_index(
                collection_name=collection,
                field_name=field,
                field_schema=schema,
                wait=True,
            )
            print(f"Created index: {field}", flush=True)
    finally:
        client.close()


if __name__ == "__main__":
    try:
        create_payload_indexes()
    except Exception as exc:
        print(f"[qdrant-index] ERROR: {exc}", file=sys.stderr, flush=True)
        raise SystemExit(1)
