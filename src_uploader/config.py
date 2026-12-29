"""Configuration for the CFR vectorization and upload pipeline."""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv


PACKAGE_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = PACKAGE_DIR.parent
load_dotenv(PROJECT_ROOT / ".env")
DOWNLOADS_DIR = PROJECT_ROOT / "downloads"


def _project_path(environment_name: str, default: Path) -> Path:
    value = os.environ.get(environment_name, "").strip()
    if not value:
        return default
    path = Path(value).expanduser()
    return path if path.is_absolute() else PROJECT_ROOT / path


CFR_DATABASE = _project_path("CFR_DATABASE", DOWNLOADS_DIR / "ecfr.sqlite3")
VECTOR_DATABASE = _project_path(
    "CFR_VECTOR_DATABASE", DOWNLOADS_DIR / "ecfr_vectors.sqlite3"
)

# Runtime credentials are loaded from the project-root .env. Keep that file out
# of source control; example.env documents the required variable names.

OPENAI_API_KEY = os.environ.get("OPENAI_API_KEY", "").strip()
EMBEDDING_MODEL = (
    os.environ.get("OPENAI_EMBEDDING_MODEL", "text-embedding-3-small").strip()
    or "text-embedding-3-small"
)
EMBEDDING_BATCH_SIZE = int(os.environ.get("EMBEDDING_BATCH_SIZE", "64"))
_default_dimensions = 3072 if EMBEDDING_MODEL == "text-embedding-3-large" else 1536
EMBEDDING_DIMENSIONS = int(
    os.environ.get("OPENAI_EMBEDDING_DIMENSIONS", str(_default_dimensions))
)
CHUNK_SIZE = int(os.environ.get("CFR_CHUNK_SIZE", "2000"))
CHUNK_OVERLAP = int(os.environ.get("CFR_CHUNK_OVERLAP", "250"))
MAX_CHUNKS = int(os.environ.get("CFR_MAX_CHUNKS", "0"))
CHUNKER_VERSION = "cfr-paragraph-aware-v1"

QDRANT_URL = os.environ.get("QDRANT_URL", "").strip()
QDRANT_API_KEY = os.environ.get("QDRANT_API_KEY", "").strip() or None
CFR_QDRANT_COLLECTION = os.environ.get("QDRANT_COLLECTION", "").strip()
CFR_QDRANT_VECTOR_NAME = os.environ.get("CFR_QDRANT_VECTOR_NAME", "").strip() or "CFR-dense"
QDRANT_SPARSE_VECTOR_NAME = (
    os.environ.get("QDRANT_SPARSE_VECTOR_NAME", "").strip() or "CFR-sparse"
)
CFR_QDRANT_SPARSE_VECTOR_NAME = (
    os.environ.get("CFR_QDRANT_SPARSE_VECTOR_NAME", "").strip()
    or QDRANT_SPARSE_VECTOR_NAME
)
QDRANT_SPARSE_MODEL = (
    os.environ.get("QDRANT_SPARSE_MODEL", "Qdrant/bm25").strip() or "Qdrant/bm25"
)
QDRANT_TIMEOUT = float(os.environ.get("QDRANT_TIMEOUT", "").strip() or "120")
QDRANT_BATCH_SIZE = int(os.environ.get("QDRANT_BATCH_SIZE", "64"))

AZURE_STORAGE_CONNECTION_STRING = os.environ.get(
    "AZURE_STORAGE_CONNECTION_STRING", ""
).strip()
AZURE_STORAGE_CONTAINER = os.environ.get("AZURE_STORAGE_CONTAINER", "").strip()
AZURE_BLOB_MAX_BLOCK_SIZE = int(
    os.environ.get("AZURE_BLOB_MAX_BLOCK_SIZE", str(1 * 1024 * 1024))
)
AZURE_BLOB_MAX_SINGLE_PUT_SIZE = int(
    os.environ.get("AZURE_BLOB_MAX_SINGLE_PUT_SIZE", str(1 * 1024 * 1024))
)
AZURE_BLOB_RETRY_COUNT = int(os.environ.get("AZURE_BLOB_RETRY_COUNT", "8"))
AZURE_BLOB_CONNECTION_TIMEOUT = float(
    os.environ.get("AZURE_BLOB_CONNECTION_TIMEOUT", "30")
)
AZURE_BLOB_READ_TIMEOUT = float(os.environ.get("AZURE_BLOB_READ_TIMEOUT", "300"))
CFR_GROUP_UUID = os.environ.get("GROUP_UUID", "").strip()
CFR_DOCUMENT_GROUP_NAME = (
    os.environ.get(
        "CFR_DOCUMENT_GROUP_NAME", "United States Code of Federal Regulations"
    ).strip()
    or "United States Code of Federal Regulations"
)

COSMOS_ENDPOINT = os.environ.get("COSMOS_ENDPOINT", "").strip()
COSMOS_KEY = os.environ.get("COSMOS_KEY", "").strip()
COSMOS_DATABASE = os.environ.get("COSMOS_DATABASE", "").strip() or "document-db"
CFR_COSMOS_DATABASE = os.environ.get(
    "CFR_COSMOS_DATABASE", "document-db"
).strip() or "document-db"
COSMOS_GROUPS_CONTAINER = os.environ.get(
    "COSMOS_GROUPS_CONTAINER", "document-groups"
).strip() or "document-groups"
COSMOS_DOCS_CONTAINER = os.environ.get(
    "COSMOS_DOCS_CONTAINER", "document-docs"
).strip() or "document-docs"
CFR_COSMOS_DOCS_CONTAINER = os.environ.get(
    "CFR_COSMOS_DOCS_CONTAINER", "document-docs"
).strip() or "document-docs"

MAX_COSMOS_ITEM_BYTES = 1_800_000
