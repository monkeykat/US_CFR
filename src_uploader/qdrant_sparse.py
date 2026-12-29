"""Shared FastEmbed BM25 and Qdrant sparse-vector helpers."""

from __future__ import annotations

from typing import Any


def create_sparse_encoder(model_name: str) -> Any:
    from fastembed import SparseTextEmbedding

    return SparseTextEmbedding(model_name=model_name)


def encode_sparse_vectors(encoder: Any, texts: list[str]) -> list[Any | None]:
    from qdrant_client import models

    embeddings = list(encoder.embed(texts))
    if len(embeddings) != len(texts):
        raise RuntimeError(
            f"Sparse encoder returned {len(embeddings)} vectors for {len(texts)} texts"
        )
    vectors: list[Any | None] = []
    for embedding in embeddings:
        indices = [int(index) for index in embedding.indices]
        values = [float(value) for value in embedding.values]
        if not indices:
            vectors.append(None)
            continue
        vectors.append(models.SparseVector(indices=indices, values=values))
    return vectors


def ensure_sparse_vector(
    client: Any,
    collection: str,
    sparse_vector_name: str,
) -> None:
    """Add the configured BM25 vector to the existing collection when needed."""
    from qdrant_client import models

    info = client.get_collection(collection)
    dense_vectors = info.config.params.vectors
    dense_names = set(dense_vectors) if isinstance(dense_vectors, dict) else {""}
    if sparse_vector_name in dense_names:
        raise RuntimeError(
            f"Sparse vector name '{sparse_vector_name}' conflicts with a dense vector"
        )

    sparse_vectors = info.config.params.sparse_vectors or {}
    existing = sparse_vectors.get(sparse_vector_name)
    if (
        existing is not None
        and getattr(existing, "modifier", None) == models.Modifier.IDF
    ):
        return

    client.update_collection(
        collection_name=collection,
        sparse_vectors_config={
            sparse_vector_name: models.SparseVectorParams(modifier=models.Modifier.IDF)
        },
    )
