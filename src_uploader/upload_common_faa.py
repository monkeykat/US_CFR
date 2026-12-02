"""Small shared helpers for the FAA database and blob upload stages."""

from __future__ import annotations

import os
import uuid
from pathlib import Path
from typing import Any

from src_uploader.faa_common import PROJECT_ROOT


def required_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(f"{name} is missing from the environment/.env file")
    return value


def cosmos_document_item_id(group_uuid: str, source_path: str) -> str:
    """Return the stable Cosmos id used for this individual source file."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"FAA:{group_uuid}:{source_path}"))


def cosmos_container(container_env: str, kind: str) -> tuple[Any, Any, list[str]]:
    """Connect to a configured existing Cosmos container and return its PK paths."""
    from azure.cosmos import CosmosClient, exceptions

    endpoint = required_env("COSMOS_ENDPOINT")
    key = required_env("COSMOS_KEY")
    database_name = required_env("COSMOS_DATABASE")
    container_name = required_env(container_env)
    client = CosmosClient(endpoint, credential=key)
    database = client.get_database_client(database_name)
    try:
        database.read()
    except exceptions.CosmosResourceNotFoundError as exc:
        client.close()
        raise RuntimeError(f"Cosmos DB database '{database_name}' does not exist") from exc
    container = database.get_container_client(container_name)
    try:
        properties = container.read()
    except exceptions.CosmosResourceNotFoundError as exc:
        client.close()
        raise RuntimeError(
            f"Cosmos DB {kind} container '{container_name}' does not exist "
            f"in database '{database_name}'"
        ) from exc
    paths = properties.get("partitionKey", {}).get("paths", [])
    return client, container, paths


def _set_nested(item: dict[str, Any], path: str, value: Any) -> None:
    parts = [part for part in path.strip("/").split("/") if part]
    if not parts:
        return
    current = item
    for part in parts[:-1]:
        child = current.get(part)
        if child is None:
            child = {}
            current[part] = child
        if not isinstance(child, dict):
            raise RuntimeError(f"Cosmos partition-key path '{path}' conflicts with item data")
        current = child
    current.setdefault(parts[-1], value)


def apply_partition_key_defaults(
    item: dict[str, Any], paths: list[str], *, fallback: Any
) -> dict[str, Any]:
    """Fill partition-key paths that are not already represented on an item."""
    for path in paths:
        leaf = path.strip("/").split("/")[-1]
        value = item.get(leaf, fallback)
        _set_nested(item, path, value)
    return item


def local_path(value: str) -> Path:
    path = Path(value)
    return path if path.is_absolute() else PROJECT_ROOT / path
