"""Delete Cosmos container items individually after confirmation."""

from __future__ import annotations

import json
import sys
from typing import Any

from src_uploader.upload_common_faa import cosmos_container, required_env


def _partition_value(item: dict[str, Any], path: str) -> Any:
    current: Any = item
    for part in (piece for piece in path.strip("/").split("/") if piece):
        if not isinstance(current, dict) or part not in current:
            raise RuntimeError(
                f"Item {item.get('id', '<missing id>')} has no value for partition key '{path}'. "
                "No items have been deleted."
            )
        current = current[part]
    return current


def delete_all_documents() -> int:
    database_name = required_env("COSMOS_DATABASE")
    container_name = required_env("COSMOS_DOCS_CONTAINER")
    client, container, partition_paths = cosmos_container(
        "COSMOS_DOCS_CONTAINER", "documents"
    )
    try:
        if not partition_paths:
            raise RuntimeError(
                f"Cosmos container '{container_name}' did not report a partition key path"
            )

        items_to_delete: list[tuple[str, Any]] = []
        partitions: set[str] = set()
        items = container.query_items(
            query="SELECT * FROM c",
            enable_cross_partition_query=True,
        )
        for item in items:
            if not isinstance(item, dict):
                raise RuntimeError("Cosmos returned an item that is not an object")
            item_id = item.get("id")
            if not isinstance(item_id, str) or not item_id:
                raise RuntimeError(
                    "Cosmos returned an item without a string id; no items have been deleted."
                )
            values = [_partition_value(item, path) for path in partition_paths]
            partition_key: Any = values[0] if len(values) == 1 else values
            partitions.add(json.dumps(partition_key, ensure_ascii=False, sort_keys=True))
            items_to_delete.append((item_id, partition_key))

        item_count = len(items_to_delete)
        if item_count == 0:
            print(f"Cosmos container '{container_name}' already has no items.")
            return 0

        confirmation = f"DELETE ALL DOCUMENTS {container_name}"
        print(
            f"This will permanently delete all {item_count:,} item(s) from "
            f"Cosmos database '{database_name}', container '{container_name}', "
            f"across {len(partitions):,} logical partition(s), one item at a time."
        )
        try:
            answer = input(f"To confirm, type '{confirmation}': ").strip()
        except EOFError:
            answer = ""
        if answer != confirmation:
            print("Canceled. No Cosmos document items were deleted.")
            return 0

        deleted = 0
        for index, (item_id, partition_key) in enumerate(items_to_delete, start=1):
            print(f"[cosmos-delete] Deleting item {index}/{item_count}: {item_id}", flush=True)
            try:
                container.delete_item(item=item_id, partition_key=partition_key)
            except Exception as exc:
                raise RuntimeError(
                    f"Deleted {deleted} of {item_count} item(s); deletion failed for "
                    f"item id '{item_id}': {exc}"
                ) from exc
            deleted += 1

        print(
            f"Deleted all {deleted:,} item(s) from Cosmos container '{container_name}'."
        )
        return deleted
    finally:
        client.close()


if __name__ == "__main__":
    try:
        delete_all_documents()
    except Exception as exc:
        print(f"[cosmos-delete] ERROR: {exc}", file=sys.stderr, flush=True)
        raise SystemExit(1)
