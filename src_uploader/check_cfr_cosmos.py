"""Read-only check for one CFR document in the configured Cosmos target."""

from __future__ import annotations

import sqlite3
import sys
from urllib.parse import urlparse

from . import config
from .cfr_common import cfr_title_group_id


def main() -> int:
    from azure.cosmos import CosmosClient

    if not config.CFR_GROUP_UUID:
        print("GROUP_UUID is missing from runtime configuration.", file=sys.stderr)
        return 1
    vector_path = config.VECTOR_DATABASE.resolve()
    if not vector_path.is_file():
        print(f"CFR vector database not found: {vector_path}", file=sys.stderr)
        return 1

    vector = sqlite3.connect(f"file:{vector_path}?mode=ro", uri=True)
    try:
        row = vector.execute(
            "SELECT d.cosmos_id, d.title_number FROM cfr_documents d "
            "WHERE d.active = 1 AND EXISTS (SELECT 1 FROM cfr_chunks c "
            "WHERE c.document_key = d.document_key "
            "AND c.is_current = 1 AND c.is_selected = 1) "
            "ORDER BY d.title_number, d.document_key LIMIT 1"
        ).fetchone()
    finally:
        vector.close()

    if row is None:
        print("No active document has a selected CFR chunk in the local ledger.")
        return 1
    item_id = row[0]
    group_id = cfr_title_group_id(config.CFR_GROUP_UUID, row[1])

    endpoint = config.COSMOS_ENDPOINT.strip()
    if not endpoint or not config.COSMOS_KEY.strip():
        print("COSMOS_ENDPOINT or COSMOS_KEY is missing from runtime configuration.", file=sys.stderr)
        return 1

    host = urlparse(endpoint).hostname or "(unparseable endpoint)"
    target = f"{config.CFR_COSMOS_DATABASE}/{config.CFR_COSMOS_DOCS_CONTAINER}"
    print(f"Checking {target} on Cosmos endpoint {host}")
    print(f"CFR item id: {item_id}")

    client = CosmosClient(endpoint, credential=config.COSMOS_KEY)
    try:
        container = client.get_database_client(
            config.CFR_COSMOS_DATABASE
        ).get_container_client(config.CFR_COSMOS_DOCS_CONTAINER)
        container.read()
        results = container.query_items(
            query="SELECT c.id, c.groupID, c.documentType, c.fullName, "
            "c.documentName, c.xmlHierarchy, c.fullNameXmlHierarchy FROM c "
            "WHERE c.id = @id AND c.groupID = @group_id",
            parameters=[
                {"name": "@id", "value": item_id},
                {"name": "@group_id", "value": group_id},
            ],
            enable_cross_partition_query=True,
        )
        item = next(iter(results), None)
        if item is None:
            print("Item was not found in that database/container for the CFR group.")
            return 2
        print(
            "Found item: "
            f"documentType={item.get('documentType')}, "
            f"fullName={item.get('fullName')}, "
            f"documentName={item.get('documentName')}, "
            f"xmlHierarchy={item.get('xmlHierarchy')}, "
            f"fullNameXmlHierarchy={item.get('fullNameXmlHierarchy')}"
        )
        return 0
    finally:
        client.close()


if __name__ == "__main__":
    raise SystemExit(main())
