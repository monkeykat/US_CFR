"""Delete every point from the configured Qdrant collection after confirmation."""

from __future__ import annotations

import os
import sys

from qdrant_client import QdrantClient, models

from src_uploader.upload_common_faa import required_env


def delete_all_points() -> int:
    url = required_env("QDRANT_URL")
    collection = required_env("QDRANT_COLLECTION")
    timeout_text = required_env("QDRANT_TIMEOUT")
    try:
        timeout = float(timeout_text)
    except ValueError as exc:
        raise RuntimeError("QDRANT_TIMEOUT must be a number of seconds") from exc
    if timeout <= 0:
        raise RuntimeError("QDRANT_TIMEOUT must be greater than zero")

    client = QdrantClient(
        url=url,
        api_key=os.environ.get("QDRANT_API_KEY") or None,
        timeout=timeout,
    )
    try:
        if not client.collection_exists(collection):
            raise RuntimeError(f"Qdrant collection '{collection}' does not exist")

        count = client.count(collection_name=collection, exact=True).count
        if count == 0:
            print(f"Qdrant collection '{collection}' already has no points.")
            return 0

        confirmation = f"DELETE {collection}"
        print(
            f"This will permanently delete all {count:,} point(s) from the "
            f"Qdrant collection '{collection}'."
        )
        try:
            answer = input(f"To confirm, type '{confirmation}': ").strip()
        except EOFError:
            answer = ""
        if answer != confirmation:
            print("Canceled. No Qdrant points were deleted.")
            return 0

        client.delete(
            collection_name=collection,
            points_selector=models.FilterSelector(filter=models.Filter()),
            wait=True,
        )
        remaining = client.count(collection_name=collection, exact=True).count
        if remaining:
            raise RuntimeError(
                f"Qdrant acknowledged deletion, but {remaining:,} point(s) remain "
                f"in '{collection}'"
            )
        print(f"Deleted all {count:,} point(s) from Qdrant collection '{collection}'.")
        return count
    finally:
        client.close()


if __name__ == "__main__":
    try:
        delete_all_points()
    except Exception as exc:
        print(f"[qdrant-delete] ERROR: {exc}", file=sys.stderr, flush=True)
        raise SystemExit(1)
