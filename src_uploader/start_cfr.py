"""Run the eCFR download, incremental vectorization, and remote upload pipeline."""

from __future__ import annotations

import argparse
import subprocess
import sys

from . import config
from .cfr_upload import run_uploads
from .cfr_vectorize import estimate_embedding_load, run_vectorization


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--skip-download",
        action="store_true",
        help="use the current downloads/ecfr.sqlite3 and downloaded title XML files",
    )
    parser.add_argument(
        "--build-database-only",
        action="store_true",
        help="apply existing downloaded files to the CFR SQLite database before upload",
    )
    parser.add_argument(
        "--estimate-only",
        action="store_true",
        help="count source records/chunks without calling OpenAI or remote services",
    )
    args = parser.parse_args()

    if args.estimate_only:
        estimate = estimate_embedding_load()
        print(
            f"[cfr] Estimate: {estimate['documents']:,} source records, "
            f"{estimate['chunks']:,} chunks, "
            f"{estimate['estimated_embedding_requests']:,} embedding requests, "
            f"{estimate['vector_bytes'] / (1024 ** 3):.2f} GiB raw float32 vectors."
        )
        return 0

    if not args.skip_download:
        command = [sys.executable, str(config.PROJECT_ROOT / "src" / "download_cfr.py")]
        if args.build_database_only:
            command.append("--build-database-only")
        print("[cfr] Downloading and applying the latest eCFR snapshot", flush=True)
        result = subprocess.run(command, cwd=config.PROJECT_ROOT, check=False)
        if result.returncode:
            print(f"[cfr] Downloader exited with status {result.returncode}", file=sys.stderr)
            return result.returncode

    try:
        print("\n[cfr] Vectorizing new and changed sections/appendices", flush=True)
        _, _, embedding_failures = run_vectorization()
        print("\n[cfr] Uploading XML, Cosmos metadata, and Qdrant vectors", flush=True)
        print("[cfr] Entering CFR upload stage", flush=True)
        results = run_uploads()
    except Exception as exc:
        print(f"[cfr] Pipeline failed: {exc}", file=sys.stderr, flush=True)
        return 1

    remote_failures = sum(value for key, value in results.items() if "failed" in key)
    if embedding_failures or remote_failures:
        print(
            f"[cfr] Finished with {embedding_failures:,} embedding and "
            f"{remote_failures:,} upload/delete failure(s). Rerun to retry pending work.",
            file=sys.stderr,
        )
        return 1
    print("\n[cfr] Download, vectorization, and upload completed successfully.", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
