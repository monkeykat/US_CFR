"""Run the FAA preprocessing, embedding, and upload stages in order.

Run from any directory with ``python -m src_uploader.start_faa`` while the project
root is on Python's import path.
"""

from __future__ import annotations

import argparse
import subprocess
import sys

from src_uploader.faa_common import PROJECT_ROOT


STAGES = (
    ("FAA setup", "src_uploader.setup_faa", False, False),
    ("FAA text extraction", "src_uploader.extract_text_faa", True, False),
    ("FAA chunking and embedding", "src_uploader.chunk_embed_faa", True, False),
    ("FAA Cosmos group filters", "src_uploader.cosmos_group_filters_faa", False, False),
    ("FAA Qdrant vectors", "src_uploader.upload_qdrant_faa", False, True),
    ("FAA original files to Blob", "src_uploader.upload_blob_faa", False, True),
    ("FAA Cosmos documents", "src_uploader.upload_cosmos_faa", False, True),
)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--rebuild",
        action="store_true",
        help="re-extract and re-embed extracted FAA files, then force all uploads",
    )
    args = parser.parse_args()

    failures: list[tuple[str, int]] = []
    for label, module, supports_rebuild, supports_force in STAGES:
        command = [sys.executable, "-m", module]
        if args.rebuild and supports_rebuild:
            command.append("--rebuild")
        if args.rebuild and supports_force:
            command.append("--force")
        print(f"\n[start] {label}", flush=True)
        result = subprocess.run(command, cwd=PROJECT_ROOT, check=False)
        if result.returncode:
            print(f"[start] {label} finished with exit code {result.returncode}")
            failures.append((label, result.returncode))
    if failures:
        print("\n[start] FAA pipeline finished with failed stage(s):")
        for label, exit_code in failures:
            print(f"[start]   {label}: exit code {exit_code}")
        return 1
    print("\n[start] FAA preprocessing, embedding, and upload stages finished.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
