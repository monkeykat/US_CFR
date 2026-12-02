"""Reset every FAA file's local Qdrant upload status to pending."""

from __future__ import annotations

import sys

from src_uploader.faa_common import DB_PATH, connect_db, utc_now


def reset_qdrant_upload_status() -> int:
    connection = connect_db()
    try:
        total = connection.execute("SELECT COUNT(*) FROM files").fetchone()[0]
        if total == 0:
            print("The FAA ingestion database has no file rows to reset.")
            return 0

        confirmation = "RESET QDRANT"
        print(
            f"This will reset Qdrant upload status for all {total:,} file row(s) "
            f"in {DB_PATH}. It will not delete or upload Qdrant points."
        )
        try:
            answer = input(f"To confirm, type '{confirmation}': ").strip()
        except EOFError:
            answer = ""
        if answer != confirmation:
            print("Canceled. No file statuses were changed.")
            return 0

        cursor = connection.execute(
            "UPDATE files SET qdrant_status = 'pending', qdrant_error = NULL, "
            "qdrant_point_count = NULL, updated_at = ?",
            (utc_now(),),
        )
        connection.commit()
        print(f"Reset Qdrant upload status for {cursor.rowcount:,} file row(s).")
        print("Next, run: python3 -m src_uploader.upload_qdrant_faa")
        return cursor.rowcount
    finally:
        connection.close()


if __name__ == "__main__":
    try:
        reset_qdrant_upload_status()
    except Exception as exc:
        print(f"[qdrant-reset] ERROR: {exc}", file=sys.stderr, flush=True)
        raise SystemExit(1)
