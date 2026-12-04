from datetime import datetime, timezone
import json
from typing import Any

from propmatch.common.s3 import ensure_bucket_exists, put_object


def make_dlq_entry(source: str, raw_payload: Any, error: str, tb: str = "") -> dict:
    return {
        "ts": datetime.now(timezone.utc).isoformat(),
        "source": source,
        "error": error,
        "traceback": tb,
        "raw_payload": raw_payload,
    }


def write_dead_letters(
    source: str,
    entries: list[dict],
    run_date: str | None = None,
) -> str | None:
    """Ghi danh sách bản ghi lỗi dạng JSONL lên MinIO s3://propmatch/dead_letter/."""
    if not entries:
        return None
    date_str = run_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    key = f"dead_letter/{source}/{date_str}.jsonl"
    body = "\n".join(json.dumps(e, ensure_ascii=False, default=str) for e in entries) + "\n"
    ensure_bucket_exists()
    put_object(key, body)
    return key