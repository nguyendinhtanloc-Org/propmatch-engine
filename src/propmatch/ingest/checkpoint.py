from datetime import datetime, timezone
import hashlib
import json

from botocore.exceptions import ClientError

from propmatch.common.s3 import ensure_bucket_exists, get_json, put_atomic


def checkpoint_key(source: str) -> str:
    return f"raw/_checkpoints/{source}_checkpoint.json"


def save_checkpoint(source: str, last_page: int, seen_ids: set[str]) -> str:
    """Ghi atomic checkpoint lên MinIO kèm SHA-256 đối chiếu."""
    ids_sorted = sorted(seen_ids)
    payload = {
        "source": source,
        "last_page": last_page,
        "seen_ids": ids_sorted,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    raw_bytes = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
    payload["sha256"] = hashlib.sha256(raw_bytes).hexdigest()

    key = checkpoint_key(source)
    ensure_bucket_exists()
    put_atomic(key, json.dumps(payload, ensure_ascii=False, indent=2))
    return key


def load_checkpoint(source: str) -> tuple[int, set[str]]:
    """Đọc checkpoint gần nhất; trả về (-1, set()) nếu chưa có."""
    try:
        data = get_json(checkpoint_key(source))
        return int(data.get("last_page", -1)), set(data.get("seen_ids", []))
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code")
        if code in ("NoSuchKey", "404"):
            return -1, set()
        raise