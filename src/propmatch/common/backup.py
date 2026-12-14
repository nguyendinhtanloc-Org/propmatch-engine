import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path

from propmatch.common.s3 import ensure_bucket_exists, get_object, list_objects, put_object

DEFAULT_BACKUP_DIR = "/app/backups/raw"
MANIFEST_NAME = "backup_manifest.json"


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def backup_raw_to_host(backup_dir: str = DEFAULT_BACKUP_DIR, prefix: str = "raw/") -> dict:
    """Đồng bộ toàn bộ object dưới prefix (mặc định raw/) từ MinIO ra thư mục host."""
    root = Path(backup_dir)
    root.mkdir(parents=True, exist_ok=True)

    keys = sorted(k for k in list_objects(prefix) if not k.endswith("/"))
    files_meta: dict[str, dict] = {}
    total_bytes = 0

    for key in keys:
        data = get_object(key)
        rel = key[len(prefix):] if key.startswith(prefix) else key
        dest = root / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(data)

        files_meta[key] = {"size_bytes": len(data), "sha256": _sha256(data)}
        total_bytes += len(data)

    manifest = {
        "backed_up_at": datetime.now(timezone.utc).isoformat(),
        "prefix": prefix,
        "file_count": len(files_meta),
        "total_bytes": total_bytes,
        "files": files_meta,
    }
    (root / MANIFEST_NAME).write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
    return manifest


def restore_raw_from_host(backup_dir: str = DEFAULT_BACKUP_DIR, prefix: str = "raw/") -> dict:
    """Khôi phục toàn bộ file từ thư mục backup host lên lại MinIO và xác minh SHA-256."""
    root = Path(backup_dir)
    manifest_path = root / MANIFEST_NAME
    if not manifest_path.exists():
        raise FileNotFoundError(f"Backup manifest not found: {manifest_path}")

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    ensure_bucket_exists()

    restored = 0
    for key, meta in manifest["files"].items():
        rel = key[len(prefix):] if key.startswith(prefix) else key
        src = root / rel
        data = src.read_bytes()
        actual_hash = _sha256(data)
        if actual_hash != meta["sha256"]:
            raise ValueError(f"Checksum mismatch for {key}: expected {meta['sha256']}, got {actual_hash}")
        put_object(key, data)
        restored += 1

    return {
        "restored_at": datetime.now(timezone.utc).isoformat(),
        "prefix": prefix,
        "restored_count": restored,
        "verified_checksums": True,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Backup / Restore MinIO Raw layer to host disk")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--backup", action="store_true")
    group.add_argument("--restore", action="store_true")
    parser.add_argument("--dir", default=DEFAULT_BACKUP_DIR)
    parser.add_argument("--prefix", default="raw/")
    args = parser.parse_args()

    out = backup_raw_to_host(args.dir, args.prefix) if args.backup else restore_raw_from_host(args.dir, args.prefix)
    print(json.dumps(out, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()