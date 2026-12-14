from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import uuid

from propmatch.common.backup import backup_raw_to_host, restore_raw_from_host
from propmatch.common.s3 import ensure_bucket_exists, get_object, get_s3_client, list_objects, put_object
from propmatch.common.config import get_settings
from propmatch.ingest.queue import consume_to_raw, publish_listings


def test_raw_backup_and_disaster_recovery_restore(tmp_path):
    """Backup raw prefix -> xóa trắng trên MinIO -> restore -> khớp 100% SHA-256."""
    ensure_bucket_exists()
    s = get_settings()
    prefix = f"_test_dr_{uuid.uuid4().hex[:8]}/"
    samples = {
        f"{prefix}source=chotot/dt=2026-12-14/batch_a.jsonl": b'{"id": 1, "title": "Can ho Q7"}\n',
        f"{prefix}source=mogi/dt=2026-12-14/batch_b.jsonl": b'{"id": 2, "title": "Nha pho BT"}\n',
    }
    for k, v in samples.items():
        put_object(k, v)

    # 1. Backup ra thư mục host tạm
    manifest = backup_raw_to_host(backup_dir=str(tmp_path), prefix=prefix)
    assert manifest["file_count"] == 2

    # 2. Mô phỏng thảm họa: xóa sạch toàn bộ object dưới prefix trên MinIO
    client = get_s3_client()
    for k in list_objects(prefix):
        client.delete_object(Bucket=s.s3_bucket, Key=k)
    assert list_objects(prefix) == []

    # 3. Restore lại từ backup và đối chiếu từng byte + SHA-256
    restored = restore_raw_from_host(backup_dir=str(tmp_path), prefix=prefix)
    assert restored["restored_count"] == 2
    assert restored["verified_checksums"] is True
    for k, expected_bytes in samples.items():
        actual = get_object(k)
        assert hashlib.sha256(actual).hexdigest() == hashlib.sha256(expected_bytes).hexdigest()


def test_redpanda_multistream_concurrent_producers_no_data_loss():
    """3 producer đẩy song song 60 tin -> consumer ghi 3 file riêng theo source, không mất tin."""
    topic = f"listings.test.{uuid.uuid4().hex[:8]}"
    group_id = f"test-group-{uuid.uuid4().hex[:8]}"
    sources = ["chotot", "mogi", "synthetic"]
    per_source = 20

    def _produce(src: str) -> dict:
        recs = [{"source_name": src, "source_listing_id": f"{src}_{i}", "idx": i} for i in range(per_source)]
        return publish_listings(src, recs, topic=topic)

    # Chạy 3 luồng producer song song cùng lúc
    with ThreadPoolExecutor(max_workers=3) as pool:
        results = list(pool.map(_produce, sources))

    assert sum(r["n_published"] for r in results) == len(sources) * per_source

    # Consumer gom về MinIO prefix test riêng (không làm bẩn raw/ thật)
    sink = consume_to_raw(topic=topic, group_id=group_id, idle_timeout_ms=3000, raw_prefix="_test_raw")
    assert sink["n_consumed"] == 60
    assert sink["n_dlq"] == 0
    assert len(sink["written_keys"]) == 3

    # Kiểm tra đọc lại đủ 60 bản ghi duy nhất từ 3 file vừa ghi
    seen_ids: set[str] = set()
    for key in sink["written_keys"]:
        lines = [ln for ln in get_object(key).decode("utf-8").split("\n") if ln.strip()]
        for ln in lines:
            seen_ids.add(json.loads(ln)["source_listing_id"])
    assert len(seen_ids) == 60

    # Gọi consumer lần 2 phải trả về 0 (chứng minh offset đã commit)
    sink_again = consume_to_raw(topic=topic, group_id=group_id, idle_timeout_ms=1500, raw_prefix="_test_raw")
    assert sink_again["n_consumed"] == 0