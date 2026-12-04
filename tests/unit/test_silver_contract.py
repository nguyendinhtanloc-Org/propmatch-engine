from datetime import datetime, timezone
import hashlib
import json

from pydantic import ValidationError
import pytest

from propmatch.common.s3 import get_object
from propmatch.silver.dead_letter import make_dlq_entry, write_dead_letters
from propmatch.silver.schema import SilverObservation, make_observation_id


def _sample_record() -> dict:
    raw_hash = hashlib.sha256(b'{"id": "123"}').hexdigest()
    now = datetime(2026, 12, 3, tzinfo=timezone.utc)
    return {
        "observation_id": make_observation_id("chotot", "123", raw_hash),
        "source_name": "chotot",
        "source_listing_id": "123",
        "observed_at": now,
        "last_crawled_at": now,
        "title": "  Cho thuê căn hộ Q1  ",
        "url": "https://www.nhatot.com/123.htm",
        "price_vnd_per_month": 12_000_000.0,
        "price_period_raw": "12 triệu/tháng",
        "price_normalization_ok": True,
        "price_period_suspect": False,
        "area_m2": 45.0,
        "property_type": "Căn hộ chung cư",
        "ward_id": 101,
        "ward_name": "Phường Bến Nghé",
        "street_norm": "lê duẩn",
        "address_text": "10 Lê Duẩn, Phường Bến Nghé, Quận 1",
        "latitude": 10.7769,
        "longitude": 106.7009,
        "geo_confidence": "high_confidence",
        "image_urls": ["https://cdn.chotot.com/a.jpg"],
        "raw_payload_hash": raw_hash,
    }


def test_observation_id_is_deterministic():
    h = hashlib.sha256(b"payload").hexdigest()
    assert make_observation_id("chotot", "123", h) == make_observation_id("chotot", "123", h)
    assert make_observation_id("chotot", "123", h) != make_observation_id("chotot", "124", h)


def test_silver_observation_valid():
    obs = SilverObservation(**_sample_record())
    assert obs.title == "Cho thuê căn hộ Q1"
    assert obs.status == "active"
    assert obs.image_hashes == []


@pytest.mark.parametrize(
    ("field", "bad_value"),
    [
        ("title", "   "),
        ("area_m2", -5.0),
        ("price_vnd_per_month", 0.0),
        ("geo_confidence", "invalid_level"),
        ("raw_payload_hash", "too_short"),
    ],
)
def test_silver_observation_rejects_invalid(field, bad_value):
    rec = _sample_record()
    rec[field] = bad_value
    with pytest.raises(ValidationError):
        SilverObservation(**rec)


def test_write_dead_letters_roundtrip():
    assert write_dead_letters("_test_dlq", []) is None

    entry = make_dlq_entry("_test_dlq", {"id": "bad"}, error="area_m2 <= 0", tb="ValidationError")
    key = write_dead_letters("_test_dlq", [entry], run_date="2026-12-03")
    assert key == "dead_letter/_test_dlq/2026-12-03.jsonl"

    lines = get_object(key).decode("utf-8").strip().splitlines()
    assert len(lines) == 1
    parsed = json.loads(lines[0])
    assert parsed["error"] == "area_m2 <= 0"
    assert parsed["raw_payload"] == {"id": "bad"}