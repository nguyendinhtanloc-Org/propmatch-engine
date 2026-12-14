import io

import geopandas as gpd
import pytest
from shapely.geometry import Point

from propmatch.common.s3 import ensure_bucket_exists, get_json, get_object, list_objects, put_object
from propmatch.er import gold_writer
from propmatch.er.gold_writer import build_gold_from_silver

TEST_SILVER_KEY = "_test_gold/silver_sample.parquet"


def _seed_sample_silver() -> str:
    """Tạo 1 file Silver GeoParquet nhỏ trên MinIO gồm 2 tin trùng + 1 tin riêng."""
    ensure_bucket_exists()
    rows = [
        {
            "observation_id": "obs_1",
            "ward_id": 2501,
            "ward_name": "Phường 25",
            "property_type": "Căn hộ chung cư",
            "street_norm": "nguyễn gia trí",
            "address_text": "123 Nguyễn Gia Trí, Phường 25, Bình Thạnh",
            "title": "Cho thuê căn hộ 2PN Nguyễn Gia Trí full nội thất",
            "description": "Căn hộ 2 phòng ngủ rộng 55m2, giá 12 triệu/tháng",
            "area_m2": 55.0,
            "price_vnd_per_month": 12_000_000.0,
            "latitude": 10.8035,
            "longitude": 106.7161,
            "geo_confidence": "high_confidence",
            "image_hashes": ["h1", "h2"],
            "observed_at": "2026-12-01T00:00:00+00:00",
        },
        {
            "observation_id": "obs_2",
            "ward_id": 2501,
            "ward_name": "Phường 25",
            "property_type": "Căn hộ chung cư",
            "street_norm": "nguyễn gia trí",
            "address_text": "123 Nguyễn Gia Trí, P.25, Bình Thạnh",
            "title": "Cho thuê căn hộ 2PN Nguyễn Gia Trí full nội thất",
            "description": "Căn hộ 2 phòng ngủ 55m2, 12tr/tháng",
            "area_m2": 55.0,
            "price_vnd_per_month": 12_200_000.0,
            "latitude": 10.8036,
            "longitude": 106.7161,
            "geo_confidence": "high_confidence",
            "image_hashes": ["h1", "h2"],
            "observed_at": "2026-12-01T01:00:00+00:00",
        },
        {
            "observation_id": "obs_3",
            "ward_id": 2701,
            "ward_name": "Thảo Điền",
            "property_type": "Nhà riêng",
            "street_norm": "xuân thủy",
            "address_text": "45 Xuân Thủy, Thảo Điền, Thủ Đức",
            "title": "Cho thuê nhà nguyên căn Xuân Thủy 3 tầng",
            "description": "Nhà riêng 90m2 gần metro",
            "area_m2": 90.0,
            "price_vnd_per_month": 25_000_000.0,
            "latitude": 10.8050,
            "longitude": 106.7350,
            "geo_confidence": "high_confidence",
            "image_hashes": ["h9"],
            "observed_at": "2026-12-01T02:00:00+00:00",
        },
    ]
    geoms = [Point(r["longitude"], r["latitude"]) for r in rows]
    gdf = gpd.GeoDataFrame(rows, geometry=geoms, crs="EPSG:4326")
    buf = io.BytesIO()
    gdf.to_parquet(buf, index=False)
    put_object(TEST_SILVER_KEY, buf.getvalue())
    return TEST_SILVER_KEY


def test_gold_idempotency_checksums():
    silver_key = _seed_sample_silver()
    m1 = build_gold_from_silver(silver_key=silver_key)
    m2 = build_gold_from_silver(silver_key=silver_key)

    assert m1["row_counts"] == m2["row_counts"]
    assert m1["logical_checksums"] == m2["logical_checksums"]
    assert m1["row_counts"]["dim_canonical_listing"] == 2
    assert m1["row_counts"]["fact_observation"] == 3
    assert list_objects("gold/_staging_") == []


def test_gold_kill_during_validation_gate_preserves_old_gold():
    silver_key = _seed_sample_silver()
    manifest_before = build_gold_from_silver(silver_key=silver_key)
    dim_bytes_before = get_object("gold/dim_canonical_listing.parquet")

    with pytest.raises(ValueError, match="Simulated validation gate failure"):
        build_gold_from_silver(silver_key=silver_key, _fail_validation=True)

    assert get_json("gold/manifest.json")["logical_checksums"] == manifest_before["logical_checksums"]
    assert get_object("gold/dim_canonical_listing.parquet") == dim_bytes_before
    assert list_objects("gold/_staging_") == []


def test_gold_kill_mid_staging_write_preserves_old_gold(monkeypatch):
    silver_key = _seed_sample_silver()
    manifest_before = build_gold_from_silver(silver_key=silver_key)
    dim_bytes_before = get_object("gold/dim_canonical_listing.parquet")

    real_put = gold_writer.put_object
    calls = {"count": 0}

    def flaky_put(key: str, body: bytes | str) -> None:
        calls["count"] += 1
        if calls["count"] == 2:
            raise RuntimeError("Simulated SIGKILL during staging write")
        real_put(key, body)

    monkeypatch.setattr(gold_writer, "put_object", flaky_put)

    with pytest.raises(RuntimeError, match="Simulated SIGKILL"):
        build_gold_from_silver(silver_key=silver_key)

    assert get_json("gold/manifest.json")["logical_checksums"] == manifest_before["logical_checksums"]
    assert get_object("gold/dim_canonical_listing.parquet") == dim_bytes_before
    assert list_objects("gold/_staging_") == []