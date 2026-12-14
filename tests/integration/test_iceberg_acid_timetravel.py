import io
import uuid

import geopandas as gpd
import pyarrow as pa
from shapely.geometry import Point

from propmatch.common.duck import get_duckdb_connection
from propmatch.common.iceberg import list_snapshots, overwrite_iceberg_table, read_iceberg_table
from propmatch.common.s3 import ensure_bucket_exists, put_object
from propmatch.er.gold_writer import build_gold_from_silver


def _seed_sample_silver() -> str:
    ensure_bucket_exists()
    key = f"_test_iceberg/silver_{uuid.uuid4().hex[:8]}.parquet"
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
    gdf = gpd.GeoDataFrame(rows, geometry=[Point(r["longitude"], r["latitude"]) for r in rows], crs="EPSG:4326")
    buf = io.BytesIO()
    gdf.to_parquet(buf, index=False)
    put_object(key, buf.getvalue())
    return key


def test_iceberg_acid_time_travel_rollback():
    """Ghi snapshot v1 rồi v2 vào Apache Iceberg -> Time Travel về v1 vẫn nguyên vẹn 100%."""
    tbl_name = f"tt_demo_{uuid.uuid4().hex[:8]}"
    v1 = overwrite_iceberg_table("test_acid", tbl_name, pa.table({"id": [1, 2], "price": [10.0, 20.0]}))
    v2 = overwrite_iceberg_table("test_acid", tbl_name, pa.table({"id": [1, 2, 3], "price": [15.0, 25.0, 35.0]}))

    assert v1["snapshot_id"] != v2["snapshot_id"]
    assert len(list_snapshots("test_acid", tbl_name)) >= 2

    # Time Travel về đúng snapshot v1
    df_v1 = read_iceberg_table("test_acid", tbl_name, snapshot_id=v1["snapshot_id"]).to_pydict()
    assert df_v1 == {"id": [1, 2], "price": [10.0, 20.0]}

    # Snapshot hiện tại là v2
    df_v2 = read_iceberg_table("test_acid", tbl_name).to_pydict()
    assert df_v2 == {"id": [1, 2, 3], "price": [15.0, 25.0, 35.0]}


def test_iceberg_gold_readable_by_duckdb_spatial():
    """build_gold_from_silver ghi bảng Iceberg Gold -> DuckDB Spatial đọc trực tiếp qua iceberg_scan."""
    silver_key = _seed_sample_silver()
    manifest = build_gold_from_silver(silver_key=silver_key)

    dim_meta = manifest["iceberg_snapshots"]["dim_canonical_listing"]
    assert dim_meta["snapshot_id"] is not None
    assert dim_meta["row_count"] == 2

    conn = get_duckdb_connection()
    conn.execute("INSTALL iceberg; LOAD iceberg;")
    rows = conn.execute(
        f"""
        SELECT
            canonical_listing_id,
            ST_X(ST_GeomFromWKB(geometry_wkb)) AS lon,
            ST_Y(ST_GeomFromWKB(geometry_wkb)) AS lat
        FROM iceberg_scan('{dim_meta["metadata_location"]}')
        """
    ).fetchall()

    assert len(rows) == 2
    for cid, lon, lat in rows:
        assert cid is not None
        assert 106.0 <= lon <= 107.5
        assert 10.0 <= lat <= 11.5
