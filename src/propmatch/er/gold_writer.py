from collections import Counter
from datetime import datetime, timezone
import hashlib
import io
import json
from statistics import mean, median
import uuid

import geopandas as gpd
import pandas as pd
import pyarrow as pa
from shapely.geometry import Point

from propmatch.common.config import get_settings
from propmatch.common.iceberg import overwrite_iceberg_table
from propmatch.common.s3 import get_object, get_s3_client, list_objects, put_atomic, put_object
from propmatch.er.clustering import refine_and_cluster
from propmatch.er.similarity import extract_lat_lon
from propmatch.silver.writer import SILVER_KEY

CANON_NAMESPACE = uuid.UUID("7c9e6679-7425-40de-944b-e07fc1f90ae7")


def _make_canonical_id(member_ids: list[str]) -> str:
    return str(uuid.uuid5(CANON_NAMESPACE, "|".join(sorted(member_ids))))


def _mode(values: list) -> object:
    clean = [v for v in values if v is not None and str(v).strip() != ""]
    if not clean:
        return None
    counts = Counter(clean)
    return sorted(counts.items(), key=lambda kv: (-kv[1], str(kv[0])))[0][0]


def _logical_checksum(rows: list[dict], pk: str) -> str:
    ordered = sorted(rows, key=lambda r: str(r[pk]))
    payload = "\n".join(json.dumps(r, sort_keys=True, default=str, ensure_ascii=False) for r in ordered)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _to_parquet_bytes(rows: list[dict], geo: bool = False) -> bytes:
    buf = io.BytesIO()
    if geo:
        geoms = [r.pop("_geom") for r in rows]
        gdf = gpd.GeoDataFrame(rows, geometry=geoms, crs="EPSG:4326")
        gdf.to_parquet(buf, index=False)
    else:
        pd.DataFrame(rows).to_parquet(buf, index=False)
    return buf.getvalue()


def _cleanup_prefix(prefix: str) -> None:
    s = get_settings()
    client = get_s3_client()
    for key in list_objects(prefix):
        client.delete_object(Bucket=s.s3_bucket, Key=key)


def build_gold_from_silver(silver_key: str = SILVER_KEY, _fail_validation: bool = False) -> dict:
    """Đọc Silver GeoParquet -> ER Clustering -> Staging -> Validate -> Atomic Promote sang Gold."""
    s = get_settings()
    raw_bytes = get_object(silver_key)
    silver_gdf = gpd.read_parquet(io.BytesIO(raw_bytes))

    records: list[dict] = []
    for row in silver_gdf.to_dict(orient="records"):
        clean = {}
        for k, v in row.items():
            if hasattr(v, "tolist"):
                clean[k] = v.tolist()
            elif isinstance(v, float) and pd.isna(v):
                clean[k] = None
            else:
                clean[k] = v
        records.append(clean)

    er_out = refine_and_cluster(
        records,
        match_threshold=s.er_match_threshold,
        min_weight_sum=s.er_min_weight_sum,
        max_cluster_size=s.er_max_cluster_size,
        subblock_limit=s.er_subblock_limit,
    )
    rec_by_id = {r["observation_id"]: r for r in records}

    # 1. Materialize dim_canonical_listing & fact_observation
    dim_rows: list[dict] = []
    dim_checksum_rows: list[dict] = []
    fact_rows: list[dict] = []
    ward_prices: dict[int, list[float]] = {}
    ward_names: dict[int, list[str]] = {}

    for member_ids in er_out["gold_clusters"]:
        cid = _make_canonical_id(member_ids)
        members = [rec_by_id[m] for m in member_ids]

        areas = [float(m["area_m2"]) for m in members if m.get("area_m2") is not None]
        prices = [float(m["price_vnd_per_month"]) for m in members if m.get("price_vnd_per_month") is not None]
        coords = [c for m in members if (c := extract_lat_lon(m)) is not None]
        addrs = [m["address_text"] for m in members if m.get("address_text")]
        ward_id = _mode([int(m["ward_id"]) for m in members if m.get("ward_id") is not None])
        obs_times = [m["observed_at"] for m in members if m.get("observed_at") is not None]

        med_price = round(median(prices), 2) if prices else None
        if ward_id is not None:
            if med_price is not None:
                ward_prices.setdefault(ward_id, []).append(med_price)
            for m in members:
                if m.get("ward_name"):
                    ward_names.setdefault(ward_id, []).append(m["ward_name"])

        geom = Point(median(c[1] for c in coords), median(c[0] for c in coords)) if coords else None
        canon_row = {
            "canonical_listing_id": cid,
            "property_type": _mode([m.get("property_type") for m in members]) or "unknown",
            "ward_id": ward_id,
            "canonical_address": max(addrs, key=lambda x: (len(x), x)) if addrs else None,
            "canonical_area_m2": round(median(areas), 2) if areas else None,
            "canonical_price_mean": round(mean(prices), 2) if prices else None,
            "canonical_price_median": med_price,
            "listing_count": len(members),
            "effective_from": min(obs_times) if obs_times else None,
            "effective_to": None,
            "algorithm_version": "v4.1",
        }
        dim_checksum_rows.append({**canon_row, "wkt": geom.wkt if geom else None})
        dim_rows.append({**canon_row, "_geom": geom})

        for m in members:
            fact_rows.append({
                "observation_id": m["observation_id"],
                "canonical_listing_id": cid,
                "observed_at": m.get("observed_at"),
                "algorithm_version": "v4.1",
            })

    dim_ward_rows = [
        {
            "ward_id": wid,
            "ward_name": _mode(ward_names.get(wid, [])),
            "listing_count": len(plist),
            "median_price_vnd": round(median(plist), 2),
            "avg_price_vnd": round(mean(plist), 2),
        }
        for wid, plist in sorted(ward_prices.items())
    ]

    review_rows = [
        {
            "cluster_id": _make_canonical_id(item["member_ids"]),
            "size": item["size"],
            "reason": item["reason"],
            "member_ids": item["member_ids"],
        }
        for item in er_out["review_queue"]
    ]

    # 2. Bước Staging -> Validation Gate -> Atomic Promotion (+ Apache Iceberg ACID)
    dim_wkb = [r["_geom"].wkb if r.get("_geom") is not None else None for r in dim_rows]
    staging_prefix = f"gold/_staging_{uuid.uuid4().hex[:8]}/"
    staged_files = {
        "gold/dim_canonical_listing.parquet": _to_parquet_bytes(dim_rows, geo=True),
        "gold/fact_observation.parquet": _to_parquet_bytes(fact_rows, geo=False),
        "gold/dim_ward.parquet": _to_parquet_bytes(dim_ward_rows, geo=False),
    }
    if review_rows:
        staged_files["review_queue/flagged_clusters.parquet"] = _to_parquet_bytes(review_rows, geo=False)

    try:
        # Bước 1: Ghi vào thư mục tạm _staging_<uuid>/
        for target_key, content in staged_files.items():
            put_object(f"{staging_prefix}{target_key}", content)

        # Bước 2: Validation Gate
        if _fail_validation:
            raise ValueError("Simulated validation gate failure")
        cids = [r["canonical_listing_id"] for r in dim_checksum_rows]
        if not cids or len(cids) != len(set(cids)):
            raise ValueError("Validation Gate failed: empty or duplicate canonical_listing_id")
        gold_obs = {r["observation_id"] for r in fact_rows}
        review_obs = {oid for item in er_out["review_queue"] for oid in item["member_ids"]}
        if gold_obs & review_obs:
            raise ValueError("Validation Gate failed: observation overlap between Gold and review_queue")

        # Bước 3: Atomic Promotion sang Gold + Iceberg ACID Snapshots + ghi manifest.json
        for target_key, content in staged_files.items():
            put_atomic(target_key, content)
        if not review_rows:
            _cleanup_prefix("review_queue/flagged_clusters.parquet")

        dim_iceberg_df = pd.DataFrame([{**r, "geometry_wkb": wkb} for r, wkb in zip(dim_rows, dim_wkb)])
        if "ward_id" in dim_iceberg_df.columns:
            dim_iceberg_df["ward_id"] = dim_iceberg_df["ward_id"].astype("Int64")
        iceberg_snapshots = {
            "dim_canonical_listing": overwrite_iceberg_table(
                "gold", "dim_canonical_listing", pa.Table.from_pandas(dim_iceberg_df, preserve_index=False)
            ),
            "fact_observation": overwrite_iceberg_table(
                "gold", "fact_observation", pa.Table.from_pandas(pd.DataFrame(fact_rows), preserve_index=False)
            ),
        }
        if dim_ward_rows:
            iceberg_snapshots["dim_ward"] = overwrite_iceberg_table(
                "gold", "dim_ward", pa.Table.from_pandas(pd.DataFrame(dim_ward_rows), preserve_index=False)
            )
        if review_rows:
            iceberg_snapshots["review_queue"] = overwrite_iceberg_table(
                "review_queue", "flagged_clusters", pa.Table.from_pandas(pd.DataFrame(review_rows), preserve_index=False)
            )

        checksums = {
            "dim_canonical_listing": _logical_checksum(dim_checksum_rows, "canonical_listing_id"),
            "fact_observation": _logical_checksum(fact_rows, "observation_id"),
        }
        manifest = {
            "promoted_at": datetime.now(timezone.utc).isoformat(),
            "algorithm_version": "v4.1",
            "row_counts": {
                "dim_canonical_listing": len(dim_checksum_rows),
                "fact_observation": len(fact_rows),
                "dim_ward": len(dim_ward_rows),
                "review_queue": len(review_rows),
            },
            "logical_checksums": checksums,
            "iceberg_snapshots": iceberg_snapshots,
            "er_stats": er_out["stats"],
        }
        put_atomic("gold/manifest.json", json.dumps(manifest, indent=2, ensure_ascii=False))
        return manifest
    finally:
        # Bước 4: Luôn dọn sạch thư mục staging (dù thành công hay gặp lỗi)
        _cleanup_prefix(staging_prefix)


if __name__ == "__main__":
    print(json.dumps(build_gold_from_silver(), indent=2, ensure_ascii=False))