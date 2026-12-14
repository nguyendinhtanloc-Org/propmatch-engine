from datetime import datetime, timezone
import hashlib
import io
import json
import traceback

import geopandas as gpd
import pandas as pd
import pyarrow as pa
from pydantic import ValidationError
from shapely.geometry import Point

from propmatch.common.iceberg import overwrite_iceberg_table
from propmatch.common.s3 import get_object, list_objects, put_atomic
from propmatch.silver.address import normalize_street
from propmatch.silver.dead_letter import make_dlq_entry, write_dead_letters
from propmatch.silver.geo import validate_coordinates
from propmatch.silver.price import normalize_price
from propmatch.silver.schema import SilverObservation, make_observation_id

SILVER_KEY = "silver/observations.parquet"


def _parse_ts(raw_ts: str | None) -> datetime:
    if isinstance(raw_ts, str) and raw_ts.strip():
        return datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
    return datetime.now(timezone.utc)


def transform_raw_record(raw: dict, raw_line: str) -> SilverObservation:
    raw_hash = hashlib.sha256(raw_line.encode("utf-8")).hexdigest()
    source_name = str(raw.get("source_name") or "")
    source_listing_id = str(raw.get("source_listing_id") or "")

    price_vnd, price_ok, price_suspect = normalize_price(
        raw.get("price_vnd_raw"), raw.get("price_num")
    )
    street_norm = normalize_street(raw.get("street_name"), raw.get("address_text"))
    lat, lon, geo_conf = validate_coordinates(raw.get("latitude"), raw.get("longitude"))
    crawled_at = _parse_ts(raw.get("crawled_at"))

    return SilverObservation(
        observation_id=make_observation_id(source_name, source_listing_id, raw_hash),
        source_name=source_name,
        source_listing_id=source_listing_id,
        observed_at=crawled_at,
        last_crawled_at=crawled_at,
        title=raw.get("title") or "",
        url=raw.get("url"),
        price_vnd_per_month=price_vnd,
        price_period_raw=raw.get("price_vnd_raw"),
        price_normalization_ok=price_ok,
        price_period_suspect=price_suspect,
        area_m2=raw.get("area_m2"),
        property_type=raw.get("property_type") or "",
        ward_id=raw.get("ward_id"),
        ward_name=raw.get("ward_name"),
        street_norm=street_norm,
        address_text=raw.get("address_text"),
        latitude=lat,
        longitude=lon,
        geo_confidence=geo_conf,
        image_urls=raw.get("image_urls") or [],
        image_hashes=raw.get("image_hashes") or [],
        raw_payload_hash=raw_hash,
    )


def logical_checksum(records: list[dict]) -> str:
    """SHA-256 tất định trên nội dung sau khi sort theo observation_id (bỏ metadata Parquet)."""
    ordered = sorted(records, key=lambda r: r["observation_id"])
    payload = "\n".join(json.dumps(r, sort_keys=True, default=str, ensure_ascii=False) for r in ordered)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def build_silver_from_raw(raw_prefix: str = "raw/") -> dict:
    raw_keys = sorted(k for k in list_objects(raw_prefix) if k.endswith(".jsonl"))
    valid_by_id: dict[str, dict] = {}
    dlq_by_source: dict[str, list[dict]] = {}

    for key in raw_keys:
        source_hint = key.split("/")[1] if "/" in key else "unknown"
        lines = get_object(key).decode("utf-8").split("\n")
        for line in lines:
            if not line.strip():
                continue
            try:
                raw = json.loads(line)
                obs = transform_raw_record(raw, line)
                valid_by_id[obs.observation_id] = obs.model_dump()
            except (json.JSONDecodeError, ValidationError, ValueError) as exc:
                dlq_by_source.setdefault(source_hint, []).append(
                    make_dlq_entry(source_hint, line, error=str(exc), tb=traceback.format_exc())
                )

    dlq_keys = [
        k for src, entries in dlq_by_source.items()
        if (k := write_dead_letters(src, entries)) is not None
    ]

    rows = sorted(valid_by_id.values(), key=lambda r: r["observation_id"])
    checksum = logical_checksum(rows)

    geometries = [
        Point(r["longitude"], r["latitude"]) if r["longitude"] is not None and r["latitude"] is not None else None
        for r in rows
    ]
    df_rows = [{k: v for k, v in r.items() if k not in ("latitude", "longitude")} for r in rows]
    gdf = gpd.GeoDataFrame(df_rows, geometry=geometries, crs="EPSG:4326")

    buf = io.BytesIO()
    gdf.to_parquet(buf, index=False)
    put_atomic(SILVER_KEY, buf.getvalue())

    iceberg_meta = None
    if rows:
        iceberg_rows = [
            {**r, "geometry_wkb": g.wkb if g is not None else None}
            for r, g in zip(df_rows, geometries)
        ]
        arrow_tbl = pa.Table.from_pandas(pd.DataFrame(iceberg_rows), preserve_index=False)
        iceberg_meta = overwrite_iceberg_table("silver", "observations", arrow_tbl)

    return {
        "raw_files": len(raw_keys),
        "n_valid": len(rows),
        "n_dlq": sum(len(v) for v in dlq_by_source.values()),
        "dlq_keys": dlq_keys,
        "silver_key": SILVER_KEY,
        "logical_checksum": checksum,
        "iceberg": iceberg_meta,
    }


if __name__ == "__main__":
    print(json.dumps(build_silver_from_raw(), indent=2, ensure_ascii=False))