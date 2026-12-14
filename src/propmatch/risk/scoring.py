from bisect import bisect_right
from collections import defaultdict
import io
import json
import math
from statistics import median

import geopandas as gpd
import numpy as np
import pandas as pd
import pyarrow as pa

from propmatch.common.iceberg import overwrite_iceberg_table
from propmatch.common.s3 import get_object, put_atomic
from propmatch.er.buckets import AREA_EDGES

RISK_KEY = "gold/listing_risk_scores.parquet"


def _primary_area_bucket(area_m2: float | None) -> str:
    if area_m2 is None or (isinstance(area_m2, float) and math.isnan(area_m2)) or area_m2 <= 0:
        return "unknown"
    return f"a{bisect_right(AREA_EDGES, float(area_m2))}"


def _extract_month(effective_from: object) -> str:
    if effective_from is None or (isinstance(effective_from, float) and math.isnan(effective_from)):
        return "unknown"
    text = str(effective_from)
    return text[:7] if len(text) >= 7 else "unknown"


def score_listings(
    records: list[dict],
    min_group_size: int = 20,
    z_threshold: float = 2.5,
) -> list[dict]:
    """Chấm điểm bất thường giá (Robust Z-Score trên log(price) + IQR) theo nhóm (type x ward x area x month)."""
    grouped: dict[tuple, list[dict]] = defaultdict(list)
    for rec in records:
        ward = rec.get("ward_id")
        if isinstance(ward, float) and math.isnan(ward):
            ward = None
        key = (
            rec.get("property_type") or "unknown",
            int(ward) if ward is not None else None,
            _primary_area_bucket(rec.get("canonical_area_m2")),
            _extract_month(rec.get("effective_from")),
        )
        grouped[key].append(rec)

    scored: list[dict] = []
    for (ptype, ward_id, area_bkt, month), items in grouped.items():
        valid_prices = [
            float(r["canonical_price_median"])
            for r in items
            if r.get("canonical_price_median") is not None
            and not (isinstance(r["canonical_price_median"], float) and math.isnan(r["canonical_price_median"]))
            and float(r["canonical_price_median"]) > 0
        ]
        n_group = len(valid_prices)

        if n_group < min_group_size:
            for r in items:
                scored.append(
                    {
                        "canonical_listing_id": r["canonical_listing_id"],
                        "property_type": ptype,
                        "ward_id": ward_id,
                        "area_bucket": area_bkt,
                        "obs_month": month,
                        "canonical_price_median": r.get("canonical_price_median"),
                        "group_sample_size": n_group,
                        "risk_score_fallback": True,
                        "robust_z_score": None,
                        "iqr_lower_bound": None,
                        "iqr_upper_bound": None,
                        "iqr_outlier": False,
                        "risk_flag": "insufficient_sample",
                    }
                )
            continue

        log_prices = [math.log(p) for p in valid_prices]
        med_log = median(log_prices)
        mad_log = median([abs(lp - med_log) for lp in log_prices])
        q1, q3 = np.percentile(valid_prices, [25, 75])
        iqr = float(q3 - q1)
        lower_bound = round(float(q1 - 1.5 * iqr), 2)
        upper_bound = round(float(q3 + 1.5 * iqr), 2)

        for r in items:
            raw_price = r.get("canonical_price_median")
            if raw_price is None or (isinstance(raw_price, float) and math.isnan(raw_price)) or float(raw_price) <= 0:
                scored.append(
                    {
                        "canonical_listing_id": r["canonical_listing_id"],
                        "property_type": ptype,
                        "ward_id": ward_id,
                        "area_bucket": area_bkt,
                        "obs_month": month,
                        "canonical_price_median": None,
                        "group_sample_size": n_group,
                        "risk_score_fallback": True,
                        "robust_z_score": None,
                        "iqr_lower_bound": lower_bound,
                        "iqr_upper_bound": upper_bound,
                        "iqr_outlier": False,
                        "risk_flag": "missing_price",
                    }
                )
                continue

            price = float(raw_price)
            lp = math.log(price)
            robust_z = round(0.6745 * (lp - med_log) / mad_log, 4) if mad_log > 0 else 0.0
            iqr_out = price < lower_bound or price > upper_bound

            if price < lower_bound or robust_z <= -z_threshold:
                flag = "underpriced_anomaly"
            elif price > upper_bound or robust_z >= z_threshold:
                flag = "overpriced_anomaly"
            else:
                flag = "normal"

            scored.append(
                {
                    "canonical_listing_id": r["canonical_listing_id"],
                    "property_type": ptype,
                    "ward_id": ward_id,
                    "area_bucket": area_bkt,
                    "obs_month": month,
                    "canonical_price_median": price,
                    "group_sample_size": n_group,
                    "risk_score_fallback": False,
                    "robust_z_score": robust_z,
                    "iqr_lower_bound": lower_bound,
                    "iqr_upper_bound": upper_bound,
                    "iqr_outlier": iqr_out,
                    "risk_flag": flag,
                }
            )

    return sorted(scored, key=lambda r: str(r["canonical_listing_id"]))


def build_risk_scores_from_gold(gold_dim_key: str = "gold/dim_canonical_listing.parquet") -> dict:
    """Đọc Gold dim_canonical_listing -> tính risk scores -> ghi Parquet + Apache Iceberg."""
    gdf = gpd.read_parquet(io.BytesIO(get_object(gold_dim_key)))
    records = gdf.drop(columns=["geometry"], errors="ignore").to_dict(orient="records")
    scored_rows = score_listings(records)

    df = pd.DataFrame(scored_rows)
    if "ward_id" in df.columns:
        df["ward_id"] = df["ward_id"].astype("Int64")

    buf = io.BytesIO()
    df.to_parquet(buf, index=False)
    put_atomic(RISK_KEY, buf.getvalue())

    iceberg_meta = None
    if scored_rows:
        iceberg_meta = overwrite_iceberg_table(
            "gold", "listing_risk_scores", pa.Table.from_pandas(df, preserve_index=False)
        )

    fallback_count = sum(1 for r in scored_rows if r["risk_score_fallback"])
    anomaly_count = sum(1 for r in scored_rows if r["risk_flag"] in ("underpriced_anomaly", "overpriced_anomaly"))

    return {
        "risk_key": RISK_KEY,
        "total_listings": len(scored_rows),
        "scored_count": len(scored_rows) - fallback_count,
        "fallback_count": fallback_count,
        "anomaly_count": anomaly_count,
        "iceberg": iceberg_meta,
    }


if __name__ == "__main__":
    print(json.dumps(build_risk_scores_from_gold(), indent=2, ensure_ascii=False))
