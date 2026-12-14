import io
from itertools import combinations

from dagster import (
    AssetCheckResult,
    Definitions,
    MaterializeResult,
    MetadataValue,
    ScheduleDefinition,
    asset,
    asset_check,
    define_asset_job,
)
import geopandas as gpd
import pandas as pd

from propmatch.common.backup import backup_raw_to_host
from propmatch.common.s3 import get_object, list_objects
from propmatch.er.conflicts import classify_conflict
from propmatch.er.gold_writer import build_gold_from_silver
from propmatch.er.similarity import extract_lat_lon, haversine_meters
from propmatch.ingest.queue import consume_to_raw, publish_listings
from propmatch.ingest.synthetic.seed import generate_seed_dataset
from propmatch.risk.scoring import build_risk_scores_from_gold
from propmatch.silver.writer import build_silver_from_raw


@asset(group_name="raw", description="Đẩy synthetic seed qua Redpanda và gom micro-batch vào MinIO Raw.")
def raw_ingest() -> MaterializeResult:
    listings = generate_seed_dataset(n_canonical=250, duplicate_prob=0.85)
    pub = publish_listings("synthetic", listings)
    sink = consume_to_raw()
    return MaterializeResult(
        metadata={
            "n_published": MetadataValue.int(pub["n_published"]),
            "n_consumed": MetadataValue.int(sink["n_consumed"]),
            "n_dlq": MetadataValue.int(sink["n_dlq"]),
            "written_keys": MetadataValue.json(sink["written_keys"]),
        }
    )


@asset(deps=[raw_ingest], group_name="raw", description="Sao lưu toàn bộ MinIO raw/ ra thư mục host ./backups/raw/.")
def raw_cold_backup() -> MaterializeResult:
    manifest = backup_raw_to_host()
    return MaterializeResult(
        metadata={
            "file_count": MetadataValue.int(manifest["file_count"]),
            "total_bytes": MetadataValue.int(manifest["total_bytes"]),
        }
    )


@asset(deps=[raw_ingest], group_name="silver", description="Chuẩn hoá Raw -> Silver GeoParquet + Apache Iceberg silver.observations.")
def silver_observations() -> MaterializeResult:
    out = build_silver_from_raw()
    iceberg_meta = out.get("iceberg") or {}
    return MaterializeResult(
        metadata={
            "raw_files": MetadataValue.int(out["raw_files"]),
            "n_valid": MetadataValue.int(out["n_valid"]),
            "n_dlq": MetadataValue.int(out["n_dlq"]),
            "logical_checksum": MetadataValue.text(out["logical_checksum"]),
            "iceberg_snapshot_id": MetadataValue.text(str(iceberg_meta.get("snapshot_id"))),
        }
    )


@asset(deps=[silver_observations], group_name="gold", description="ER Clustering + Conflict Refinement -> Gold Iceberg & review_queue.")
def gold_canonical_listings() -> MaterializeResult:
    manifest = build_gold_from_silver()
    snaps = manifest.get("iceberg_snapshots", {})
    return MaterializeResult(
        metadata={
            "dim_canonical_rows": MetadataValue.int(manifest["row_counts"]["dim_canonical_listing"]),
            "fact_observation_rows": MetadataValue.int(manifest["row_counts"]["fact_observation"]),
            "review_queue_clusters": MetadataValue.int(manifest["row_counts"]["review_queue"]),
            "dim_canonical_snapshot_id": MetadataValue.text(
                str(snaps.get("dim_canonical_listing", {}).get("snapshot_id"))
            ),
        }
    )


@asset(deps=[gold_canonical_listings], group_name="gold", description="Chấm điểm rủi ro giá bất thường (Robust Z-Score & IQR) -> Gold Iceberg.")
def gold_risk_scores() -> MaterializeResult:
    out = build_risk_scores_from_gold()
    iceberg_meta = out.get("iceberg") or {}
    return MaterializeResult(
        metadata={
            "total_listings": MetadataValue.int(out["total_listings"]),
            "scored_count": MetadataValue.int(out["scored_count"]),
            "fallback_count": MetadataValue.int(out["fallback_count"]),
            "anomaly_count": MetadataValue.int(out["anomaly_count"]),
            "iceberg_snapshot_id": MetadataValue.text(str(iceberg_meta.get("snapshot_id"))),
        }
    )


@asset_check(asset=gold_canonical_listings, description="Kiểm tra bảo toàn số dòng: fact_observation + review_queue == silver.")
def check_row_conservation() -> AssetCheckResult:
    silver_gdf = gpd.read_parquet(io.BytesIO(get_object("silver/observations.parquet")))
    fact_df = pd.read_parquet(io.BytesIO(get_object("gold/fact_observation.parquet")))
    gold_obs = set(fact_df["observation_id"])

    rq_obs: set[str] = set()
    if list_objects("review_queue/flagged_clusters.parquet"):
        rq_df = pd.read_parquet(io.BytesIO(get_object("review_queue/flagged_clusters.parquet")))
        rq_obs = {oid for mids in rq_df["member_ids"] for oid in mids}

    overlap = len(gold_obs & rq_obs)
    conserved = (len(gold_obs) + len(rq_obs) == len(silver_gdf)) and (overlap == 0)
    return AssetCheckResult(
        passed=conserved,
        metadata={
            "silver_rows": len(silver_gdf),
            "gold_observations": len(gold_obs),
            "review_queue_observations": len(rq_obs),
            "overlap": overlap,
        },
    )


@asset_check(asset=gold_canonical_listings, description="Kiểm tra Zero False Merge: 0 hard_conflict và 0 cặp intra-cluster > 500m.")
def check_zero_false_merge() -> AssetCheckResult:
    silver_gdf = gpd.read_parquet(io.BytesIO(get_object("silver/observations.parquet")))
    fact_df = pd.read_parquet(io.BytesIO(get_object("gold/fact_observation.parquet")))
    rec_by_id = {r["observation_id"]: r for r in silver_gdf.to_dict(orient="records")}

    hard_violations = 0
    dist_gt_500m = 0
    for _, grp in fact_df.groupby("canonical_listing_id"):
        ids = grp["observation_id"].tolist()
        for a, b in combinations(ids, 2):
            ra, rb = rec_by_id[a], rec_by_id[b]
            ctype, _ = classify_conflict(ra, rb)
            if ctype in ("hard_conflict", "same_building"):
                hard_violations += 1
            ca, cb = extract_lat_lon(ra), extract_lat_lon(rb)
            if ca and cb and haversine_meters(ca[0], ca[1], cb[0], cb[1]) > 500.0:
                dist_gt_500m += 1

    return AssetCheckResult(
        passed=(hard_violations == 0 and dist_gt_500m == 0),
        metadata={
            "intra_cluster_hard_violations": hard_violations,
            "intra_cluster_dist_gt_500m": dist_gt_500m,
        },
    )


propmatch_full_job = define_asset_job(
    name="propmatch_full_pipeline",
    selection="*",
    tags={"dagster/max_retries": 2},
)

daily_propmatch_schedule = ScheduleDefinition(
    job=propmatch_full_job,
    cron_schedule="0 2 * * *",
    execution_timezone="Asia/Ho_Chi_Minh",
)

defs = Definitions(
    assets=[raw_ingest, raw_cold_backup, silver_observations, gold_canonical_listings, gold_risk_scores],
    asset_checks=[check_row_conservation, check_zero_false_merge],
    jobs=[propmatch_full_job],
    schedules=[daily_propmatch_schedule],
)
