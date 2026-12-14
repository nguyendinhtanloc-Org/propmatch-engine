from datetime import datetime, timezone
import json
from pathlib import Path
import time

from propmatch.common.backup import backup_raw_to_host
from propmatch.er.gold_writer import build_gold_from_silver
from propmatch.evaluation.report import generate_week9_report
from propmatch.ingest.queue import consume_to_raw, publish_listings
from propmatch.ingest.synthetic.seed import generate_seed_dataset
from propmatch.risk.scoring import build_risk_scores_from_gold
from propmatch.silver.writer import build_silver_from_raw

LOG_PATH = Path("reports/smoke_test_timing.log")


def run_smoke_test() -> dict:
    """Chạy Smoke Test end-to-end (Raw -> Redpanda -> Backup -> Silver -> Gold -> Risk -> Eval) và đo thời gian."""
    timings: dict[str, float] = {}
    t_start = time.perf_counter()

    t0 = time.perf_counter()
    listings = generate_seed_dataset(n_canonical=250, duplicate_prob=0.85)
    pub = publish_listings("synthetic", listings)
    sink = consume_to_raw()
    timings["1_seed_redpanda_to_raw_s"] = round(time.perf_counter() - t0, 3)

    t0 = time.perf_counter()
    bk = backup_raw_to_host()
    timings["2_raw_cold_backup_s"] = round(time.perf_counter() - t0, 3)

    t0 = time.perf_counter()
    silver = build_silver_from_raw()
    timings["3_silver_geoparquet_iceberg_s"] = round(time.perf_counter() - t0, 3)

    t0 = time.perf_counter()
    gold = build_gold_from_silver()
    timings["4_gold_er_iceberg_s"] = round(time.perf_counter() - t0, 3)

    t0 = time.perf_counter()
    risk = build_risk_scores_from_gold()
    timings["5_risk_scoring_iceberg_s"] = round(time.perf_counter() - t0, 3)

    t0 = time.perf_counter()
    eval_rep = generate_week9_report()
    timings["6_evaluation_report_s"] = round(time.perf_counter() - t0, 3)

    total_s = round(time.perf_counter() - t_start, 3)
    summary = {
        "gate": "Week 10 - End-to-End Clean Smoke Test (<= 20 min, $0 Cloud Cost)",
        "executed_at": datetime.now(timezone.utc).isoformat(),
        "total_elapsed_seconds": total_s,
        "under_20_minutes": total_s <= 1200.0,
        "cloud_cost_usd": 0,
        "stage_timings_seconds": timings,
        "counts": {
            "published": pub["n_published"],
            "consumed": sink["n_consumed"],
            "backup_files": bk["file_count"],
            "silver_valid": silver["n_valid"],
            "gold_canonical": gold["row_counts"]["dim_canonical_listing"],
            "risk_total": risk["total_listings"],
            "eval_synthetic_f1": eval_rep["synthetic_set_S"]["pair_metrics_at_0.82"]["f1"],
        },
        "smoke_test_passed": total_s <= 1200.0 and silver["n_valid"] > 0 and gold["row_counts"]["dim_canonical_listing"] > 0,
    }

    LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    LOG_PATH.write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return summary


if __name__ == "__main__":
    print(json.dumps(run_smoke_test(), indent=2, ensure_ascii=False))
