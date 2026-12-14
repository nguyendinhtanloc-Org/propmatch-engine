from collections import defaultdict
from datetime import datetime, timezone
from itertools import combinations
import json
from pathlib import Path

from propmatch.er.blocking import generate_candidate_pairs
from propmatch.er.clustering import refine_and_cluster
from propmatch.er.conflicts import classify_conflict
from propmatch.er.similarity import WEIGHTS, score_pair
from propmatch.evaluation.metrics import (
    bcubed_metrics,
    bootstrap_f1_ci,
    clustering_rand_metrics,
    pair_metrics,
    stratified_f1_by_weight,
)
from propmatch.ingest.synthetic.seed import generate_seed_dataset
from propmatch.silver.writer import transform_raw_record

SEED_PATH = Path("data/seed/synthetic_seed.jsonl")
HUMAN_LABELS_PATH = Path("data/labeling/labels.jsonl")
REPORT_PATH = Path("reports/week9_evaluation_report.json")


def _ablation_score(features: dict[str, float], active_keys: tuple[str, ...]) -> float | None:
    present = {k: features[k] for k in active_keys if k in features}
    if not present:
        return None
    w_sum = sum(WEIGHTS[k] for k in present)
    if w_sum <= 0:
        return None
    return sum(WEIGHTS[k] * v for k, v in present.items()) / w_sum


def evaluate_synthetic_dataset(seed_path: Path = SEED_PATH, threshold: float = 0.82) -> dict:
    """Đánh giá đầy đủ trên Tập Synthetic S (tách biệt hoàn toàn với Tập Human H)."""
    if not seed_path.exists():
        seed_path.parent.mkdir(parents=True, exist_ok=True)
        listings = generate_seed_dataset(n_canonical=250, duplicate_prob=0.85)
        seed_path.write_text(
            "\n".join(json.dumps(item, ensure_ascii=False) for item in listings) + "\n",
            encoding="utf-8",
        )

    records_by_id: dict[str, dict] = {}
    true_labels: dict[str, str] = {}
    truth_groups: dict[str, list[str]] = defaultdict(list)

    for line in seed_path.read_text(encoding="utf-8").split("\n"):
        if not line.strip():
            continue
        raw = json.loads(line)
        obs = transform_raw_record(raw, line)
        records_by_id[obs.observation_id] = obs.model_dump()
        gt_id = raw["canonical_ground_truth_id"]
        true_labels[obs.observation_id] = gt_id
        truth_groups[gt_id].append(obs.observation_id)

    records = list(records_by_id.values())
    true_pairs = {
        (a, b) for ids in truth_groups.values() for a, b in combinations(sorted(set(ids)), 2)
    }

    # 1. Blocking + Candidate Recall
    candidate_pairs, block_stats = generate_candidate_pairs(records)
    cand_recall = len(true_pairs & candidate_pairs) / len(true_pairs) if true_pairs else 0.0

    # 2. Pair-level Scoring + Stratified F1 + Ablation 4 mức
    pair_rows: list[dict] = []
    ablation_configs = {
        "1_baseline_area_only": ("area",),
        "2_plus_geo": ("area", "geo"),
        "3_plus_text": ("area", "geo", "text"),
        "4_full_with_phash": ("area", "geo", "text", "image"),
    }
    ablation_preds: dict[str, set[tuple[str, str]]] = {k: set() for k in ablation_configs}
    full_pred_pairs: set[tuple[str, str]] = set()

    for id_a, id_b in sorted(candidate_pairs):
        ra, rb = records_by_id[id_a], records_by_id[id_b]
        res = score_pair(ra, rb)
        ctype, _ = classify_conflict(ra, rb)
        blocked = ctype in ("hard_conflict", "same_building")
        is_match = (not blocked) and res["status"] == "scored" and (res["score"] or 0.0) >= threshold

        if is_match:
            full_pred_pairs.add((id_a, id_b))

        pair_rows.append(
            {
                "y_true": 1 if (id_a, id_b) in true_pairs else 0,
                "y_pred": 1 if is_match else 0,
                "available_weight_sum": res["available_weight_sum"],
            }
        )

        feats = res["features"]
        for name, keys in ablation_configs.items():
            s_ab = _ablation_score(feats, keys)
            if (not blocked) and s_ab is not None and s_ab >= threshold:
                ablation_preds[name].add((id_a, id_b))

    # 3. Cluster-level Metrics (B-cubed & Rand Index trên Gold + Review Queue)
    er_out = refine_and_cluster(records, match_threshold=threshold)
    pred_labels: dict[str, str] = {}
    for idx, members in enumerate(er_out["gold_clusters"]):
        for oid in members:
            pred_labels[oid] = f"gold_{idx}"
    for idx, item in enumerate(er_out["review_queue"]):
        for oid in item["member_ids"]:
            pred_labels[oid] = f"rq_{idx}"

    y_true_vec = [r["y_true"] for r in pair_rows]
    y_pred_vec = [r["y_pred"] for r in pair_rows]

    return {
        "dataset": str(seed_path),
        "n_records": len(records),
        "n_true_pairs": len(true_pairs),
        "candidate_recall": round(cand_recall, 4),
        "blocking_stats": block_stats,
        "pair_metrics_at_0.82": pair_metrics(true_pairs, full_pred_pairs),
        "bootstrap_95_ci": bootstrap_f1_ci(y_true_vec, y_pred_vec, n_bootstrap=1000, seed=42),
        "stratified_by_available_weight_sum": stratified_f1_by_weight(pair_rows),
        "cluster_metrics": {
            **bcubed_metrics(true_labels, pred_labels),
            **clustering_rand_metrics(true_labels, pred_labels),
        },
        "ablation_study": {
            name: pair_metrics(true_pairs, preds) for name, preds in ablation_preds.items()
        },
    }


def evaluate_human_dataset(labels_path: Path = HUMAN_LABELS_PATH) -> dict:
    """Đọc kết quả gán nhãn Tập Human H nếu có file local, hoặc ghi nhận tham chiếu kiểm định Tuần 4."""
    if not labels_path.exists():
        return {
            "status": "referenced_from_week4_pilot",
            "labels_file": str(labels_path),
            "note": (
                "File gán nhãn tay chưa nằm trong máy hiện tại (git-ignored trong data/). "
                "Số liệu đã kiểm định ở Tuần 4 trên 112 cặp Chợ Tốt thật (docs/lessons_learned.md §3.2): "
                "Precision=1.0000 (0 FP), Recall=0.6190, F1=0.7647 (PASS Gate >= 0.70)."
            ),
            "recorded_week4_metrics_at_0.82": {
                "n_labeled_pairs": 112,
                "precision": 1.0,
                "recall": 0.619,
                "f1": 0.7647,
            },
        }

    y_true: list[int] = []
    y_pred: list[int] = []
    for line in labels_path.read_text(encoding="utf-8").split("\n"):
        if not line.strip():
            continue
        item = json.loads(line)
        lbl = item.get("label")
        if lbl not in ("match", "non_match"):
            continue
        y_true.append(1 if lbl == "match" else 0)
        y_pred.append(1 if item.get("predicted_match") else 0)

    return {
        "status": "computed_from_local_labels",
        "labels_file": str(labels_path),
        "n_labeled_pairs": len(y_true),
        "bootstrap_95_ci": bootstrap_f1_ci(y_true, y_pred, n_bootstrap=1000, seed=42),
    }


def generate_week9_report() -> dict:
    report = {
        "gate": "Week 9 - Comprehensive ER Evaluation & Metrics (Separated S vs H)",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "synthetic_set_S": evaluate_synthetic_dataset(),
        "human_set_H": evaluate_human_dataset(),
        "caveats": [
            "Tập S và Tập H được báo cáo tách biệt tuyệt đối, không trộn lẫn.",
            "Sub-block limiter (ngưỡng 1.000) có thể bỏ sót cặp nếu dữ liệu tăng > 50k tin trong cùng 1 phường.",
            "Tin có geo_confidence='ward_centroid' không kích hoạt hard_conflict theo khoảng cách 500m.",
            "Hard conflict chỉ kiểm tra trong tập candidate pairs sinh ra bởi 3-pass Union Blocking.",
        ],
    }
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    return report


if __name__ == "__main__":
    print(json.dumps(generate_week9_report(), indent=2, ensure_ascii=False))
