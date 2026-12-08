from collections import defaultdict
from itertools import combinations
import json
from pathlib import Path

from propmatch.er.blocking import generate_candidate_pairs
from propmatch.silver.writer import transform_raw_record

SEED_PATH = Path("data/seed/synthetic_seed.jsonl")
REPORT_PATH = Path("reports/week3_blocking_eval.json")


def evaluate_blocking() -> dict:
    silver_records: list[dict] = []
    truth_groups: dict[str, list[str]] = defaultdict(list)

    for line in SEED_PATH.read_text(encoding="utf-8").split("\n"):
        if not line.strip():
            continue
        raw = json.loads(line)
        obs = transform_raw_record(raw, line)
        silver_records.append(obs.model_dump())
        truth_groups[raw["canonical_ground_truth_id"]].append(obs.observation_id)

    true_pairs: set[tuple[str, str]] = set()
    for ids in truth_groups.values():
        for a, b in combinations(sorted(set(ids)), 2):
            true_pairs.add((a, b))

    candidate_pairs, stats = generate_candidate_pairs(silver_records)
    found_true = true_pairs & candidate_pairs
    recall = round(len(found_true) / len(true_pairs), 4) if true_pairs else 0.0

    n = len(silver_records)
    total_possible_pairs = n * (n - 1) // 2
    pair_reduction = round(1.0 - (stats["n_unique_pairs"] / total_possible_pairs), 4) if total_possible_pairs else 0.0

    report = {
        "dataset": str(SEED_PATH),
        "n_true_pairs": len(true_pairs),
        "n_found_true_pairs": len(found_true),
        "candidate_recall": recall,
        "gate_recall_ge_85pct": recall >= 0.85,
        "total_possible_pairs": total_possible_pairs,
        "pair_reduction_ratio": pair_reduction,
        **stats,
    }

    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return report


if __name__ == "__main__":
    print(json.dumps(evaluate_blocking(), indent=2, ensure_ascii=False))