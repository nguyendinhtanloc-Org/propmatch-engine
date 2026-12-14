from collections import Counter, defaultdict
from itertools import combinations
import json
from pathlib import Path

from propmatch.er.blocking import generate_candidate_pairs
from propmatch.er.conflicts import classify_conflict
from propmatch.er.similarity import score_pair
from propmatch.silver.writer import transform_raw_record

SEED_PATH = Path("data/seed/synthetic_seed.jsonl")
REPORT_PATH = Path("reports/week4_pilot_synthetic.json")


def _prf(tp: int, fp: int, fn: int) -> dict:
    p = tp / (tp + fp) if (tp + fp) else 0.0
    r = tp / (tp + fn) if (tp + fn) else 0.0
    f1 = 2 * p * r / (p + r) if (p + r) else 0.0
    return {"tp": tp, "fp": fp, "fn": fn, "precision": round(p, 4), "recall": round(r, 4), "f1": round(f1, 4)}


def run_pilot() -> dict:
    records_by_id: dict[str, dict] = {}
    truth_groups: dict[str, list[str]] = defaultdict(list)

    for line in SEED_PATH.read_text(encoding="utf-8").split("\n"):
        if not line.strip():
            continue
        raw = json.loads(line)
        obs = transform_raw_record(raw, line)
        records_by_id[obs.observation_id] = obs.model_dump()
        truth_groups[raw["canonical_ground_truth_id"]].append(obs.observation_id)

    true_pairs = {
        (a, b) for ids in truth_groups.values() for a, b in combinations(sorted(set(ids)), 2)
    }
    candidate_pairs, block_stats = generate_candidate_pairs(list(records_by_id.values()))

    scored = []
    conflict_counts: Counter = Counter()
    insufficient = 0

    for id_a, id_b in candidate_pairs:
        ra, rb = records_by_id[id_a], records_by_id[id_b]
        res = score_pair(ra, rb)
        ctype, _ = classify_conflict(ra, rb)
        conflict_counts[ctype] += 1
        if res["status"] != "scored":
            insufficient += 1
            continue
        scored.append((id_a, id_b, res["score"], ctype))

    sweep = {}
    for th in (0.78, 0.80, 0.82, 0.85, 0.88):
        pred = {(a, b) for a, b, s, ct in scored if s >= th and ct not in ("hard_conflict", "same_building")}
        tp = len(pred & true_pairs)
        fp = len(pred - true_pairs)
        fn = len(true_pairs - pred)
        sweep[str(th)] = _prf(tp, fp, fn)

    report = {
        "dataset": str(SEED_PATH),
        "n_true_pairs": len(true_pairs),
        "n_candidate_pairs": block_stats["n_unique_pairs"],
        "n_insufficient_evidence": insufficient,
        "conflict_counts": dict(conflict_counts),
        "default_threshold_0.82": sweep["0.82"],
        "threshold_sweep": sweep,
    }
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return report


if __name__ == "__main__":
    print(json.dumps(run_pilot(), indent=2, ensure_ascii=False))