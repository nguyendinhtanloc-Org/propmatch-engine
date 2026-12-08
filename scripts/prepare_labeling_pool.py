import json
from pathlib import Path
import random

from propmatch.common.s3 import get_object, list_objects
from propmatch.er.blocking import generate_candidate_pairs
from propmatch.er.conflicts import classify_conflict
from propmatch.er.similarity import score_pair
from propmatch.silver.writer import transform_raw_record

OUT_PATH = Path("/app/data/seed/labeling_pool_H.jsonl")
if not OUT_PATH.parent.exists():
    OUT_PATH = Path("data/seed/labeling_pool_H.jsonl")


def build_pool(target_per_band: int = 50) -> dict:
    random.seed(42)
    records_by_id: dict[str, dict] = {}

    for prefix in ("raw/chotot/", "raw/mogi/"):
        for key in sorted(k for k in list_objects(prefix) if k.endswith(".jsonl")):
            for line in get_object(key).decode("utf-8").split("\n"):
                if not line.strip():
                    continue
                try:
                    raw = json.loads(line)
                    obs = transform_raw_record(raw, line)
                    records_by_id[obs.observation_id] = obs.model_dump(mode="json")
                except Exception:
                    continue

    candidate_pairs, _ = generate_candidate_pairs(list(records_by_id.values()))
    bands: dict[str, list[dict]] = {"high": [], "mid": [], "low": []}

    for id_a, id_b in sorted(candidate_pairs):
        ra, rb = records_by_id[id_a], records_by_id[id_b]
        res = score_pair(ra, rb)
        if res["status"] != "scored":
            continue
        score = res["score"]
        ctype, creason = classify_conflict(ra, rb)
        item = {
            "pair_id": f"{id_a}__{id_b}",
            "id_a": id_a,
            "id_b": id_b,
            "score": score,
            "available_weight_sum": res["available_weight_sum"],
            "distance_meters": res["distance_meters"],
            "features": res["features"],
            "conflict_type": ctype,
            "conflict_reason": creason,
            "rec_a": {k: ra.get(k) for k in ("source_name", "title", "price_vnd_per_month", "area_m2", "property_type", "address_text", "url")},
            "rec_b": {k: rb.get(k) for k in ("source_name", "title", "price_vnd_per_month", "area_m2", "property_type", "address_text", "url")},
        }
        if score >= 0.75:
            bands["high"].append(item)
        elif score >= 0.50:
            bands["mid"].append(item)
        else:
            bands["low"].append(item)

    sampled: list[dict] = []
    for name in ("high", "mid", "low"):
        pool = bands[name]
        random.shuffle(pool)
        sampled.extend(pool[:target_per_band])
    random.shuffle(sampled)

    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUT_PATH.write_text("\n".join(json.dumps(x, ensure_ascii=False) for x in sampled) + "\n", encoding="utf-8")

    return {
        "n_real_records": len(records_by_id),
        "n_candidate_pairs": len(candidate_pairs),
        "available_by_band": {k: len(v) for k, v in bands.items()},
        "sampled_total": len(sampled),
        "output": str(OUT_PATH),
    }


if __name__ == "__main__":
    print(json.dumps(build_pool(), indent=2, ensure_ascii=False))
    