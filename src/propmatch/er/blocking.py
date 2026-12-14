from collections import defaultdict
from itertools import combinations

from propmatch.er.buckets import area_buckets, price_buckets


def _subblock_key(rec: dict, level: int) -> str:
    if level == 0:
        pb = price_buckets(rec.get("price_vnd_per_month"))
        return pb[0] if pb else "_none"
    if level == 1:
        ab = area_buckets(rec.get("area_m2"))
        return ab[0] if ab else "_none"
    return str(rec.get("street_norm") or "_none")


def _subdivide_block(
    block: list[dict],
    limit: int,
    level: int = 0,
) -> tuple[list[list[dict]], int, int]:
    """Chia đệ quy block > limit theo price -> area -> street; trả (sub_blocks, n_subdivided, n_pairs_dropped)."""
    if len(block) <= limit:
        return [block], 0, 0

    if level >= 3:
        n = len(block)
        kept = sorted(block, key=lambda r: r["observation_id"])[:limit]
        dropped_pairs = (n * (n - 1) // 2) - (limit * (limit - 1) // 2)
        return [kept], 0, dropped_pairs

    groups: dict[str, list[dict]] = defaultdict(list)
    for rec in block:
        groups[_subblock_key(rec, level)].append(rec)

    result_blocks: list[list[dict]] = []
    n_subdivided = 1
    n_dropped = 0
    for grp in groups.values():
        sub_b, sub_cnt, drop_cnt = _subdivide_block(grp, limit, level + 1)
        result_blocks.extend(sub_b)
        n_subdivided += sub_cnt
        n_dropped += drop_cnt
    return result_blocks, n_subdivided, n_dropped


def generate_candidate_pairs(
    records: list[dict],
    subblock_limit: int = 1000,
) -> tuple[set[tuple[str, str]], dict]:
    """Chạy 3-pass Union Blocking và trả về (unique_pairs, stats)."""
    blocks: dict[tuple, list[dict]] = defaultdict(list)

    for rec in records:
        ward_id = rec.get("ward_id")
        prop_type = (rec.get("property_type") or "").strip().lower()
        street = (rec.get("street_norm") or "").strip().lower()

        # Pass 1: ward_id + property_type
        if ward_id is not None and prop_type:
            blocks[("p1", ward_id, prop_type)].append(rec)

        # Pass 2: street_norm + area_bucket (overlapping)
        if street:
            for ab in area_buckets(rec.get("area_m2")):
                blocks[("p2", street, ab)].append(rec)

        # Pass 3: ward_id + price_bucket (overlapping)
        if ward_id is not None:
            for pb in price_buckets(rec.get("price_vnd_per_month")):
                blocks[("p3", ward_id, pb)].append(rec)

    unique_pairs: set[tuple[str, str]] = set()
    pass_raw_counts = {"p1": 0, "p2": 0, "p3": 0}
    n_raw_pairs = 0
    n_blocks_subdivided = 0
    n_pairs_dropped = 0

    for key, block in blocks.items():
        if len(block) < 2:
            continue
        pass_name = key[0]
        sub_blocks, sub_cnt, drop_cnt = _subdivide_block(block, subblock_limit)
        n_blocks_subdivided += sub_cnt
        n_pairs_dropped += drop_cnt

        for sb in sub_blocks:
            ids = sorted({r["observation_id"] for r in sb})
            for id_a, id_b in combinations(ids, 2):
                n_raw_pairs += 1
                pass_raw_counts[pass_name] += 1
                unique_pairs.add((id_a, id_b))

    n_unique = len(unique_pairs)
    dedup_ratio = round((n_raw_pairs - n_unique) / n_raw_pairs, 4) if n_raw_pairs > 0 else 0.0

    stats = {
        "n_records": len(records),
        "n_raw_pairs": n_raw_pairs,
        "n_unique_pairs": n_unique,
        "dedup_ratio": dedup_ratio,
        "n_blocks_subdivided": n_blocks_subdivided,
        "n_pairs_dropped_by_subblock": n_pairs_dropped,
        "pass_raw_counts": pass_raw_counts,
    }
    return unique_pairs, stats