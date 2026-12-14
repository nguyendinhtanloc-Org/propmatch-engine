from propmatch.er.similarity import extract_lat_lon, haversine_meters

HARD_CONFLICT_DIST_M = 500.0
SOFT_CONFLICT_DIST_M = 100.0

_INCOMPATIBLE_TYPE_GROUPS = [
    ({"đất nền", "dat nen", "đất thổ cư", "đất trống", "đất nông nghiệp"}, {"căn hộ", "chung cư", "phòng trọ", "nhà"}),
    ({"mặt bằng", "văn phòng"}, {"phòng trọ", "căn hộ", "chung cư"}),
]


def _rel_diff(a: float | None, b: float | None) -> float | None:
    if a is None or b is None or a <= 0 or b <= 0:
        return None
    return abs(float(a) - float(b)) / max(float(a), float(b))


def _is_type_hard_conflict(type_a: str | None, type_b: str | None) -> bool:
    ta, tb = (type_a or "").lower(), (type_b or "").lower()
    if not ta or not tb:
        return False
    for grp1, grp2 in _INCOMPATIBLE_TYPE_GROUPS:
        in1_a = any(k in ta for k in grp1)
        in2_b = any(k in tb for k in grp2)
        in1_b = any(k in tb for k in grp1)
        in2_a = any(k in ta for k in grp2)
        if (in1_a and in2_b) or (in1_b and in2_a):
            return True
    return False


def classify_conflict(rec_a: dict, rec_b: dict) -> tuple[str, str]:
    """Phân loại xung đột thành ('hard_conflict' | 'same_building' | 'soft_conflict' | 'none', reason)."""
    # 1. Hard Conflict: mâu thuẫn loại hình hoàn toàn
    if _is_type_hard_conflict(rec_a.get("property_type"), rec_b.get("property_type")):
        return "hard_conflict", "incompatible_property_type"

    ca, cb = extract_lat_lon(rec_a), extract_lat_lon(rec_b)
    dist_m = haversine_meters(ca[0], ca[1], cb[0], cb[1]) if (ca and cb) else None
    both_high_geo = (
        rec_a.get("geo_confidence") == "high_confidence"
        and rec_b.get("geo_confidence") == "high_confidence"
    )

    # 2. Hard Conflict: cả 2 đều high_confidence và cách nhau > 500m
    if dist_m is not None and both_high_geo and dist_m > HARD_CONFLICT_DIST_M:
        return "hard_conflict", f"distance_gt_500m ({dist_m:.1f}m)"

    area_diff = _rel_diff(rec_a.get("area_m2"), rec_b.get("area_m2"))
    price_diff = _rel_diff(rec_a.get("price_vnd_per_month"), rec_b.get("price_vnd_per_month"))

    # 3. Same Building: <= 100m nhưng diện tích (>20%) hoặc giá (>25%) khác biệt
    if dist_m is not None and dist_m <= SOFT_CONFLICT_DIST_M:
        if (area_diff is not None and area_diff > 0.20) or (price_diff is not None and price_diff > 0.25):
            return "same_building", f"within_100m_different_unit (area_diff={area_diff}, price_diff={price_diff})"

    # 4. Soft Conflict: khoảng cách 100-500m hoặc lệch diện tích 10-20%
    if dist_m is not None and SOFT_CONFLICT_DIST_M < dist_m <= HARD_CONFLICT_DIST_M:
        return "soft_conflict", f"distance_100_500m ({dist_m:.1f}m)"
    if area_diff is not None and 0.10 < area_diff <= 0.20:
        return "soft_conflict", f"area_diff_10_20pct ({area_diff:.2%})"

    return "none", "ok"