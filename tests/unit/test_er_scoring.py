from propmatch.er.similarity import score_pair
from propmatch.er.conflicts import classify_conflict


def test_dynamic_denominator_does_not_penalize_missing_images():
    base = {
        "title": "Cho thuê căn hộ 2PN cao cấp tại Nguyễn Gia Trí",
        "street_norm": "nguyễn gia trí",
        "area_m2": 60.0,
        "latitude": 10.8035,
        "longitude": 106.7161,
        "geo_confidence": "high_confidence",
        "image_urls": [],
    }
    res = score_pair(base, base)
    # Thiếu ảnh -> mẫu số động là 0.30 + 0.25 + 0.20 = 0.75, điểm vẫn đạt 1.0
    assert res["status"] == "scored"
    assert res["available_weight_sum"] == 0.75
    assert res["score"] == 1.0


def test_insufficient_evidence_when_too_few_features_or_low_weight():
    # Chỉ có area (0.20) + image (0.15) = 0.35 < 0.50 -> từ chối match tự động
    a = {"title": "", "street_norm": None, "area_m2": 30.0, "geo_confidence": "unknown", "image_hashes": ["h1"]}
    b = {"title": "", "street_norm": None, "area_m2": 30.0, "geo_confidence": "unknown", "image_hashes": ["h1"]}
    res = score_pair(a, b)
    assert res["status"] == "insufficient_evidence"
    assert res["score"] is None
    assert res["available_weight_sum"] == 0.35


def test_noisy_duplicate_scores_above_match_threshold():
    a = {
        "title": "Cho thuê căn hộ 2PN cao cấp tại Nguyễn Gia Trí",
        "street_norm": "nguyễn gia trí",
        "area_m2": 60.0,
        "latitude": 10.8035,
        "longitude": 106.7161,
        "geo_confidence": "high_confidence",
        "image_urls": ["img1", "img2", "img3"],
    }
    b = {
        "title": "[Chính chủ cần cho thuê gấp] Cho thuê căn hộ 2PN cao cấp tại Nguyễn Gia Trí",
        "street_norm": "nguyễn gia trí",
        "area_m2": 63.0,  # lệch 5%
        "latitude": 10.8038,
        "longitude": 106.7162,  # lệch ~35m
        "geo_confidence": "high_confidence",
        "image_urls": ["img2", "img1"],
    }
    res = score_pair(a, b)
    assert res["status"] == "scored"
    assert res["score"] >= 0.82

def test_hard_conflict_distance_only_when_both_high_confidence():
    a = {"latitude": 10.7769, "longitude": 106.7009, "geo_confidence": "high_confidence", "property_type": "Căn hộ"}
    b = {"latitude": 10.7850, "longitude": 106.7009, "geo_confidence": "high_confidence", "property_type": "Căn hộ"}  # ~900m
    assert classify_conflict(a, b)[0] == "hard_conflict"

    # Nếu 1 bên chỉ là ward_centroid -> KHÔNG được gắn hard_conflict
    b_centroid = {**b, "geo_confidence": "ward_centroid"}
    assert classify_conflict(a, b_centroid)[0] != "hard_conflict"


def test_hard_conflict_incompatible_property_type():
    a = {"property_type": "Đất nền", "geo_confidence": "unknown"}
    b = {"property_type": "Căn hộ chung cư", "geo_confidence": "unknown"}
    assert classify_conflict(a, b)[0] == "hard_conflict"

    # "Nhà đất" không được tự xung đột với chính nó hoặc với "Nhà riêng"
    nd1 = {"property_type": "Nhà đất cho thuê", "geo_confidence": "unknown"}
    nd2 = {"property_type": "Nhà riêng", "geo_confidence": "unknown"}
    assert classify_conflict(nd1, nd1)[0] != "hard_conflict"
    assert classify_conflict(nd1, nd2)[0] != "hard_conflict"


def test_same_building_close_but_different_unit():
    a = {"latitude": 10.7769, "longitude": 106.7009, "geo_confidence": "high_confidence", "area_m2": 35.0, "price_vnd_per_month": 8_000_000}
    b = {"latitude": 10.7771, "longitude": 106.7010, "geo_confidence": "high_confidence", "area_m2": 75.0, "price_vnd_per_month": 18_000_000}
    assert classify_conflict(a, b)[0] == "same_building"


def test_soft_conflict_distance_and_area():
    a = {"latitude": 10.7769, "longitude": 106.7009, "geo_confidence": "high_confidence", "area_m2": 50.0}
    b = {"latitude": 10.7790, "longitude": 106.7009, "geo_confidence": "high_confidence", "area_m2": 51.0}  # ~233m
    assert classify_conflict(a, b)[0] == "soft_conflict"

    c = {"geo_confidence": "unknown", "area_m2": 50.0}
    d = {"geo_confidence": "unknown", "area_m2": 58.0}  # lệch 13.8%
    assert classify_conflict(c, d)[0] == "soft_conflict"


def test_no_conflict_for_clean_duplicate():
    a = {"latitude": 10.7769, "longitude": 106.7009, "geo_confidence": "high_confidence", "area_m2": 50.0, "price_vnd_per_month": 10_000_000, "property_type": "Căn hộ chung cư"}
    b = {"latitude": 10.7772, "longitude": 106.7011, "geo_confidence": "high_confidence", "area_m2": 52.0, "price_vnd_per_month": 10_000_000, "property_type": "Căn hộ mini"}
    assert classify_conflict(a, b)[0] == "none"