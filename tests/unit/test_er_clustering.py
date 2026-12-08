from propmatch.er.clustering import refine_and_cluster


def _rec(oid: str, lat: float, lon: float, area: float = 50.0, title: str = "Căn hộ 2PN Nguyễn Gia Trí") -> dict:
    return {
        "observation_id": oid,
        "ward_id": 2501,
        "property_type": "Căn hộ chung cư",
        "street_norm": "nguyễn gia trí",
        "title": title,
        "area_m2": area,
        "price_vnd_per_month": 12_000_000.0,
        "latitude": lat,
        "longitude": lon,
        "geo_confidence": "high_confidence",
        "image_hashes": ["h1", "h2"],
    }


def test_refinement_breaks_transitive_hard_conflict_by_weakest_edge():
    # A (0m) <-> B (~300m, score cao hơn) <-> C (~600m từ A -> A-C hard_conflict > 500m)
    a = _rec("a", 10.8000, 106.7160, area=50.0)
    b = _rec("b", 10.8027, 106.7160, area=50.0)  # cách A ~300m
    c = _rec("c", 10.8055, 106.7160, area=52.0)  # cách B ~311m, cách A ~611m (>500m)

    res = refine_and_cluster([a, b, c], match_threshold=0.55)
    # Không có cụm nào trong Gold chứa đồng thời cả a và c
    for cluster in res["gold_clusters"]:
        assert not ("a" in cluster and "c" in cluster)
    assert res["stats"]["n_edges_removed_by_refinement"] >= 1


def test_oversized_cluster_routes_to_review_queue():
    recs = [_rec(f"id_{i:02d}", 10.8035, 106.7161) for i in range(5)]
    res = refine_and_cluster(recs, max_cluster_size=3)
    assert res["gold_clusters"] == []
    assert len(res["review_queue"]) == 1
    assert res["review_queue"][0]["size"] == 5


def test_soft_conflict_cluster_routes_to_review_queue():
    # Cách ~220m (soft_conflict 100-500m) nhưng điểm vẫn cao -> đẩy review_queue, không vào Gold
    a = _rec("a", 10.8000, 106.7160)
    b = _rec("b", 10.8020, 106.7160)
    res = refine_and_cluster([a, b], match_threshold=0.70)
    assert res["gold_clusters"] == []
    assert len(res["review_queue"]) == 1
    assert "soft_conflict" in res["review_queue"][0]["reason"]