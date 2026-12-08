from propmatch.er.buckets import area_buckets, price_buckets
from propmatch.er.blocking import generate_candidate_pairs

def test_area_bucket_overlap_across_boundary():
    # 29 m2 và 30.5 m2 phải dùng chung ít nhất 1 bucket (a2)
    b1 = area_buckets(29.0)
    b2 = area_buckets(30.5)
    assert set(b1) & set(b2) == {"a2"}
    assert area_buckets(95.0) == ["a4"]
    assert area_buckets(None) == []
    assert area_buckets(0.0) == []


def test_price_bucket_overlap_across_boundary():
    # 4.9 triệu và 5.1 triệu phải dùng chung ít nhất 1 bucket (p1)
    b1 = price_buckets(4_900_000.0)
    b2 = price_buckets(5_100_000.0)
    assert set(b1) & set(b2) == {"p1"}
    assert price_buckets(60_000_000.0) == ["p4"]
    assert price_buckets(None) == []

def test_pass2_catches_area_boundary_even_without_ward():
    recs = [
        {"observation_id": "b", "ward_id": None, "property_type": "Phòng trọ", "street_norm": "nguyễn gia trí", "area_m2": 29.0, "price_vnd_per_month": 4_000_000},
        {"observation_id": "a", "ward_id": 2501, "property_type": "Căn hộ mini", "street_norm": "nguyễn gia trí", "area_m2": 30.5, "price_vnd_per_month": 4_200_000},
    ]
    pairs, stats = generate_candidate_pairs(recs)
    assert ("a", "b") in pairs
    assert stats["n_unique_pairs"] == 1


def test_pass3_catches_price_boundary_without_street():
    recs = [
        {"observation_id": "id2", "ward_id": 101, "property_type": "A", "street_norm": None, "area_m2": None, "price_vnd_per_month": 4_900_000},
        {"observation_id": "id1", "ward_id": 101, "property_type": "B", "street_norm": None, "area_m2": None, "price_vnd_per_month": 5_100_000},
    ]
    pairs, _ = generate_candidate_pairs(recs)
    assert ("id1", "id2") in pairs


def test_subblock_limiter_subdivides_oversized_block():
    recs = [
        {
            "observation_id": f"obs_{i:04d}",
            "ward_id": 101,
            "property_type": "Căn hộ",
            "street_norm": f"street_{i % 5}",
            "area_m2": 25.0 + (i % 4) * 20.0,
            "price_vnd_per_month": (4.0 + (i % 4) * 8.0) * 1_000_000,
        }
        for i in range(120)
    ]
    pairs, stats = generate_candidate_pairs(recs, subblock_limit=50)
    assert stats["n_blocks_subdivided"] >= 1
    assert all(a < b for a, b in pairs)