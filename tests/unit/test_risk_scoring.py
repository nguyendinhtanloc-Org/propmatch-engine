from propmatch.risk.scoring import score_listings


def _make_listing(idx: int, price: float, ward_id: int = 2501, area: float = 55.0) -> dict:
    return {
        "canonical_listing_id": f"cid_{idx:03d}",
        "property_type": "Căn hộ chung cư",
        "ward_id": ward_id,
        "canonical_area_m2": area,
        "canonical_price_median": price,
        "effective_from": "2026-12-01T00:00:00+00:00",
    }


def test_small_group_triggers_fallback():
    """Nhóm < 20 mẫu phải gắn risk_score_fallback=True và không tự suy diễn điểm."""
    recs = [_make_listing(i, 10_000_000.0 + i * 200_000.0) for i in range(10)]
    out = score_listings(recs)
    assert len(out) == 10
    assert all(r["risk_score_fallback"] is True for r in out)
    assert all(r["robust_z_score"] is None for r in out)
    assert all(r["risk_flag"] == "insufficient_sample" for r in out)


def test_large_group_flags_underpriced_and_overpriced_outliers():
    """Nhóm >= 20 mẫu bắt đúng tin quá rẻ (underpriced) và quá đắt (overpriced)."""
    recs = [_make_listing(i, 10_000_000.0 + (i % 5) * 400_000.0) for i in range(20)]
    recs.append(_make_listing(900, 1_500_000.0))   # quá rẻ bất thường
    recs.append(_make_listing(901, 80_000_000.0))  # quá đắt bất thường

    out = {r["canonical_listing_id"]: r for r in score_listings(recs)}
    assert out["cid_000"]["risk_score_fallback"] is False
    assert out["cid_000"]["risk_flag"] == "normal"
    assert out["cid_900"]["risk_flag"] == "underpriced_anomaly"
    assert out["cid_900"]["iqr_outlier"] is True
    assert out["cid_901"]["risk_flag"] == "overpriced_anomaly"
    assert out["cid_901"]["iqr_outlier"] is True


def test_zero_mad_does_not_divide_by_zero():
    """Khi toàn bộ nhóm có cùng 1 mức giá (MAD = 0), không lỗi chia cho 0."""
    recs = [_make_listing(i, 12_000_000.0) for i in range(20)]
    out = score_listings(recs)
    assert all(r["risk_score_fallback"] is False for r in out)
    assert all(r["robust_z_score"] == 0.0 for r in out)
    assert all(r["risk_flag"] == "normal" for r in out)
