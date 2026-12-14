from bisect import bisect_right

# 5 mức diện tích (m2): <20, 20-30, 30-50, 50-80, >=80
AREA_EDGES = (20.0, 30.0, 50.0, 80.0)
# 5 mức giá (triệu VNĐ/tháng): <5, 5-10, 10-20, 20-50, >=50
PRICE_MILLION_EDGES = (5.0, 10.0, 20.0, 50.0)


def _overlapping_buckets(
    value: float | None,
    edges: tuple[float, ...],
    prefix: str,
    margin: float = 0.15,
) -> list[str]:
    if value is None or value <= 0:
        return []
    idx = bisect_right(edges, value)
    buckets = [f"{prefix}{idx}"]

    if idx < len(edges) and value >= edges[idx] * (1.0 - margin):
        buckets.append(f"{prefix}{idx + 1}")
        
    return buckets


def area_buckets(area_m2: float | None) -> list[str]:
    """Trả về [bucket chính, bucket liền kề bên phải] cho diện tích (m2)."""
    return _overlapping_buckets(area_m2, AREA_EDGES, "a")


def price_buckets(price_vnd_per_month: float | None) -> list[str]:
    """Trả về [bucket chính, bucket liền kề bên phải] cho giá thuê (VNĐ/tháng)."""
    if price_vnd_per_month is None or price_vnd_per_month <= 0:
        return []
    return _overlapping_buckets(price_vnd_per_month / 1_000_000.0, PRICE_MILLION_EDGES, "p")