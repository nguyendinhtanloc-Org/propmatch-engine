VN_LAT_MIN, VN_LAT_MAX = 8.0, 23.5
VN_LON_MIN, VN_LON_MAX = 102.0, 110.0


def validate_coordinates(
    lat: float | None,
    lon: float | None,
    is_ward_centroid: bool = False,
) -> tuple[float | None, float | None, str]:
    """Kiểm tra tọa độ nằm trong phạm vi Việt Nam và gắn mức geo_confidence."""
    if lat is None or lon is None:
        return None, None, "unknown"
    try:
        lat_f, lon_f = float(lat), float(lon)
    except (TypeError, ValueError):
        return None, None, "unknown"

    if not (VN_LAT_MIN <= lat_f <= VN_LAT_MAX and VN_LON_MIN <= lon_f <= VN_LON_MAX):
        return None, None, "unknown"

    confidence = "ward_centroid" if is_ward_centroid else "high_confidence"
    return lat_f, lon_f, confidence