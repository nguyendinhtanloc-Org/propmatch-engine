import math
import re

WEIGHTS = {
    "text": 0.30,
    "geo": 0.25,
    "area": 0.20,
    "image": 0.15,
}
MIN_WEIGHT_SUM = 0.50
MIN_FEATURES = 2

_TOKEN_RE = re.compile(r"[^\W_]+", re.UNICODE)
_BRACKET_TAG_RE = re.compile(r"\[[^\]]*\]")


def haversine_meters(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Khoảng cách mặt cầu (mét) giữa 2 tọa độ WGS84."""
    r = 6_371_000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def extract_lat_lon(rec: dict) -> tuple[float, float] | None:
    """Lấy (lat, lon) từ dict có sẵn latitude/longitude hoặc từ cột geometry GeoParquet."""
    if rec.get("geo_confidence") == "unknown":
        return None
    lat, lon = rec.get("latitude"), rec.get("longitude")
    if lat is not None and lon is not None:
        return float(lat), float(lon)
    geom = rec.get("geometry")
    if geom is not None and not getattr(geom, "is_empty", True):
        return float(geom.y), float(geom.x)
    return None


def _text_similarity(rec_a: dict, rec_b: dict) -> float | None:
    def tokens(r: dict) -> set[str]:
        raw = f"{r.get('title') or ''} {r.get('street_norm') or ''}"
        cleaned = _BRACKET_TAG_RE.sub(" ", raw).lower()
        return set(_TOKEN_RE.findall(cleaned))

    ta, tb = tokens(rec_a), tokens(rec_b)
    if not ta or not tb:
        return None
    # Dice coefficient chịu nhiễu tốt hơn Jaccard khi 1 bên bị chèn thêm vài từ khóa môi giới
    return (2.0 * len(ta & tb)) / (len(ta) + len(tb))


def _geo_similarity(rec_a: dict, rec_b: dict) -> tuple[float | None, float | None]:
    ca, cb = extract_lat_lon(rec_a), extract_lat_lon(rec_b)
    if ca is None or cb is None:
        return None, None
    dist_m = haversine_meters(ca[0], ca[1], cb[0], cb[1])
    return math.exp(-dist_m / 200.0), dist_m


def _area_similarity(rec_a: dict, rec_b: dict) -> float | None:
    a, b = rec_a.get("area_m2"), rec_b.get("area_m2")
    if a is None or b is None or a <= 0 or b <= 0:
        return None
    return 1.0 - abs(float(a) - float(b)) / max(float(a), float(b))


def _image_similarity(rec_a: dict, rec_b: dict) -> float | None:
    ia = set(rec_a.get("image_hashes") or [])
    ib = set(rec_b.get("image_hashes") or [])
    if not ia or not ib:
        return None
    return len(ia & ib) / min(len(ia), len(ib))


def score_pair(rec_a: dict, rec_b: dict, min_weight_sum: float = MIN_WEIGHT_SUM) -> dict:
    """Tính điểm tương đồng theo mẫu số động F(A, B) và kiểm tra Minimum Evidence."""
    features: dict[str, float] = {}

    s_text = _text_similarity(rec_a, rec_b)
    if s_text is not None:
        features["text"] = round(s_text, 4)

    s_geo, dist_m = _geo_similarity(rec_a, rec_b)
    if s_geo is not None:
        features["geo"] = round(s_geo, 4)

    s_area = _area_similarity(rec_a, rec_b)
    if s_area is not None:
        features["area"] = round(s_area, 4)

    s_img = _image_similarity(rec_a, rec_b)
    if s_img is not None:
        features["image"] = round(s_img, 4)

    weight_sum = round(sum(WEIGHTS[k] for k in features), 4)
    if len(features) < MIN_FEATURES or weight_sum < min_weight_sum:
        return {
            "score": None,
            "status": "insufficient_evidence",
            "available_weight_sum": weight_sum,
            "distance_meters": round(dist_m, 2) if dist_m is not None else None,
            "features": features,
        }

    weighted_sum = sum(WEIGHTS[k] * v for k, v in features.items())
    return {
        "score": round(weighted_sum / weight_sum, 4),
        "status": "scored",
        "available_weight_sum": weight_sum,
        "distance_meters": round(dist_m, 2) if dist_m is not None else None,
        "features": features,
    }