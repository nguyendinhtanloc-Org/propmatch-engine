from datetime import datetime, timezone


def parse_chotot_ad(ad: dict) -> dict:
    """Trích các trường cốt lõi từ 1 bản ghi JSON của Chợ Tốt / Nhà Tốt."""
    list_id = str(ad.get("list_id") or ad.get("ad_id") or "")
    parts = [ad.get("street_name"), ad.get("ward_name"), ad.get("area_name")]
    address_text = ", ".join(p.strip() for p in parts if isinstance(p, str) and p.strip())

    images = ad.get("images") or []
    if not images and ad.get("image"):
        images = [ad["image"]]

    return {
        "source_name": "chotot",
        "source_listing_id": list_id,
        "title": ad.get("subject"),
        "url": f"https://www.nhatot.com/{list_id}.htm" if list_id else None,
        "price_vnd_raw": ad.get("price_string"),
        "price_num": ad.get("price"),
        "area_m2": ad.get("size"),
        "property_type": ad.get("category_name"),
        "ward_id": ad.get("ward"),
        "ward_name": ad.get("ward_name"),
        "district": ad.get("area_name"),
        "street_name": ad.get("street_name"),
        "address_text": address_text or None,
        "latitude": ad.get("latitude"),
        "longitude": ad.get("longitude"),
        "image_urls": images,
        "description": ad.get("body"),
        "crawled_at": datetime.now(timezone.utc).isoformat(),
    }