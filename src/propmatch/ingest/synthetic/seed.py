"""Module sinh bộ dữ liệu mẫu Synthetic Seed (500 tin gốc + nhân bản nhiễu) theo Proposal v4.1."""

import hashlib
import json
import random
import uuid
from datetime import datetime, timezone

from propmatch.common.s3 import ensure_bucket_exists, put_object
from propmatch.ingest.synthetic.noise import (
    perturb_address,
    perturb_area,
    perturb_coordinates,
    perturb_description,
    perturb_images,
    perturb_price,
    perturb_property_type,
)

# Danh sách phường/quận trung tâm TP.HCM kèm toạ độ tâm thực tế
LOCATIONS = [
    {
        "ward_id": 101,
        "ward_name": "Phường Bến Nghé",
        "district": "Quận 1",
        "streets": ["Lê Duẩn", "Nguyễn Du", "Đồng Khởi", "Nguyễn Huệ"],
        "lat": 10.7769,
        "lon": 106.7009,
    },
    {
        "ward_id": 102,
        "ward_name": "Phường Tân Định",
        "district": "Quận 1",
        "streets": ["Trần Quang Khải", "Đinh Tiên Hoàng", "Hai Bà Trưng"],
        "lat": 10.7908,
        "lon": 106.6912,
    },
    {
        "ward_id": 301,
        "ward_name": "Phường Võ Thị Sáu",
        "district": "Quận 3",
        "streets": ["Võ Thị Sáu", "Điện Biên Phủ", "Cách Mạng Tháng 8", "Nam Kỳ Khởi Nghĩa"],
        "lat": 10.7831,
        "lon": 106.6872,
    },
    {
        "ward_id": 2501,
        "ward_name": "Phường 25",
        "district": "Quận Bình Thạnh",
        "streets": ["Nguyễn Gia Trí", "Điện Biên Phủ", "Ung Văn Khiêm", "Xô Viết Nghệ Tĩnh"],
        "lat": 10.8035,
        "lon": 106.7161,
    },
    {
        "ward_id": 701,
        "ward_name": "Phường Tân Phong",
        "district": "Quận 7",
        "streets": ["Nguyễn Văn Linh", "Nguyễn Đức Cảnh", "Lê Văn Lương"],
        "lat": 10.7289,
        "lon": 106.7082,
    },
    {
        "ward_id": 901,
        "ward_name": "Phường Thảo Điền",
        "district": "TP. Thủ Đức",
        "streets": ["Xuân Thủy", "Quốc Hương", "Nguyễn Văn Hưởng", "Thảo Điền"],
        "lat": 10.8062,
        "lon": 106.7368,
    },
]

PROPERTY_TEMPLATES = [
    {
        "prop_type": "Căn hộ chung cư",
        "title_pattern": "Cho thuê căn hộ {bedroom}PN cao cấp tại {street}",
        "area_range": (35.0, 110.0),
        "price_per_m2_range": (180_000, 320_000),
    },
    {
        "prop_type": "Nhà riêng",
        "title_pattern": "Cho thuê nhà nguyên căn mặt tiền {street}, tiện kinh doanh",
        "area_range": (50.0, 180.0),
        "price_per_m2_range": (200_000, 450_000),
    },
    {
        "prop_type": "Phòng trọ",
        "title_pattern": "Phòng trọ mới xây full nội thất gần {street}",
        "area_range": (18.0, 35.0),
        "price_per_m2_range": (150_000, 250_000),
    },
]

SOURCES = ["chotot", "batdongsan", "mogi"]


def generate_seed_dataset(n_canonical: int = 250, duplicate_prob: float = 0.8) -> list[dict]:
    """Sinh bộ dữ liệu synthetic gồm n_canonical thực thể gốc và các bản ghi nhân bản có nhiễu.
    
    Tổng số tin sinh ra: ~450 - 500 tin.
    """
    random.seed(42)  # Giữ reproducibility
    listings = []

    for idx in range(n_canonical):
        canonical_uuid = str(uuid.UUID(int=random.getrandbits(128)))
        loc = random.choice(LOCATIONS)
        street = random.choice(loc["streets"])
        template = random.choice(PROPERTY_TEMPLATES)

        bedrooms = random.randint(1, 3)
        area_m2 = round(random.uniform(*template["area_range"]), 1)
        price_per_m2 = random.uniform(*template["price_per_m2_range"])
        base_price = round((area_m2 * price_per_m2) / 100_000) * 100_000  # Làm tròn đến 100k

        base_lat, base_lon = perturb_coordinates(loc["lat"], loc["lon"], 10.0, 50.0)
        base_title = template["title_pattern"].format(street=street, bedroom=bedrooms)
        base_desc = f"Vị trí đắc địa tại {street}, {loc['ward_name']}, {loc['district']}. Đầy đủ tiện ích."
        mock_images = [
            f"https://img.propmatch.internal/res/{idx}_{i}.jpg" for i in range(random.randint(2, 5))
        ]
        mock_hashes = [f"phash_{idx}_{i}" for i in range(len(mock_images))]

        # 1. Bản ghi gốc (Source A) — ghim timestamp cố định để replay/smoke_test idempotent 100%
        primary_source = random.choice(SOURCES)
        source_id = f"{primary_source}_{100000 + idx}"
        now_iso = "2026-01-15T00:00:00+00:00"

        root_record = {
            "canonical_ground_truth_id": canonical_uuid,
            "is_duplicate": False,
            "source_name": primary_source,
            "source_listing_id": source_id,
            "title": base_title,
            "url": f"https://{primary_source}.vn/listing/{source_id}",
            "price_vnd_raw": f"{base_price / 1_000_000:.1f} triệu/tháng",
            "price_vnd_per_month_truth": base_price,
            "area_m2": area_m2,
            "property_type": template["prop_type"],
            "ward_id": loc["ward_id"],
            "ward_name": loc["ward_name"],
            "district": loc["district"],
            "street_name": street,
            "address_text": f"{random.randint(1, 200)} {street}, {loc['ward_name']}, {loc['district']}",
            "latitude": base_lat,
            "longitude": base_lon,
            "image_urls": mock_images,
            "image_hashes": mock_hashes,
            "description": base_desc,
            "crawled_at": now_iso,
        }
        listings.append(root_record)

        # 2. Sinh các bản sao trùng lặp (Duplicates với 7 loại nhiễu)
        if random.random() < duplicate_prob:
            # Chọn 1 hoặc 2 sàn khác để đăng trùng
            other_sources = [s for s in SOURCES if s != primary_source]
            n_dupes = random.choice([1, 2])
            for d_idx, dup_source in enumerate(other_sources[:n_dupes]):
                dup_price_vnd, dup_price_raw = perturb_price(base_price)
                dup_lat, dup_lon = perturb_coordinates(base_lat, base_lon, 15.0, 75.0)
                dup_source_id = f"{dup_source}_{200000 + idx * 10 + d_idx}"

                dup_record = {
                    "canonical_ground_truth_id": canonical_uuid,
                    "is_duplicate": True,
                    "source_name": dup_source,
                    "source_listing_id": dup_source_id,
                    "title": perturb_description(base_title, ""),
                    "url": f"https://{dup_source}.vn/listing/{dup_source_id}",
                    "price_vnd_raw": dup_price_raw,
                    "price_vnd_per_month_truth": dup_price_vnd,
                    "area_m2": perturb_area(area_m2),
                    "property_type": perturb_property_type(template["prop_type"]),
                    "ward_id": loc["ward_id"],
                    "ward_name": loc["ward_name"],
                    "district": loc["district"],
                    "street_name": street,
                    "address_text": perturb_address(street, loc["ward_name"], loc["district"]),
                    "latitude": dup_lat,
                    "longitude": dup_lon,
                    "image_urls": perturb_images(mock_images),
                    "image_hashes": perturb_images(mock_hashes),
                    "description": perturb_description(base_title, base_desc),
                    "crawled_at": now_iso,
                }
                listings.append(dup_record)

    return listings


def save_synthetic_dataset(output_path: str = "data/seed/synthetic_seed.jsonl") -> str:
    """Sinh và ghi dữ liệu seed ra file cục bộ và upload lên MinIO raw bucket."""
    listings = generate_seed_dataset(n_canonical=250, duplicate_prob=0.85)
    
    # 1. Ghi ra file JSONL local
    import os
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    with open(output_path, "w", encoding="utf-8") as f:
        for item in listings:
            f.write(json.dumps(item, ensure_ascii=False) + "\n")

    # 2. Upload nguyên bản payload vào MinIO: s3://propmatch/raw/synthetic/seed.jsonl
    try:
        ensure_bucket_exists("propmatch")
        with open(output_path, "rb") as f:
            content = f.read()
        sha256 = hashlib.sha256(content).hexdigest()
        put_object("raw/synthetic/seed.jsonl", content)
        print(f"Uploaded {len(listings)} synthetic listings to MinIO raw/synthetic/seed.jsonl (SHA-256: {sha256[:10]}...)")
    except Exception as e:
        print(f"Notice: MinIO offline, saved locally to {output_path} ({len(listings)} records). Error: {e}")

    return output_path


if __name__ == "__main__":
    path = save_synthetic_dataset()
    print(f"Synthetic seed generation complete: {path}")

