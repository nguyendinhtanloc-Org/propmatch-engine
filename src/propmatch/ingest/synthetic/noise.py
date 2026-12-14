"""Module mô phỏng 7 loại nhiễu thực tế cho Synthetic Seed Dataset theo Proposal v4.1."""

import math
import random

# Danh mục viết tắt và tên đường tương đương thực tế tại TP.HCM
STREET_SYNONYMS = {
    "Nguyễn Gia Trí": ["Đường D2", "D2", "Nguyễn Gia Trí"],
    "Võ Thị Sáu": ["VTS", "Võ Thị Sáu", "Đ. Võ Thị Sáu"],
    "Điện Biên Phủ": ["ĐBP", "Điện Biên Phủ", "Đ. Điện Biên Phủ"],
    "Cách Mạng Tháng 8": ["CMT8", "Cách Mạng Tháng Tám", "Đường CMT8"],
    "Nguyễn Thị Minh Khai": ["NTMK", "Nguyễn Thị M.Khai", "Nguyễn T Minh Khai"],
}

PROP_TYPE_SYNONYMS = {
    "Căn hộ chung cư": ["Căn hộ", "Chung cư", "Căn hộ cao cấp", "Căn hộ mini"],
    "Nhà riêng": ["Nhà nguyên căn", "Nhà phố", "Nhà riêng", "Nhà hẻm"],
    "Phòng trọ": ["Phòng trọ cao cấp", "Phòng trọ sinh viên", "Phòng cho thuê"],
}


def perturb_area(area_m2: float) -> float:
    """Nhiễu 1: Lệch diện tích từ 3% đến 7% do làm tròn hoặc trừ tường/ban công."""
    delta_percent = random.uniform(0.03, 0.07) * random.choice([-1, 1])
    new_area = area_m2 * (1 + delta_percent)
    return round(new_area, 1)


def perturb_price(price_vnd_per_month: float) -> tuple[float, str]:
    """Nhiễu 2: Trộn kỳ hạn giá và định dạng văn bản (triệu/tháng, triệu/năm, tỷ/tháng)."""
    million_vnd = price_vnd_per_month / 1_000_000

    format_choice = random.choice([
        "trieu_thang",
        "trieu_nam",
        "tr_th",
        "dong_thang",
        "viet_tat",
    ])

    if format_choice == "trieu_thang":
        return price_vnd_per_month, f"{million_vnd:.1f} triệu/tháng"
    elif format_choice == "trieu_nam":
        # Nhân 12 tháng
        return price_vnd_per_month, f"{million_vnd * 12:.1f} triệu/năm"
    elif format_choice == "tr_th":
        return price_vnd_per_month, f"{million_vnd:g} tr/tháng"
    elif format_choice == "dong_thang":
        return price_vnd_per_month, f"{int(price_vnd_per_month):,} đ/tháng"
    else:
        return price_vnd_per_month, f"{million_vnd:g} triệu"


def perturb_address(street: str, ward: str, district: str) -> str:
    """Nhiễu 3: Viết tắt, đảo thứ tự, dùng tên đường cũ/mới."""
    # Thay thế tên đường nếu có synonym
    chosen_street = street
    for canonical_name, variants in STREET_SYNONYMS.items():
        if canonical_name.lower() in street.lower():
            chosen_street = random.choice(variants)
            break

    # Viết tắt Phường/Quận
    w = ward.replace("Phường", "P.").replace("phường", "P.") if random.random() < 0.5 else ward
    d = district.replace("Quận", "Q.").replace("quận", "Q.") if random.random() < 0.5 else district

    order = random.choice([1, 2, 3])
    if order == 1:
        return f"{chosen_street}, {w}, {d}"
    elif order == 2:
        return f"{w}, {d} ({chosen_street})"
    else:
        return f"Mặt tiền {chosen_street}, {d}, {w}"


def perturb_coordinates(lat: float, lon: float, min_meters: float = 10.0, max_meters: float = 80.0) -> tuple[float, float]:
    """Nhiễu 4: Lệch tọa độ trong bán kính 10m - 80m (đặc thù GPS nhà hẻm tại VN)."""
    dist_meters = random.uniform(min_meters, max_meters)
    angle = random.uniform(0, 2 * math.pi)

    # 1 độ vĩ độ ~ 111,320m
    # 1 độ kinh độ ~ 111,320m * cos(lat)
    delta_lat = (dist_meters * math.cos(angle)) / 111_320.0
    delta_lon = (dist_meters * math.sin(angle)) / (111_320.0 * math.cos(math.radians(lat)))

    return round(lat + delta_lat, 6), round(lon + delta_lon, 6)


def perturb_property_type(prop_type: str) -> str:
    """Nhiễu 5: Lệch loại hình bất động sản giữa các sàn."""
    for canonical_type, variants in PROP_TYPE_SYNONYMS.items():
        if canonical_type.lower() in prop_type.lower():
            return random.choice(variants)
    return prop_type


def perturb_description(title: str, base_desc: str) -> str:
    """Nhiễu 6: Cắt ngắn mô tả, thêm từ khóa môi giới/chính chủ."""
    broker_tags = [
        "Chính chủ cần cho thuê gấp",
        "Miễn trung gian, môi giới xin đừng gọi",
        "Hoa hồng 1 tháng cho anh em môi giới",
        "Hỗ trợ xem nhà 24/7",
        "Khu dân trí cao, an ninh tốt",
    ]
    tag = random.choice(broker_tags)
    return f"[{tag}] {title}. {base_desc}"


def perturb_images(image_urls: list[str]) -> list[str]:
    """Nhiễu 7: Xáo trộn thứ tự ảnh, giả lập trùng lặp ảnh."""
    if not image_urls:
        return []
    shuffled = image_urls.copy()
    random.shuffle(shuffled)
    # Lấy mẫu ngẫu nhiên từ 2 đến toàn bộ ảnh
    k = max(1, min(len(shuffled), random.randint(2, len(shuffled))))
    return shuffled[:k]

