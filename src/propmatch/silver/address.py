import re

STREET_SYNONYMS = {
    "d2": "nguyễn gia trí",
    "vts": "võ thị sáu",
    "đbp": "điện biên phủ",
    "cmt8": "cách mạng tháng 8",
    "cách mạng tháng tám": "cách mạng tháng 8",
    "ntmk": "nguyễn thị minh khai",
    "nguyễn thị m.khai": "nguyễn thị minh khai",
    "nguyễn t minh khai": "nguyễn thị minh khai",
}

_PREFIX_RE = re.compile(
    r"^(?:mặt\s+tiền\s+|hẻm\s+[\w/]+\s+|số\s+[\w/]+\s+|\d+[\w/]*\s+|đường\s+|đ\.\s*)+",
    re.IGNORECASE,
)
_WARD_DIST_RE = re.compile(r"^(?:phường|p\.|quận|q\.|tp\.|thành\s+phố)\b", re.IGNORECASE)


def normalize_street(street_name: str | None, address_text: str | None = None) -> str | None:
    """Chuẩn hóa tên đường về chữ thường, bỏ số nhà/tiền tố và quy về tên đường chuẩn."""
    candidate = street_name.strip() if isinstance(street_name, str) and street_name.strip() else None

    if not candidate and isinstance(address_text, str) and address_text.strip():
        text = address_text.strip()
        first_part = text.split(",", 1)[0].strip()
        # Nếu phần đầu là Phường/Quận (VD: "P.25, Q.BT (Đường D2)"), lấy phần trong ngoặc
        if _WARD_DIST_RE.match(first_part):
            paren = re.search(r"\(([^)]+)\)", text)
            candidate = paren.group(1).strip() if paren else None
        else:
            candidate = first_part

    if not candidate:
        return None

    cleaned = _PREFIX_RE.sub("", candidate).strip().lower()
    cleaned = re.sub(r"\s+", " ", cleaned)
    if not cleaned:
        return None

    return STREET_SYNONYMS.get(cleaned, cleaned)