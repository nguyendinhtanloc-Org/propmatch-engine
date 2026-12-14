import re

MIN_MONTHLY_VND = 500_000.0
MAX_MONTHLY_VND = 500_000_000.0

_UNIT_MULT = {
    "tỷ": 1_000_000_000, "ty": 1_000_000_000,
    "triệu": 1_000_000, "trieu": 1_000_000, "tr": 1_000_000,
    "nghìn": 1_000, "ngàn": 1_000, "ngan": 1_000, "k": 1_000,
    "đ": 1, "vnd": 1,
}
_TERM_RE = re.compile(
    r"(\d+(?:[.,]\d+)*)\s*(tỷ|ty|triệu|trieu|tr(?=\b|/)|nghìn|ngàn|ngan|k\b|đ|vnd)?"
)


def _parse_number(raw_num: str) -> float:
    """Phân biệt dấu phân cách hàng nghìn (15,000,000 / 4.800.000) vs thập phân (4,8 / 15.5)."""
    if re.fullmatch(r"\d{1,3}(?:,\d{3})+", raw_num):
        return float(raw_num.replace(",", ""))
    if re.fullmatch(r"\d{1,3}(?:\.\d{3})+", raw_num):
        return float(raw_num.replace(".", ""))
    return float(raw_num.replace(",", "."))


def normalize_price(
    price_raw: str | None,
    price_num: float | int | None = None,
) -> tuple[float | None, bool, bool]:
    """Chuẩn hóa giá thuê về (price_vnd_per_month, price_normalization_ok, price_period_suspect)."""
    value: float | None = None

    if price_raw and isinstance(price_raw, str):
        text = price_raw.strip().lower()
        terms = _TERM_RE.findall(text)
        
        if terms:
            has_unit = any(u for _, u in terms)
            active_terms = [(n, u) for n, u in terms if u] if has_unit else terms
            amount = sum(_parse_number(n) * _UNIT_MULT.get(u, 1) for n, u in active_terms)
            if "năm" in text or "/nam" in text:
                amount /= 12.0
            elif "ngày" in text or "/ngay" in text:
                amount *= 30.0
            if amount > 0:
                value = round(amount, 2)

    if value is None and price_num is not None and float(price_num) > 0:
        value = round(float(price_num), 2)

    if value is None:
        return None, False, False

    suspect = value < MIN_MONTHLY_VND or value > MAX_MONTHLY_VND
    return value, True, suspect