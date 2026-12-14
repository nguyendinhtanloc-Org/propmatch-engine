import pytest

from propmatch.silver.price import normalize_price
from propmatch.silver.address import normalize_street
from propmatch.silver.geo import validate_coordinates


@pytest.mark.parametrize(
    ("raw", "num", "expected"),
    [
        ("4,8 triệu/tháng", None, (4_800_000.0, True, False)),
        ("180.0 triệu/năm", None, (15_000_000.0, True, False)),
        ("15,000,000 đ/tháng", None, (15_000_000.0, True, False)),
        ("15 tr/tháng", None, (15_000_000.0, True, False)),
        ("3 triệu 300 nghìn/tháng", None, (3_300_000.0, True, False)),
        ("5 triệu / 1 tháng", None, (5_000_000.0, True, False)),
        ("Thỏa thuận", None, (None, False, False)),
        ("Thỏa thuận", 6_500_000, (6_500_000.0, True, False)),
        ("15 tỷ/tháng", None, (15_000_000_000.0, True, True)),
    ],
)
def test_normalize_price(raw, num, expected):
    assert normalize_price(raw, num) == expected

@pytest.mark.parametrize(
    ("street", "addr", "expected"),
    [
        ("Đường Nguyễn Thị Định", None, "nguyễn thị định"),
        (None, "123 Đường D2, P.25, Q. Bình Thạnh", "nguyễn gia trí"),
        (None, "P.25, Q. Bình Thạnh (Đường D2)", "nguyễn gia trí"),
        ("Mặt tiền CMT8", None, "cách mạng tháng 8"),
        ("Đ. Võ Thị Sáu", None, "võ thị sáu"),
        (None, None, None),
    ],
)
def test_normalize_street(street, addr, expected):
    assert normalize_street(street, addr) == expected


@pytest.mark.parametrize(
    ("lat", "lon", "centroid", "expected"),
    [
        (10.7769, 106.7009, False, (10.7769, 106.7009, "high_confidence")),
        (10.7769, 106.7009, True, (10.7769, 106.7009, "ward_centroid")),
        (106.7009, 10.7769, False, (None, None, "unknown")),  # bị đảo lon/lat
        (0.0, 0.0, False, (None, None, "unknown")),
        (None, 106.7009, False, (None, None, "unknown")),
    ],
)
def test_validate_coordinates(lat, lon, centroid, expected):
    assert validate_coordinates(lat, lon, centroid) == expected