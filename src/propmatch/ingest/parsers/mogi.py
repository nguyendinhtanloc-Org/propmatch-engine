from datetime import datetime, timezone
import re

from lxml import html


def _infer_property_type(url: str) -> str:
    u = url.lower()
    if "phong-tro" in u:
        return "Phòng trọ"
    if "can-ho" in u or "chung-cu" in u:
        return "Căn hộ chung cư"
    if "nha-mat-tien" in u or "nha-hem" in u or "thue-nha" in u:
        return "Nhà riêng"
    if "mat-bang" in u or "van-phong" in u:
        return "Mặt bằng / Văn phòng"
    return "Bất động sản cho thuê"


def _parse_area(card) -> float | None:
    for li in card.xpath('.//ul[contains(@class,"prop-attr")]/li'):
        txt = li.text_content().strip().lower()
        if "m" in txt:
            m = re.search(r"\d+(?:[.,]\d+)?", txt)
            if m:
                return float(m.group(0).replace(",", "."))
    return None


def _parse_image(card) -> list[str]:
    for attr in ("@srcset", "@data-src", "@src"):
        vals = card.xpath(f'.//div[contains(@class,"prop-img")]//img/{attr}')
        if vals and vals[0].strip():
            first_url = vals[0].strip().split(",")[0].strip().split()[0]
            if first_url.startswith("http"):
                return [first_url]
    return []


def parse_mogi_page(html_text: str) -> list[dict]:
    """Parse 1 trang danh sách Mogi thành danh sách Raw listing chuẩn."""
    doc = html.fromstring(html_text)
    now_iso = datetime.now(timezone.utc).isoformat()
    records: list[dict] = []

    for card in doc.xpath('//ul[contains(@class,"props")]/li'):
        hrefs = card.xpath('.//a[contains(@class,"link-overlay")]/@href')
        titles = card.xpath('.//h2[contains(@class,"prop-title")]/text()')
        if not hrefs or not titles:
            continue

        url = hrefs[0].strip()
        fav_ids = card.xpath('.//div[contains(@class,"prop-favorite")]/@id')
        id_match = re.search(r"-id(\d+)", url)
        listing_id = (fav_ids[0].strip() if fav_ids else None) or (id_match.group(1) if id_match else "")
        if not listing_id:
            continue

        addrs = card.xpath('.//div[contains(@class,"prop-addr")]/text()')
        address_text = addrs[0].strip() if addrs else None
        district = address_text.split(",")[0].strip() if address_text else None
        prices = card.xpath('.//div[contains(@class,"price")]/text()')
        price_raw = prices[0].strip() if prices else None

        records.append({
            "source_name": "mogi",
            "source_listing_id": listing_id,
            "title": titles[0].strip(),
            "url": url,
            "price_vnd_raw": price_raw,
            "price_num": None,
            "area_m2": _parse_area(card),
            "property_type": _infer_property_type(url),
            "ward_id": None,
            "ward_name": None,
            "district": district,
            "street_name": None,
            "address_text": address_text,
            "latitude": None,
            "longitude": None,
            "image_urls": _parse_image(card),
            "description": None,
            "crawled_at": now_iso,
        })
    return records