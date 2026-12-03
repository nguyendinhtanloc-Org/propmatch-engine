import json
from pathlib import Path
import random
import time

import httpx

from propmatch.ingest.parsers.chotot import parse_chotot_ad

BASE_URL = "https://gateway.chotot.com/v1/public/ad-listing"
OUT_PATH = Path("data/raw/_probe/chotot_200.jsonl")
USER_AGENTS = [
    u.strip() for u in Path("config/user_agents.txt").read_text(encoding="utf-8").splitlines() if u.strip()
]


def fetch_200() -> list[dict]:
    records, seen = [], set()
    with httpx.Client(timeout=15.0) as client:
        for page in range(10):  # 10 trang x 20 = 200 tin
            params = {"cg": 1000, "limit": 20, "o": page * 20, "region_v2": 13000, "st": "u,h"}
            resp = client.get(BASE_URL, params=params, headers={"User-Agent": random.choice(USER_AGENTS)})
            resp.raise_for_status()
            for ad in resp.json().get("ads", []):
                rec = parse_chotot_ad(ad)
                if rec["source_listing_id"] and rec["source_listing_id"] not in seen:
                    seen.add(rec["source_listing_id"])
                    records.append(rec)
            time.sleep(2)
    OUT_PATH.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in records) + "\n", encoding="utf-8")
    return records


def report_coverage(records: list[dict]) -> None:
    n = len(records)
    pct = lambda c: f"{c}/{n} ({c / n * 100:.1f}%)" if n else "0/0"
    has_price = sum(bool(r["price_num"] or r["price_vnd_raw"]) for r in records)
    has_area = sum(bool(r["area_m2"]) for r in records)
    has_type = sum(bool(r["property_type"]) for r in records)
    has_addr = sum(bool(r["address_text"]) for r in records)
    has_geo = sum(r["latitude"] is not None and r["longitude"] is not None for r in records)
    has_img = sum(bool(r["image_urls"]) for r in records)
    joint = sum(
        bool(r["price_num"] or r["price_vnd_raw"]) and bool(r["area_m2"]) and bool(r["property_type"]) and bool(r["address_text"])
        for r in records
    )
    empty_street = sum(not (r["street_name"] and str(r["street_name"]).strip()) for r in records)

    print(f"\n=== FEASIBILITY GATE: CHOTOT (n={n}) ===")
    print(f"price coverage     (>=70%): {pct(has_price)}")
    print(f"area coverage      (>=70%): {pct(has_area)}")
    print(f"property type      (>=85%): {pct(has_type)}")
    print(f"address coverage   (>=60%): {pct(has_addr)}")
    print(f"usable geolocation (>=40%): {pct(has_geo)}")
    print(f"image availability (>=40%): {pct(has_img)}")
    print(f"joint coverage     (>=40%): {pct(joint)}")
    print(f"street_norm empty  (<=30%): {pct(empty_street)}")


if __name__ == "__main__":
    recs = fetch_200()
    report_coverage(recs)