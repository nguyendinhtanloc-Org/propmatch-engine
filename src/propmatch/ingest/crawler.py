import json
import logging
from pathlib import Path
import random
import time

import httpx

from propmatch.common.config import get_settings
from propmatch.common.s3 import ensure_bucket_exists, make_raw_batch_key, put_object
from propmatch.ingest.checkpoint import load_checkpoint, save_checkpoint
from propmatch.ingest.parsers.chotot import parse_chotot_ad
from propmatch.ingest.parsers.mogi import parse_mogi_page
from propmatch.ingest.queue import publish_listings

logger = logging.getLogger("propmatch.ingest.crawler")


def _load_user_agents(path: str) -> list[str]:
    p = Path(path)
    if not p.exists():
        p = Path("/app") / path
    return [line.strip() for line in p.read_text(encoding="utf-8").splitlines() if line.strip()]


def _get_with_retry(client: httpx.Client, url: str, user_agents: list[str], params: dict | None = None) -> httpx.Response:
    s = get_settings()
    last_exc: Exception | None = None
    for attempt in range(s.crawl_max_retries):
        try:
            resp = client.get(url, params=params, headers={"User-Agent": random.choice(user_agents)})
            resp.raise_for_status()
            return resp
        except httpx.HTTPError as exc:
            last_exc = exc
            wait = (2 ** attempt) + random.uniform(0, 1)
            time.sleep(wait)
    raise RuntimeError(f"Failed after {s.crawl_max_retries} retries: {url}") from last_exc


def _fetch_chotot_page(client: httpx.Client, page: int, uas: list[str]) -> list[dict]:
    url = "https://gateway.chotot.com/v1/public/ad-listing"
    params = {"cg": 1000, "limit": 20, "o": page * 20, "region_v2": 13000, "st": "u,h"}
    ads = _get_with_retry(client, url, uas, params=params).json().get("ads", [])
    return [parse_chotot_ad(ad) for ad in ads]


def _fetch_mogi_page(client: httpx.Client, page: int, uas: list[str]) -> list[dict]:
    url = "https://mogi.vn/ho-chi-minh/thue-nha-dat"
    html_text = _get_with_retry(client, url, uas, params={"cp": page + 1}).text
    return parse_mogi_page(html_text)


SOURCES = {
    "chotot": _fetch_chotot_page,
    "mogi": _fetch_mogi_page,
}


def crawl_source(source: str, max_pages: int = 3, resume: bool = True, use_queue: bool = True) -> dict:
    """Crawl 1 nguồn theo trang, lưu checkpoint atomic sau mỗi trang và đẩy raw JSONL lên MinIO."""
    if source not in SOURCES:
        raise ValueError(f"Unsupported source: {source}. Choose from {list(SOURCES)}")

    s = get_settings()
    uas = _load_user_agents(s.crawl_user_agents_file)
    last_page, seen_ids = load_checkpoint(source) if resume else (-1, set())
    start_page = last_page + 1
    batch: list[dict] = []

    with httpx.Client(timeout=15.0, follow_redirects=True) as client:
        for page in range(start_page, max_pages):
            records = SOURCES[source](client, page, uas)
            for rec in records:
                lid = rec.get("source_listing_id")
                if lid and lid not in seen_ids:
                    seen_ids.add(lid)
                    batch.append(rec)
            save_checkpoint(source, last_page=page, seen_ids=seen_ids)
            time.sleep(s.crawl_rate_limit_seconds)

    raw_key = None
    published = 0
    fallback_direct = False

    if batch:
        if use_queue:
            try:
                pub = publish_listings(source, batch)
                published = pub["n_published"]
            except Exception as exc:
                logger.warning("Redpanda publish failed for %s (%s); falling back to direct MinIO write", source, exc)
                fallback_direct = True
        if not use_queue or fallback_direct:
            raw_key = make_raw_batch_key(source)
            body = "\n".join(json.dumps(r, ensure_ascii=False) for r in batch) + "\n"
            ensure_bucket_exists()
            put_object(raw_key, body)

    return {
        "source": source,
        "start_page": start_page,
        "max_pages": max_pages,
        "n_new": len(batch),
        "n_published": published,
        "raw_key": raw_key,
        "fallback_direct": fallback_direct,
    }