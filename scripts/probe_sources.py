from pathlib import Path
import random
import time

import httpx

PROBE_DIR = Path("data/raw/_probe")
PROBE_DIR.mkdir(parents=True, exist_ok=True)

USER_AGENTS = [
    line.strip()
    for line in Path("config/user_agents.txt").read_text(encoding="utf-8").splitlines()
    if line.strip()
]

TARGETS = [
    ("chotot_robots", "https://www.nhatot.com/robots.txt", "txt"),
    ("chotot_api", "https://gateway.chotot.com/v1/public/ad-listing?cg=1000&limit=20&region_v2=13000&st=u,h", "json"),
    ("mogi_robots", "https://mogi.vn/robots.txt", "txt"),
    ("mogi", "https://mogi.vn/ho-chi-minh/thue-nha-dat", "html"),
    ("bds_robots", "https://batdongsan.com.vn/robots.txt", "txt"),
    ("batdongsan", "https://batdongsan.com.vn/cho-thue-nha-dat-tp-hcm", "html"),
]

ANTIBOT_MARKERS = ("cloudflare", "just a moment", "datadome", "captcha", "access denied")


def probe() -> None:
    with httpx.Client(timeout=15.0, follow_redirects=True) as client:
        for name, url, ext in TARGETS:
            headers = {"User-Agent": random.choice(USER_AGENTS)}
            try:
                resp = client.get(url, headers=headers)
                out_file = PROBE_DIR / f"{name}.{ext}"
                out_file.write_bytes(resp.content)

                snippet = resp.text[:4000].lower()
                blocked = [m for m in ANTIBOT_MARKERS if m in snippet]
                ctype = resp.headers.get("content-type", "").split(";")[0]
                print(
                    f"{name:15s} | HTTP {resp.status_code} | {len(resp.content)/1024:6.1f} KB "
                    f"| {ctype:18s} | blocked={blocked or 'NO'}"
                )
            except httpx.HTTPError as exc:
                print(f"{name:15s} | ERROR: {exc}")
            time.sleep(2)


if __name__ == "__main__":
    probe()