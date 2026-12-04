from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

GRACE_PERIOD = timedelta(hours=72)
MAX_MISSED_CYCLES = 3


@dataclass
class ListingState:
    status: str = "active"  # 'active' | 'suspected_removed' | 'removed'
    missed_cycles: int = 0
    suspected_since: datetime | None = None


def update_listing_state(
    prev: ListingState,
    *,
    seen_in_crawl: bool,
    http_status: int | None = None,
    banner: str | None = None,
    now: datetime | None = None,
) -> ListingState:
    """Cập nhật trạng thái tin theo tín hiệu HTTP/banner và quy tắc ân hạn 72h."""
    now = now or datetime.now(timezone.utc)
    banner_l = (banner or "").lower()

    # Tín hiệu xóa cứng
    if http_status in (404, 410) or "đã giao dịch" in banner_l or "đã cho thuê" in banner_l:
        return ListingState(status="removed", missed_cycles=prev.missed_cycles, suspected_since=prev.suspected_since)

    # Tin xuất hiện lại bình thường (không có banner hết hạn) -> hoàn nguyên về active
    if seen_in_crawl and "hết hạn" not in banner_l:
        return ListingState(status="active", missed_cycles=0, suspected_since=None)

    # Vắng mặt hoặc có banner "Tin đã hết hạn" -> suspected_removed, đếm chu kỳ + 72h
    missed = prev.missed_cycles + (0 if seen_in_crawl else 1)
    since = prev.suspected_since or now
    if missed >= MAX_MISSED_CYCLES and (now - since) >= GRACE_PERIOD:
        return ListingState(status="removed", missed_cycles=missed, suspected_since=since)

    return ListingState(status="suspected_removed", missed_cycles=missed, suspected_since=since)