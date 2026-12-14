from datetime import datetime, timedelta, timezone

from propmatch.ingest.checkpoint import load_checkpoint, save_checkpoint
from propmatch.ingest.state import ListingState, update_listing_state


def test_checkpoint_save_and_load_roundtrip():
    assert load_checkpoint("_nonexistent_source_xyz") == (-1, set())

    key = save_checkpoint("_test_src", last_page=3, seen_ids={"b", "a"})
    assert key == "raw/_checkpoints/_test_src_checkpoint.json"
    assert load_checkpoint("_test_src") == (3, {"a", "b"})


def test_state_hard_remove_on_404_or_rented_banner():
    s0 = ListingState()
    assert update_listing_state(s0, seen_in_crawl=False, http_status=404).status == "removed"
    assert update_listing_state(s0, seen_in_crawl=True, banner="Tin đã cho thuê").status == "removed"


def test_state_grace_period_recovers_within_72h():
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    s1 = update_listing_state(ListingState(), seen_in_crawl=False, now=t0)
    assert s1.status == "suspected_removed"
    assert s1.missed_cycles == 1

    # Thấy lại sau 24h -> hoàn nguyên về active
    s2 = update_listing_state(s1, seen_in_crawl=True, now=t0 + timedelta(hours=24))
    assert s2.status == "active"
    assert s2.missed_cycles == 0
    assert s2.suspected_since is None


def test_state_removes_only_after_3_cycles_and_72h():
    t0 = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    s = ListingState()
    s = update_listing_state(s, seen_in_crawl=False, now=t0)
    s = update_listing_state(s, seen_in_crawl=False, now=t0 + timedelta(hours=24))
    # Đủ 3 chu kỳ nhưng mới 48h (< 72h) -> vẫn giữ suspected_removed
    s = update_listing_state(s, seen_in_crawl=False, now=t0 + timedelta(hours=48))
    assert s.status == "suspected_removed"
    assert s.missed_cycles == 3

    # Qua mốc 72h -> chuyển hẳn sang removed
    s = update_listing_state(s, seen_in_crawl=False, now=t0 + timedelta(hours=72))
    assert s.status == "removed"