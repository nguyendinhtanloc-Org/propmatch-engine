from datetime import datetime
from typing import Literal
import uuid

from pydantic import BaseModel, Field, field_validator

OBS_NAMESPACE = uuid.UUID("6ba7b810-9dad-11d1-80b4-00c04fd430c8")


def make_observation_id(source_name: str, source_listing_id: str, raw_payload_hash: str) -> str:
    """Tạo UUID5 tất định (deterministic) để đảm bảo Logical Idempotency khi replay."""
    return str(uuid.uuid5(OBS_NAMESPACE, f"{source_name}:{source_listing_id}:{raw_payload_hash}"))


class SilverObservation(BaseModel):
    observation_id: str
    source_name: str = Field(min_length=1)
    source_listing_id: str = Field(min_length=1)
    observed_at: datetime
    last_crawled_at: datetime
    title: str = Field(min_length=1)
    url: str | None = None
    price_vnd_per_month: float | None = Field(default=None, gt=0)
    price_period_raw: str | None = None
    price_normalization_ok: bool
    price_period_suspect: bool
    area_m2: float | None = Field(default=None, gt=0)
    property_type: str = Field(min_length=1)
    ward_id: int | None = None
    ward_name: str | None = None
    street_norm: str | None = None
    address_text: str | None = None
    latitude: float | None = None
    longitude: float | None = None
    geo_confidence: Literal["high_confidence", "ward_centroid", "unknown"]
    image_urls: list[str] = Field(default_factory=list)
    image_hashes: list[str] = Field(default_factory=list)
    status: Literal["active", "suspected_removed", "removed"] = "active"
    raw_payload_hash: str = Field(min_length=64, max_length=64)
    algorithm_version: str = "v4.1"

    @field_validator("title", "source_name", "source_listing_id", "property_type", mode="before")
    @classmethod
    def _strip_required(cls, v):
        if isinstance(v, str):
            return v.strip()
        return v