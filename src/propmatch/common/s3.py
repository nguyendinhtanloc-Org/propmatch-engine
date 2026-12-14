from datetime import datetime, timedelta, timezone
import json
import logging
import uuid
from typing import Any

import boto3
from botocore.exceptions import ClientError

from .config import get_settings

_client = None
logger = logging.getLogger("propmatch.common.s3")
VN_TZ = timezone(timedelta(hours=7))

def get_s3_client():
    global _client
    if _client is None:
        s = get_settings()
        _client = boto3.client(
            "s3",
            endpoint_url=s.s3_endpoint,
            aws_access_key_id=s.s3_access_key,
            aws_secret_access_key=s.s3_secret_key,
            region_name=s.aws_region,
        )
    return _client


def ensure_bucket_exists(bucket_name: str | None = None) -> None:
    """Kiểm tra, tạo bucket nếu chưa tồn tại và bật Bucket Versioning."""
    settings = get_settings()
    bucket = bucket_name or settings.s3_bucket
    client = get_s3_client()

    try:
        client.head_bucket(Bucket=bucket)
    except ClientError as e:
        status_code = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if status_code != 404:
            raise
        client.create_bucket(Bucket=bucket)

    try:
        client.put_bucket_versioning(
            Bucket=bucket,
            VersioningConfiguration={"Status": "Enabled"},
        )
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        if code in ("NotImplemented", "XNotImplemented"):
            logger.warning("Bucket versioning not supported on this MinIO mode: %s", code)
        else:
            raise


def put_object(key: str, body: bytes | str) -> None:
    s = get_settings()
    if isinstance(body, str):
        body = body.encode("utf-8")
    get_s3_client().put_object(Bucket=s.s3_bucket, Key=key, Body=body)


def put_json(key: str, data: Any) -> None:
    body = json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8")
    put_object(key, body)


def put_atomic(key: str, body: bytes | str) -> None:
    """Ghi key tạm rồi copy sang key đích (tương đương atomic rename)."""
    s = get_settings()
    tmp_key = f"{key}.tmp-{uuid.uuid4().hex[:8]}"
    client = get_s3_client()
    if isinstance(body, str):
        body = body.encode("utf-8")
    client.put_object(Bucket=s.s3_bucket, Key=tmp_key, Body=body)
    client.copy_object(
        Bucket=s.s3_bucket, Key=key, CopySource={"Bucket": s.s3_bucket, "Key": tmp_key}
    )
    client.delete_object(Bucket=s.s3_bucket, Key=tmp_key)


def get_object(key: str) -> bytes:
    s = get_settings()
    return get_s3_client().get_object(Bucket=s.s3_bucket, Key=key)["Body"].read()


def get_json(key: str) -> Any:
    return json.loads(get_object(key).decode("utf-8"))


def list_objects(prefix: str) -> list[str]:
    """Liệt kê danh sách các object keys theo prefix."""
    s = get_settings()
    client = get_s3_client()
    paginator = client.get_paginator("list_objects_v2")
    keys = []
    for page in paginator.paginate(Bucket=s.s3_bucket, Prefix=prefix):
        if "Contents" in page:
            for obj in page["Contents"]:
                keys.append(obj["Key"])
    return keys

def make_raw_batch_key(source: str, dt: datetime | None = None, base_prefix: str = "raw") -> str:
    """Tạo key Raw append-only theo partition ngày nghiệp vụ VN (UTC+7), không bao giờ ghi đè nhau."""
    ts = dt.astimezone(VN_TZ) if dt is not None else datetime.now(VN_TZ)
    date_str = ts.strftime("%Y-%m-%d")
    prefix_clean = base_prefix.rstrip("/")
    return f"{prefix_clean}/source={source}/dt={date_str}/batch_{uuid.uuid4().hex[:12]}.jsonl"