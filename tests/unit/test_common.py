import json
import logging
import sys

from propmatch.common.duck import get_duckdb_connection
from propmatch.common.logging import JsonFormatter
from propmatch.common.s3 import ensure_bucket_exists, get_json, list_objects, put_atomic

def test_json_logging_includes_traceback(): 
    formatter = JsonFormatter()

    try: 
        raise ZeroDivisionError("division by zero")
    except ZeroDivisionError:
        exc_info = sys.exc_info()

    record = logging.LogRecord(
        name="propmatch.test",
        level=logging.ERROR,
        pathname=__file__,
        lineno=1,
        msg="boom",
        args=(),
        exc_info=exc_info
    )

    payload = json.loads(formatter.format(record))
    
    assert payload["level"] == "ERROR"
    assert payload["msg"] == "boom"
    assert "Traceback" in payload["exc"]
    assert "ZeroDivisionError" in payload["exc"]

def test_s3_put_atomic_and_read():
    key = "_smoke/test_ping.json"
    ensure_bucket_exists()
    put_atomic(key, '{"ok" : true}') # sử dụng put_atomic thay put để tránh người đọc thấy dữ liệu đang ghi giang dở

    assert get_json(key) == {"ok" : True}

    keys = list_objects(key)

    assert key in keys
    assert not any(".tmp-" in k for k in keys)

def test_duckdb_s3_spatial_distance():
    conn = get_duckdb_connection()
    path = "s3://propmatch/_smoke/test_spatial.parquet"
    conn.execute(f"COPY (SELECT 1 AS id, ST_Point(10.7769, 106.7009) AS geom) "
        f"TO '{path}' (FORMAT PARQUET)"
    )

    row = conn.execute(
        f"SELECT id, ST_Distance_Spheroid(geom, ST_Point(10.7775, 106.7012)) "
        f"FROM read_parquet('{path}')"
    ).fetchone()

    assert row[0] == 1
    assert 70.0 <= row[1] <= 78.0