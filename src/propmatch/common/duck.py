import duckdb
from .config import get_settings

_duck_conn = None


def get_duckdb_connection(database: str = ":memory:") -> duckdb.DuckDBPyConnection:
    """Khởi tạo kết nối DuckDB tích hợp sẵn extension HTTPFS (S3) và Spatial.
    
    Tự động cấu hình S3 credentials để đọc/ghi trực tiếp vào MinIO.
    """
    global _duck_conn
    if _duck_conn is not None and database == ":memory:":
        return _duck_conn

    conn = duckdb.connect(database=database)
    s = get_settings()

    # Cài đặt và tải các extension cần thiết
    conn.execute("INSTALL httpfs; LOAD httpfs;")
    conn.execute("INSTALL spatial; LOAD spatial;")

    # Cấu hình Secret để DuckDB kết nối MinIO S3
    # Xử lý endpoint (loại bỏ protocol http:// hoặc https:// cho DuckDB S3 endpoint nếu cần)
    endpoint = s.s3_endpoint
    use_ssl = "false"
    if endpoint.startswith("http://"):
        endpoint = endpoint[7:]
        use_ssl = "false"
    elif endpoint.startswith("https://"):
        endpoint = endpoint[8:]
        use_ssl = "true"

    conn.execute(f"""
        CREATE OR REPLACE SECRET minio_secret (
            TYPE S3,
            KEY_ID '{s.s3_access_key}',
            SECRET '{s.s3_secret_key}',
            ENDPOINT '{endpoint}',
            USE_SSL {use_ssl},
            URL_STYLE 'path'
        );
    """)

    if database == ":memory:":
        _duck_conn = conn
    return conn

