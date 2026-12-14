import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.exceptions import NoSuchTableError

from propmatch.common.config import get_settings
from propmatch.common.s3 import ensure_bucket_exists


def get_iceberg_catalog() -> Catalog:
    """Kết nối tới Iceberg REST Catalog trỏ vào MinIO S3."""
    s = get_settings()
    return load_catalog(
        "propmatch",
        **{
            "type": "rest",
            "uri": s.iceberg_rest_uri,
            "warehouse": s.iceberg_warehouse,
            "s3.endpoint": s.s3_endpoint,
            "s3.access-key-id": s.s3_access_key,
            "s3.secret-access-key": s.s3_secret_key,
            "s3.region": s.aws_region,
            "s3.path-style-access": "true",
        },
    )


def _normalize_arrow_for_iceberg(table: pa.Table) -> pa.Table:
    """Iceberg v2 dùng timestamp[us] và không nhận cột kiểu null thuần -> chuẩn hoá trước khi ghi."""
    arrays = []
    fields = []
    for i, field in enumerate(table.schema):
        col = table.column(i)
        if pa.types.is_null(field.type):
            new_type = pa.string()
            col = pc.cast(col, new_type)
            fields.append(pa.field(field.name, new_type, nullable=True))
        elif pa.types.is_list(field.type) and pa.types.is_null(field.type.value_type):
            new_type = pa.list_(pa.string())
            col = pc.cast(col, new_type)
            fields.append(pa.field(field.name, new_type, nullable=True))
        elif pa.types.is_timestamp(field.type) and field.type.unit != "us":
            new_type = pa.timestamp("us", tz=field.type.tz)
            col = pc.cast(col, new_type)
            fields.append(pa.field(field.name, new_type, nullable=field.nullable))
        else:
            fields.append(field)
        arrays.append(col)
    return pa.Table.from_arrays(arrays, schema=pa.schema(fields))


def _align_to_table_schema(table: pa.Table, target_schema: pa.Schema) -> pa.Table:
    """Ép kiểu các cột (ví dụ Pandas float64 có NaN -> int64 nullable) khớp schema Iceberg hiện có."""
    arrays = []
    fields = []
    for target_field in target_schema:
        if target_field.name in table.column_names:
            col = table.column(target_field.name)
            if col.type != target_field.type:
                col = pc.cast(col, target_field.type, safe=False)
        else:
            col = pa.nulls(len(table), type=target_field.type)
        arrays.append(col)
        fields.append(target_field)
    return pa.Table.from_arrays(arrays, schema=pa.schema(fields))


def overwrite_iceberg_table(namespace: str, table_name: str, arrow_table: pa.Table) -> dict:
    """Tạo bảng nếu chưa có và ghi đè nguyên tử (ACID snapshot) vào Apache Iceberg."""
    ensure_bucket_exists()
    catalog = get_iceberg_catalog()
    catalog.create_namespace_if_not_exists(namespace)

    identifier = f"{namespace}.{table_name}"
    norm = _normalize_arrow_for_iceberg(arrow_table)

    try:
        tbl = catalog.load_table(identifier)
        norm = _align_to_table_schema(norm, tbl.schema().as_arrow())
    except NoSuchTableError:
        tbl = catalog.create_table(identifier, schema=norm.schema)

    tbl.overwrite(norm)
    snap = tbl.current_snapshot()
    return {
        "table": identifier,
        "snapshot_id": snap.snapshot_id if snap else None,
        "metadata_location": tbl.metadata_location,
        "row_count": len(norm),
    }


def list_snapshots(namespace: str, table_name: str) -> list[dict]:
    """Liệt kê toàn bộ lịch sử snapshot của bảng Iceberg (phục vụ Time Travel)."""
    tbl = get_iceberg_catalog().load_table(f"{namespace}.{table_name}")
    return [
        {
            "snapshot_id": s.snapshot_id,
            "timestamp_ms": s.timestamp_ms,
            "operation": s.summary.operation.value if s.summary and s.summary.operation else None,
        }
        for s in tbl.snapshots()
    ]


def read_iceberg_table(namespace: str, table_name: str, snapshot_id: int | None = None) -> pa.Table:
    """Đọc bảng Iceberg ở snapshot hiện tại hoặc Time Travel về snapshot_id bất kỳ."""
    tbl = get_iceberg_catalog().load_table(f"{namespace}.{table_name}")
    scan = tbl.scan(snapshot_id=snapshot_id) if snapshot_id is not None else tbl.scan()
    return scan.to_arrow()


def get_metadata_location(namespace: str, table_name: str) -> str:
    """Trả về đường dẫn metadata JSON trên MinIO để DuckDB đọc trực tiếp bằng iceberg_scan()."""
    tbl = get_iceberg_catalog().load_table(f"{namespace}.{table_name}")
    return tbl.metadata_location