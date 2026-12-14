# ADR-004: Nâng cấp từ Plain Parquet lên Apache Iceberg (ACID & Time Travel)

- **Trạng thái:** Đã áp dụng (Tuần 7)
- **Bối cảnh:** Plain Parquet trên S3 không có ACID transaction, không có Optimistic Concurrency Control (OCC) khi nhiều job ghi đồng thời, và không hỗ trợ Time Travel; cơ chế `_staging_` copy/delete thủ công chỉ giải quyết một phần.
- **Quyết định:** Dựng **Iceberg REST Catalog** (`tabulario/iceberg-rest:1.6.0`) trỏ vào MinIO (`s3://propmatch/warehouse`), dùng `pyiceberg` ghi bảng ACID cho `silver.observations`, `gold.dim_canonical_listing`, `gold.fact_observation`, `gold.dim_ward`, `gold.listing_risk_scores`, và `review_queue.flagged_clusters` (lưu hình học qua cột `geometry_wkb`).
- **Lý do & Trade-off:**
  - *Ưu điểm:* ACID snapshot commit, OCC chống ghi đè, Schema Enforcement (đã phát hiện ngay lỗi Pandas đổi `ward_id` sang `float64`), Time Travel đọc/rollback snapshot cũ trong 1 lệnh, multi-engine (PyIceberg + DuckDB `iceberg_scan`).
  - *Chi phí vận hành:* Thêm 1 container REST Catalog nhẹ và chuẩn hoá kiểu Arrow (`timestamp[ns] -> us`, `list<null> -> list<string>`, `ward_id -> Int64`) trong `common/iceberg.py`.
- **Bằng chứng:** `tests/integration/test_iceberg_acid_timetravel.py` — Time Travel v1/v2 pass 100% và DuckDB Spatial đọc trực tiếp `iceberg_scan` + `ST_GeomFromWKB`.
