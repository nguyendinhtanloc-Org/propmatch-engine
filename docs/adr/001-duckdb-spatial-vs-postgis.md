# ADR-001: Chọn DuckDB Spatial + GeoParquet thay vì PostgreSQL/PostGIS

- **Trạng thái:** Đã áp dụng (Tuần 1–8)
- **Bối cảnh:** Hệ thống cần truy vấn không gian (bán kính 500m, khoảng cách mặt cầu `ST_Distance_Spheroid`) trên dữ liệu tin đăng BĐS Việt Nam với chi phí hạ tầng \$0 trên máy local.
- **Quyết định:** Lưu trữ 100% trên MinIO (GeoParquet / Apache Iceberg WKB) và dùng **DuckDB Spatial nhúng (embedded)** làm compute engine thay vì chạy PostgreSQL/PostGIS server.
- **Lý do & Trade-off:**
  - *Ưu điểm:* Tách rời hoàn toàn Storage và Compute; không phải quản trị trạng thái DB server (WAL, vacuum, migration); thực thi vector hoá siêu nhanh trên RAM; replay toàn bộ từ Raw dễ dàng.
  - *Lưu ý kỹ thuật:* GeoParquet lưu chuẩn `(lon, lat)` còn DuckDB v1.2 `ST_Distance_Spheroid` mặc định `(lat, lon)` (cần `ST_FlipCoordinates`), trong khi DuckDB v2.0 (trong `dbt-duckdb`) yêu cầu bật `geometry_always_xy: true`.
- **Bằng chứng:** `reports/week8_spatial_benchmark.json` — truy vấn self-join bán kính 500m trên Gold hoàn tất trong **`101.87 ms`** (`< 1 giây`), `dbt build` đạt **20/20 PASS** trong `0.80s`.
