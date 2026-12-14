# ADR-008: Ngưỡng tài nguyên Single-Node ($0) & Mốc mở rộng sang Compute phân tán

- **Trạng thái:** Đã áp dụng (Tuần 1–10)
- **Bối cảnh:** Toàn bộ hệ thống chạy local trên 1 máy (16GB RAM, Docker Compose, chi phí \$0) bằng Polars + DuckDB Spatial + NetworkX + PyIceberg. Cần định nghĩa rõ giới hạn kiến trúc để biết khi nào single-node không còn đủ.
- **Quyết định:** Duy trì kiến trúc single-node in-process cho quy mô `< 1 triệu` tin đăng (dữ liệu thô `< 50 GB`).
- **Ngưỡng kích hoạt nâng cấp (Scaling Triggers):**
  1. **Dung lượng Raw > 50 GB** hoặc batch Silver vượt quá **8 GB peak RAM** → chuyển sang partition Silver theo `source/dt` và xử lý incremental theo cửa sổ ngày.
  2. **Truy vấn không gian DuckDB Spatial > 5 phút** hoặc đồ thị ER vượt quá RAM 1 máy → giữ nguyên 100% lớp Storage (**MinIO + Apache Iceberg**) và lớp điều phối (**Dagster + Redpanda**), chỉ thay thế lớp Compute từ DuckDB/NetworkX sang **Apache Spark (GraphFrames) / Trino**.
- **Bằng chứng:** Ở quy mô hiện tại (`556–2.329` bản ghi), toàn bộ pipeline Dagster hoàn tất trong **17 giây**, truy vấn không gian DuckDB Spatial mất **`101.87 ms`**, `dbt build` mất **`0.80 giây`**, tổng chi phí hạ tầng = **\$0**.
