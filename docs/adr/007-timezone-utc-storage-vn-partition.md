# ADR-007: Chuẩn múi giờ DE quốc tế (Store UTC, Partition & Log Local VN)

- **Trạng thái:** Đã áp dụng (Tuần 6)
- **Bối cảnh:** Container Linux mặc định chạy UTC (`+00:00`), khiến dữ liệu crawl lúc `00:00–06:59` giờ Việt Nam bị ghi lùi 1 ngày vào partition `dt=YYYY-MM-DD` hôm qua và log vận hành lệch 7 tiếng.
- **Quyết định:** Áp dụng chuẩn **Store UTC, Partition & Display Local**:
  - Giữ toàn bộ event/metadata timestamp (`crawled_at`, `observed_at`, `promoted_at`, `backed_up_at`) ở chuẩn **UTC ISO 8601 (`+00:00`)**.
  - Set `TZ: Asia/Ho_Chi_Minh` trong `docker-compose.yml` cho `etl`, `dbt`, `dagster` để log vận hành hiển thị đúng giờ VN.
  - Dùng `VN_TZ = timezone(timedelta(hours=7))` cho tên partition ngày (`make_raw_batch_key`, `dead_letter`).
- **Bằng chứng:** `docker compose exec etl date` hiển thị `+07`, `make_raw_batch_key` sinh đúng ngày nghiệp vụ VN, toàn bộ `64/64 pytest` pass.
