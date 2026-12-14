# ADR-005: Asset-Centric Orchestration với Dagster

- **Trạng thái:** Đã áp dụng (Tuần 7–8)
- **Bối cảnh:** Chạy thủ công từng lệnh CLI (`pipeline.py`, `backup.py`, `risk/scoring.py`) thiếu đồ thị phụ thuộc, thiếu khoá chống chạy song song (concurrency lock), khó theo dõi lịch sử lỗi và chất lượng dữ liệu qua từng lần chạy.
- **Quyết định:** Dùng **Dagster** (`dagster==1.10.6`, 1 container dùng chung image `etl`, Web UI cổng `3000`) với 5 Software-Defined Assets (`raw_ingest`, `raw_cold_backup`, `silver_observations`, `gold_canonical_listings`, `gold_risk_scores`), 2 Asset Checks (`check_row_conservation`, `check_zero_false_merge`), lịch chạy 02:00 giờ VN, và `QueuedRunCoordinator` (`max_concurrent_runs: 1`).
- **Lý do & Trade-off:** So với Apache Airflow (nặng, cần Postgres/Scheduler/Webserver riêng, thiên về task), Dagster nhẹ hơn nhiều khi chạy local, theo dõi trực tiếp metadata bảng/snapshot Iceberg và gắn sẵn cổng kiểm soát chất lượng (Circuit Breakers) trên từng Asset.
- **Bằng chứng:** Dagster Web UI chạy trọn chuỗi 4–5 assets + 2 Asset Checks xanh trong ~17 giây (`tests/unit/test_dagster_defs.py` pass).
