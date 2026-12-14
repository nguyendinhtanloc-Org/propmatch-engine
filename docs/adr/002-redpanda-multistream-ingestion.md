# ADR-002: Multi-Stream Ingestion với Redpanda (Kafka-compatible)

- **Trạng thái:** Đã áp dụng (Tuần 6)
- **Bối cảnh:** Khi nhiều crawler (Chợ Tốt, Mogi, Synthetic) chạy song song cùng ghi vào MinIO, việc ghi trực tiếp không có lớp đệm dễ gây nghẽn hoặc mất dữ liệu nếu storage tạm gián đoạn.
- **Quyết định:** Thêm **Redpanda** (`redpandadata/redpanda:v24.3.6`, 1 container ~512MB RAM, không ZooKeeper) với topic `listings.raw` (3 partitions) và `listings.dlq`. Producer gửi kèm `key=source` (giữ thứ tự FIFO theo nguồn), micro-batch Consumer ghi append-only lên MinIO rồi mới `commit()` offset.
- **Lý do & Trade-off:**
  - Tương thích 100% Kafka API (`kafka-python-ng`), nhẹ hơn Kafka Java nhiều lần, giữ lại event log cho phép replay (mạnh hơn SQS FIFO).
  - Bắt buộc cấu hình `acks="all"`, `retries=5`, `retry_backoff_ms=200`, `max_in_flight_requests_per_connection=1`, và kiểm tra `fut.get(timeout=10)` cho cả producer chính lẫn `dlq_producer` để triệt tiêu lỗi `NotLeaderForPartitionError` gây Silent Data Loss.
  - Thêm fallback tự động ghi thẳng MinIO trong `crawler.py` nếu Redpanda ngừng hoạt động.
- **Bằng chứng:** `tests/integration/test_raw_backup_and_redpanda.py` (3 producer chạy song song 60 tin, nhận đủ 60/60 tin, 0 mất tin, commit offset sạch) & `reports/week6_ingestion_audit.json`.
