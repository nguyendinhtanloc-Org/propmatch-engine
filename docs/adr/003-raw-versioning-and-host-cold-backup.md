# ADR-003: Bảo vệ dữ liệu Raw bằng MinIO Bucket Versioning & Host Cold Backup

- **Trạng thái:** Đã áp dụng (Tuần 6)
- **Bối cảnh:** Dữ liệu Raw trên MinIO lưu trong 1 Docker volume duy nhất (`minio_data`). Lệnh `docker compose down -v` từng làm mất sạch toàn bộ dữ liệu crawl thật không thể tái tạo.
- **Quyết định:** Áp dụng 2 lớp bảo vệ độc lập:
  1. Bật **MinIO Bucket Versioning** (`Status: Enabled`) tự động trong `s3.ensure_bucket_exists()`.
  2. Xây dựng module `src/propmatch/common/backup.py` (`--backup` / `--restore`) sao lưu toàn bộ `s3://propmatch/raw/` kèm `backup_manifest.json` (SHA-256 từng file) ra thư mục host `./backups/raw/` nằm hoàn toàn ngoài Docker volume, chạy tự động qua Dagster asset `raw_cold_backup`.
- **Lý do & Trade-off:** Chi phí \$0, 100% offline, tách rời hoàn toàn vòng đời của Docker volume. Sau này có thể mở rộng thêm `rclone` đẩy sang Cloudflare R2 / Backblaze B2 mà không đổi cấu trúc.
- **Bằng chứng:** `test_raw_backup_and_disaster_recovery_restore` — mô phỏng xoá trắng prefix trên MinIO và restore lại khớp 100% SHA-256; `reports/week6_ingestion_audit.json` (`minio_bucket_versioning: Enabled`).
