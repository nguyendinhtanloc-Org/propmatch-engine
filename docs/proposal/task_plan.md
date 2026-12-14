# KẾ HOẠCH THỰC THI - 10 TUẦN (PRODUCTION LAKEHOUSE EDITION — v5.0)

Checklist làm việc cho đồ án DE `propmatch-engine`. Mỗi tuần có **cổng kiểm tra** (gate) -
không sang tuần sau nếu chưa đạt. Dùng `[ ]` để tick.

Kiến trúc v5.0: **MinIO (Versioning + Host Backup) + Redpanda + Apache Iceberg + DuckDB Spatial + Polars + dbt-duckdb + Dagster** (\$0 Cloud Cost).
Nguồn sự thật: `docs/proposal/proposal.md`.

---

## TUẦN 1 - HẠ TẦNG LAKEHOUSE & FEASIBILITY GATE

Mục tiêu: `docker compose up` chạy được cụm MinIO + ETL container (DuckDB Spatial, Polars), và biết dữ liệu thật có khả thi không.

### Hạ tầng Lakehouse
- [x] `infra/docker/Dockerfile.etl` - base python:3.12-slim, cài polars, duckdb, pyarrow, boto3, httpx, lxml
- [x] `infra/docker/Dockerfile.dbt` - base python:3.12-slim, cài dbt-duckdb
- [x] `requirements.txt` - ghim phiên bản (polars, duckdb, pyarrow, boto3, pydantic, httpx, lxml, networkx, scipy, scikit-learn)
- [x] `infra/docker/docker-compose.yml` - cụm MinIO, ETL, dbt, Jupyter, Metabase (không cần PostgreSQL)
- [x] `src/propmatch/common/config.py` - đọc env MinIO/S3, pydantic settings
- [x] `src/propmatch/common/logging.py` - structured JSON logging
- [x] `src/propmatch/common/s3.py` - MinIO client (boto3 / pyarrow s3fs)
- [x] `.env` - cấu hình MinIO S3 credentials
- [x] Chạy `docker compose up -d` (từ `infra/docker/`), MinIO bucket `propmatch` active, DuckDB nạp extension `spatial` thành công

### Khảo sát nguồn dữ liệu & Fallback Seed
- [x] Liệt kê 2-3 sàn BĐS VN ứng viên (Chot.vn, BDS.com.vn)
- [x] Đọc ToS / robots.txt từng sàn
- [x] Crawl thử 1 trang listing mỗi sàn, lưu HTML gốc vào `data/raw/_probe/`
- [x] Đánh giá: có chặn Cloudflare/DataDome không, cấu trúc HTML có ổn định không
- [x] Viết module `src/propmatch/ingest/synthetic/seed.py` - sinh 500 tin mẫu chuẩn kèm 7 loại nhiễu có kiểm soát (bảo hiểm dự án)
- [x] Viết parser tối thiểu cho 1 sàn, trích được: id, tiêu đề, giá, diện tích, địa chỉ, loại hình, ảnh

### Feasibility gate
Lấy mẫu 200 tin / sàn, đếm coverage:
- [x] price coverage >= 70%
- [x] area coverage >= 70%
- [x] property type >= 85%
- [x] address coverage >= 60%
- [x] usable geolocation >= 40%
- [x] image availability >= 40%
- [x] joint coverage >= 40%
- [x] `street_norm` rỗng <= 30% (nếu > 30%, Pass 2 vô dụng - phải ghi caveat)

**GATE:** nếu FAIL -> chuyển 80% sức lực sang synthetic seed, ghi rõ giới hạn trong báo cáo.

### Tuần 1 xong khi
- [x] `docker compose up -d` chạy, MinIO sẵn sàng, DuckDB Spatial query được
- [x] Có ít nhất 200 tin thật hoặc 500 tin synthetic seed trong MinIO `s3://propmatch/raw/`
- [x] Bảng feasibility có số liệu thật

---

## TUẦN 2 - RAW, SILVER GEOPARQUET, IDEMPOTENCY, CHECKPOINT

- [x] `src/propmatch/ingest/crawler.py` - rate limit 1 req/2s, rotate UA, retry 3 lần backoff
- [x] `src/propmatch/ingest/checkpoint.py` - ghi MinIO atomic (file tạm -> copy rename), SHA256
- [x] `src/propmatch/ingest/state.py` - quản lý trạng thái tin, grace period 72h
- [x] `src/propmatch/silver/price.py` - chuẩn hoá về `price_vnd_per_month`, flags `price_normalization_ok`, `price_period_suspect`
- [x] `src/propmatch/silver/address.py` - chuẩn hoá địa chỉ, tách `street_norm`
- [x] `src/propmatch/silver/geo.py` - validate toạ độ, phân cấp `geo_confidence`
- [x] `src/propmatch/silver/writer.py` - ghi GeoParquet trực tiếp ra `s3://propmatch/silver/observations.parquet`
- [x] `src/propmatch/silver/dead_letter.py` - ghi các bản ghi parse fail vào `s3://propmatch/dead_letter/`
- [x] `src/propmatch/pipeline.py` - orchestrator, `--stage` flag
- [x] Test: kill crawler giữa chừng -> resume không crawl lại
- [x] Test: idempotency - chạy 2 lần cùng batch, số dòng và checksum file Parquet không đổi

**GATE:** Raw replay OK, Silver GeoParquet query được bằng DuckDB Spatial, Dead-letter ghi đúng lỗi.

---

## TUẦN 3 - MULTI-PASS BLOCKING TRÊN LAKEHOUSE

- [x] `src/propmatch/er/buckets.py` - area bucket 5 mức, price bucket 5 mức, overlap 1 bucket
- [x] `src/propmatch/er/blocking.py` - 3 pass Union (OR) sử dụng Polars / DuckDB
- [x] Canonical pair dedup `(min_id, max_id)`, loại self-pair
- [x] Sub-block limiting: chia đệ quy theo price -> area -> street, ngưỡng 1.000 bản ghi
- [x] Log mỗi batch: n_raw_union, n_unique_pairs, dedup_ratio, n_blocks_subdivided, n_pairs_dropped
- [x] Test biên bucket: 29 vs 30.5 m2, 4.9 vs 5.1 triệu - KHÔNG bị loại
- [x] Đo candidate recall trên tập Synthetic $S$

**GATE:** candidate recall >= 85% trên tập S, boundary test pass, dedup_ratio <= 35%.

---

## TUẦN 4 - SIMILARITY & GÁN NHÃN GROUND TRUTH

- [x] `src/propmatch/er/similarity.py` - công thức F(A,B), mẫu số động
- [x] 4 features: text title/desc, area, geo distance decay, pHash
- [x] Minimum evidence: sum w >= 0.50 và |F| >= 2
- [x] `src/propmatch/er/conflicts.py` - phân loại hard / soft / same building (quy tắc 100m, 500m)
- [x] `notebooks/labeling/` - Jupyter + ipywidgets gán nhãn tập Human $H$ (Match, Non-match, Uncertain)
- [x] Gán nhãn 120-150 cặp trên dữ liệu thật (tập H)

**GATE:** Pilot Gate - >= 30 match, >= 30 non-match, >= 15 cluster trong tập H.

---

## TUẦN 5 - CLUSTERING REFINEMENT & TẦNG GOLD PARQUET

- [x] `src/propmatch/er/clustering.py` - đồ thị tương đồng, connected components
- [x] Conflict-driven refinement: quét phát hiện hard conflict, gỡ cạnh yếu nhất
- [x] Component > 10 hoặc còn unresolved soft conflict -> xuất ra `s3://propmatch/review_queue/`
- [x] Materialize Gold GeoParquet: `dim_canonical_listing.parquet`, `fact_observation.parquet`, `dim_ward.parquet`
- [x] Atomic Directory Promotion: ghi vào `_staging_<uuid>/`, validate checksum/row count, promote sang `gold/`
- [x] Kill-test: kill tiến trình khi đang ghi -> dữ liệu Gold cũ nguyên vẹn, không corrupt

**GATE:** zero false merge trong Gold, review_queue lưu vết đầy đủ.

---

## TUẦN 6 - RAW HARDENING (VERSIONING + BACKUP) & MULTI-STREAM REDPANDA

Mục tiêu: Chống mất dữ liệu Raw khi lỗi Docker volume và xử lý an toàn nhiều luồng producer đổ dữ liệu song song.

### Raw Versioning & Host Cold Backup
- [x] Bật **MinIO Bucket Versioning** trong `ensure_bucket_exists()` (`put_bucket_versioning`) cho bucket `propmatch`
- [x] Chuẩn hoá đường dẫn Raw append-only theo partition: `raw/source={source}/dt={YYYY-MM-DD}/batch_{uuid}.jsonl` (tương thích ngược với file `raw/*.jsonl` cũ)
- [x] Viết module `src/propmatch/common/backup.py` (CLI `--backup` / `--restore`): đồng bộ toàn bộ `s3://propmatch/raw/` ra thư mục host `./backups/raw/` (ngoài Docker volume `minio_data`, thêm `backups/` vào `.gitignore`)
- [x] Test Disaster Recovery: backup `raw/` -> xoá trắng dữ liệu trong MinIO -> restore từ `./backups/raw/` -> checksum SHA-256 khớp 100%

### Multi-Stream Ingestion với Redpanda (Kafka-compatible)
- [x] Thêm service `redpanda` (single-node nhẹ, không ZooKeeper) vào `infra/docker/docker-compose.yml` + topic `listings.raw` và `listings.dlq`
- [x] Viết `src/propmatch/ingest/queue.py` (Producer đẩy sự kiện có `event_id` + `source_name`, Consumer đọc micro-batch ghi append-only lên MinIO Raw)
- [x] Nối `crawler.py` (Chợ Tốt, Mogi) và `seed.py` đẩy qua Redpanda (có cờ `--direct` làm fallback offline khi debug)
- [x] Test đa luồng (Concurrency Test): chạy 2–3 producer đẩy đồng thời vào `listings.raw` -> consumer ghi đầy đủ, không mất tin, không ghi đè file

**GATE:** Multi-stream producer/consumer chạy đồng thời không mất tin; backup/restore `./backups/raw/` khôi phục 100% checksum.
*Bằng chứng:* `tests/integration/test_raw_backup_and_redpanda.py` pass + `reports/week6_ingestion_audit.json`.

---

## TUẦN 7 - APACHE ICEBERG ACID & DAGSTER ORCHESTRATION

Mục tiêu: Thay plain Parquet + script staging thủ công bằng bảng **Apache Iceberg** (ACID, OCC, Time Travel) và điều phối toàn bộ pipeline trên **Dagster Web UI**.

### Apache Iceberg Lakehouse (Silver & Gold)
- [ ] Thêm **Iceberg REST Catalog** nhẹ (ví dụ `tabulario/iceberg-rest` hoặc SQL catalog trỏ vào MinIO) vào `infra/docker/docker-compose.yml`
- [ ] Cài `pyiceberg` vào `requirements.txt` và viết `src/propmatch/common/iceberg.py` (quản lý catalog, namespace `silver` / `gold`, helper `expire_snapshots`)
- [ ] Migrate `silver/writer.py` ghi bảng Iceberg `silver.observations` (lưu cột `geometry_wkb` chuẩn WKB + Schema Enforcement + ACID commit)
- [ ] Migrate `er/gold_writer.py` ghi bảng Iceberg `gold.dim_canonical_listing`, `gold.fact_observation`, `gold.dim_ward`, `review_queue.flagged_clusters` (thay copy/delete `_staging_` thủ công bằng Iceberg ACID snapshot)
- [ ] Kiểm chứng DuckDB Spatial đọc trực tiếp bảng Iceberg trên MinIO (`iceberg_scan` + `ST_GeomFromWKB` + `ST_FlipCoordinates`)
- [ ] Test ACID & Time Travel: ghi snapshot v1 -> ghi snapshot v2 -> rollback/query lại v1 nguyên vẹn; test concurrent write (OCC) không corrupt bảng

### Asset-Centric Orchestration với Dagster
- [ ] Thêm service `dagster` (Web UI port `3000`) vào `infra/docker/docker-compose.yml`
- [ ] Định nghĩa Software-Defined Assets trong `src/propmatch/orchestration/`: `raw_ingest` -> `raw_backup` -> `silver_observations` -> `gold_canonical` -> `dbt_marts`
- [ ] Cấu hình **Concurrency Lock** (không cho 2 job build Silver/Gold đè nhau), retry policy và schedule định kỳ
- [ ] Viết **Dagster Asset Checks** (Circuit Breakers): `check_dlq_threshold`, `check_row_conservation`, `check_zero_false_merge`

**GATE:** Bảng Iceberg chạy ACID + Time Travel OK, DuckDB Spatial đọc trực tiếp Iceberg < 1s, Dagster chạy trọn DAG + Asset Checks xanh trên Web UI.
*Bằng chứng:* `tests/integration/test_iceberg_acid_timetravel.py` pass + `reports/week7_iceberg_dagster_audit.json`.

---

## TUẦN 8 - SPATIAL ANALYTICS & RISK SCORING (DUCKDB SPATIAL + DBT)

- [ ] `src/propmatch/risk/scoring.py` - robust z-score / IQR theo nhóm (`property_type × ward_id × area_bucket × month`)
- [ ] Nhóm < 20 mẫu -> gắn `risk_score_fallback = true`, không tự suy diễn điểm
- [ ] `dbt/models/staging/`, `intermediate/`, `marts/price_by_ward.sql`, `audit/` chạy trên `dbt-duckdb` đọc bảng Iceberg Gold
- [ ] Tích hợp `dbt` vào Dagster qua `dagster-dbt` (chạy `dbt build` + `dbt test` tự động sau Gold)
- [ ] Jupyter Analytics Notebook: heatmap giá theo phường + phân bố risk score (`folium` / `matplotlib`) đọc trực tiếp từ Gold Iceberg

**GATE:** Notebook chạy mượt, truy vấn không gian DuckDB Spatial phản hồi < 1 giây, `dbt test` xanh 100% trong Dagster.
*Bằng chứng:* `reports/week8_spatial_benchmark.json` + notebook xuất HTML/ảnh.

---

## TUẦN 9 - ĐÁNH GIÁ THỰC NGHIỆM & METRICS

- [ ] `src/propmatch/evaluation/metrics.py` - pair P/R/F1, B-cubed, Rand index, đếm False Merge / False Split
- [ ] Báo cáo RIÊNG tập Synthetic $S$ (candidate recall, boundary, pipeline proof) và tập Human $H$ (P/R/F1) - KHÔNG trộn
- [ ] Tính Bootstrap 95% Confidence Interval cho F1 trên tập $H$ -> `reports/f1_human_report.json`
- [ ] F1 phân tầng theo `available_weight_sum` (>= 0.75 / 0.50–0.75 / < 0.50)
- [ ] Ablation 3 mức: baseline / +geo / +text (cùng test set, cùng candidate gen)
- [ ] Xuất file log kiểm toán, test matrix và danh sách caveat vào `reports/`

**GATE:** Báo cáo thực nghiệm có đủ số liệu định lượng + Bootstrap 95% CI, tách riêng $S$ và $H$, ablation hoàn tất.
*Bằng chứng:* `reports/f1_human_report.json` + test matrix.

---

## TUẦN 10 - BÁO CÁO, ADRs & SMOKE TEST TRÊN MÁY SẠCH

- [ ] Viết báo cáo hoàn chỉnh: Vấn đề, Kiến trúc Production Lakehouse v5.0, Thuật toán ER, Đánh giá thực nghiệm, Hạn chế
- [ ] Viết $\ge 8$ ADR trong `docs/adr/` (bắt buộc gồm: ADR Redpanda Multi-Stream, ADR Apache Iceberg vs Plain Parquet, ADR Raw Versioning & Cold Backup, ADR Dagster Orchestration, ADR DuckDB Spatial vs PostGIS, ADR Ngưỡng RAM single-node)
- [ ] Smoke test trên máy sạch: `docker compose up -d` -> seed/Redpanda -> Dagster full pipeline (Raw -> Backup -> Silver Iceberg -> Gold Iceberg -> dbt -> Report) $\le 20$ phút -> log vào `reports/smoke_test_timing.log`
- [ ] Kiểm tra tổng chi phí = \$0 (toàn bộ service mã nguồn mở trong `docker-compose.yml`)
- [ ] Toàn bộ `pytest` + `dbt test` + Dagster Asset Checks xanh 100% trước khi push
- [ ] Hoàn thiện `README.md` và push GitHub sẵn sàng đưa vào CV & bảo vệ đồ án

---

## CHECKLIST NGẮN - DÙNG HÀNG NGÀY

| Ngày | Việc | Xong |
|------|------|------|
| 1 | | [ ] |
| 2 | | [ ] |
| 3 | | [ ] |
| 4 | | [ ] |
| 5 | | [ ] |

---

## RỦI RO CẦN THEO DÕI

| Rủi ro | Dấu hiệu sớm | Hành động |
|--------|---------------|-----------|
| Bị chặn IP | crawl fail > 30% request | Chuyển sang nhánh synthetic ngay, ghi caveat |
| street_norm rỗng cao | > 30% mẫu rỗng | Đổi khóa Pass 2, ghi caveat |
| Trượt tiến độ | Quá 3 ngày chưa xong 1 tuần | Cắt ablation, cắt pHash, ưu tiên end-to-end |
| Tập H gán nhãn chậm | < 10 cặp/ngày | Giảm lên 100 cặp, dùng Jupyter đơn giản hơn |
