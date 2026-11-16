# KẾ HOẠCH THỰC THI - 8 TUẦN (MODERN LAKEHOUSE EDITION)

Checklist làm việc cho đồ án DE `propmatch-engine`. Mỗi tuần có **cổng kiểm tra** (gate) -
không sang tuần sau nếu chưa đạt. Dùng `[ ]` để tick.

Kiến trúc: **MinIO (S3) + GeoParquet + DuckDB Spatial + Polars + dbt-duckdb** ($0 Cloud Cost).

---

## TUẦN 1 - HẠ TẦNG LAKEHOUSE & FEASIBILITY GATE

Mục tiêu: `docker compose up` chạy được cụm MinIO + ETL container (DuckDB Spatial, Polars), và biết dữ liệu thật có khả thi không.

### Hạ tầng Lakehouse
- [ ] `infra/docker/Dockerfile.etl` - base python:3.12-slim, cài polars, duckdb, pyarrow, boto3, httpx, lxml
- [ ] `infra/docker/Dockerfile.dbt` - base python:3.12-slim, cài dbt-duckdb
- [ ] `src/requirements.txt` - ghim phiên bản (polars, duckdb, pyarrow, boto3, pydantic, httpx, lxml, networkx, scipy, scikit-learn)
- [ ] `infra/docker/docker-compose.yml` - cụm MinIO, ETL, dbt, Jupyter, Metabase (không cần PostgreSQL)
- [ ] `src/propmatch/common/config.py` - đọc env MinIO/S3, pydantic settings
- [ ] `src/propmatch/common/logging.py` - structured JSON logging
- [ ] `src/propmatch/common/s3.py` - MinIO client (boto3 / pyarrow s3fs)
- [ ] `.env` - cấu hình MinIO S3 credentials
- [ ] Chạy `docker compose up -d` (từ `infra/docker/`), MinIO bucket `propmatch` active, DuckDB nạp extension `spatial` thành công

### Khảo sát nguồn dữ liệu & Fallback Seed
- [ ] Liệt kê 2-3 sàn BĐS VN ứng viên (Chot.vn, BDS.com.vn)
- [ ] Đọc ToS / robots.txt từng sàn
- [ ] Crawl thử 1 trang listing mỗi sàn, lưu HTML gốc vào `data/raw/_probe/`
- [ ] Đánh giá: có chặn Cloudflare/DataDome không, cấu trúc HTML có ổn định không
- [ ] Viết module `src/propmatch/ingest/synthetic/seed.py` - sinh 500 tin mẫu chuẩn kèm 7 loại nhiễu có kiểm soát (bảo hiểm dự án)
- [ ] Viết parser tối thiểu cho 1 sàn, trích được: id, tiêu đề, giá, diện tích, địa chỉ, loại hình, ảnh

### Feasibility gate
Lấy mẫu 200 tin / sàn, đếm coverage:
- [ ] price coverage >= 70%
- [ ] area coverage >= 70%
- [ ] property type >= 85%
- [ ] address coverage >= 60%
- [ ] usable geolocation >= 40%
- [ ] image availability >= 40%
- [ ] joint coverage >= 40%
- [ ] `street_norm` rỗng <= 30% (nếu > 30%, Pass 2 vô dụng - phải ghi caveat)

**GATE:** nếu FAIL -> chuyển 80% sức lực sang synthetic seed, ghi rõ giới hạn trong báo cáo.

### Tuần 1 xong khi
- [ ] `docker compose up -d` chạy, MinIO sẵn sàng, DuckDB Spatial query được
- [ ] Có ít nhất 200 tin thật hoặc 500 tin synthetic seed trong MinIO `s3://propmatch/raw/`
- [ ] Bảng feasibility có số liệu thật

---

## TUẦN 2 - RAW, SILVER GEOPARQUET, IDEMPOTENCY, CHECKPOINT

- [ ] `src/propmatch/ingest/crawler.py` - rate limit 1 req/2s, rotate UA, retry 3 lần backoff
- [ ] `src/propmatch/ingest/checkpoint.py` - ghi MinIO atomic (file tạm -> copy rename), SHA256
- [ ] `src/propmatch/ingest/state.py` - quản lý trạng thái tin, grace period 72h
- [ ] `src/propmatch/silver/price.py` - chuẩn hoá về `price_vnd_per_month`, flags `price_normalization_ok`, `price_period_suspect`
- [ ] `src/propmatch/silver/address.py` - chuẩn hoá địa chỉ, tách `street_norm`
- [ ] `src/propmatch/silver/geo.py` - validate toạ độ, phân cấp `geo_confidence`
- [ ] `src/propmatch/silver/writer.py` - ghi GeoParquet trực tiếp ra `s3://propmatch/silver/observations.parquet`
- [ ] `src/propmatch/silver/dead_letter.py` - ghi các bản ghi parse fail vào `s3://propmatch/dead_letter/`
- [ ] `src/propmatch/pipeline.py` - orchestrator, `--stage` flag
- [ ] Test: kill crawler giữa chừng -> resume không crawl lại
- [ ] Test: idempotency - chạy 2 lần cùng batch, số dòng và checksum file Parquet không đổi

**GATE:** Raw replay OK, Silver GeoParquet query được bằng DuckDB Spatial, Dead-letter ghi đúng lỗi.

---

## TUẦN 3 - MULTI-PASS BLOCKING TRÊN LAKEHOUSE

- [ ] `src/propmatch/er/buckets.py` - area bucket 5 mức, price bucket 5 mức, overlap 1 bucket
- [ ] `src/propmatch/er/blocking.py` - 3 pass Union (OR) sử dụng Polars / DuckDB
- [ ] Canonical pair dedup `(min_id, max_id)`, loại self-pair
- [ ] Sub-block limiting: chia đệ quy theo price -> area -> street, ngưỡng 1.000 bản ghi
- [ ] Log mỗi batch: n_raw_union, n_unique_pairs, dedup_ratio, n_blocks_subdivided, n_pairs_dropped
- [ ] Test biên bucket: 29 vs 30.5 m2, 4.9 vs 5.1 triệu - KHÔNG bị loại
- [ ] Đo candidate recall trên tập Synthetic $S$

**GATE:** candidate recall >= 85% trên tập S, boundary test pass, dedup_ratio <= 35%.

---

## TUẦN 4 - SIMILARITY & GÁN NHÃN GROUND TRUTH

- [ ] `src/propmatch/er/similarity.py` - công thức F(A,B), mẫu số động
- [ ] 4 features: text title/desc, area, geo distance decay, pHash
- [ ] Minimum evidence: sum w >= 0.50 và |F| >= 2
- [ ] `src/propmatch/er/conflicts.py` - phân loại hard / soft / same building (quy tắc 100m, 500m)
- [ ] `notebooks/labeling/` - Jupyter + ipywidgets gán nhãn tập Human $H$ (Match, Non-match, Uncertain)
- [ ] Gán nhãn 120-150 cặp trên dữ liệu thật (tập H)

**GATE:** Pilot Gate - >= 30 match, >= 30 non-match, >= 15 cluster trong tập H.

---

## TUẦN 5 - CLUSTERING REFINEMENT & TẦNG GOLD PARQUET

- [ ] `src/propmatch/er/clustering.py` - đồ thị tương đồng, connected components
- [ ] Conflict-driven refinement: quét phát hiện hard conflict, gỡ cạnh yếu nhất
- [ ] Component > 10 hoặc còn unresolved soft conflict -> xuất ra `s3://propmatch/review_queue/`
- [ ] Materialize Gold GeoParquet: `dim_canonical_listing.parquet`, `fact_observation.parquet`, `dim_ward.parquet`
- [ ] Atomic Directory Promotion: ghi vào `_staging_<uuid>/`, validate checksum/row count, promote sang `gold/`
- [ ] Kill-test: kill tiến trình khi đang ghi -> dữ liệu Gold cũ nguyên vẹn, không corrupt

**GATE:** zero false merge trong Gold, review_queue lưu vết đầy đủ.

---

## TUẦN 6 - SPATIAL ANALYTICS & RISK SCORING (DUCKDB SPATIAL)

- [ ] `src/propmatch/risk/scoring.py` - robust z-score / IQR theo nhóm (property_type x ward x area x month)
- [ ] Nhóm < 20 mẫu -> gắn `risk_score_fallback = true`
- [ ] `dbt/models/marts/` - dbt-duckdb spatial joins, tổng hợp giá theo phường
- [ ] Dashboard Metabase: kết nối DuckDB, trực quan hoá heatmap giá và phân bố risk score

**GATE:** dashboard chạy, truy vấn không gian DuckDB Spatial phản hồi < 1 giây.

---

## TUẦN 7 - ĐÁNH GIÁ THỰC NGHIỆM & METRICS

- [ ] `src/propmatch/evaluation/metrics.py` - pair P/R/F1, B-cubed, Rand index
- [ ] Báo cáo riêng tập Synthetic $S$ và tập Human $H$
- [ ] F1 phân tầng theo available_weight_sum
- [ ] Bootstrap 95% Confidence Interval
- [ ] Xuất file log kiểm toán và test matrix vào thư mục `reports/`

**GATE:** Báo cáo thực nghiệm có đầy đủ số liệu định lượng và khoảng tin cậy.

---

## TUẦN 8 - BÁO CÁO & SMOKE TEST

- [ ] Viết báo cáo hoàn chỉnh: Vấn đề, Thiết kế Lakehouse, Thuật toán ER, Đánh giá
- [ ] Smoke test trên máy sạch: `docker compose up -d` -> chạy pipeline -> xuất report <= 20 phút
- [ ] Kiểm tra tổng chi phí = $0
- [ ] Đóng gói tài liệu `docs/adr/`
- [ ] Push GitHub hoàn thiện repo sẵn sàng đưa vào CV

- [ ] `src/propmatch/risk/scoring.py` - robust z-score / IQR theo nhóm
- [ ] Nhóm tham chiếu: loai hinh x ward x area bucket x thang
- [ ] Nhom < 20 mau -> gắn `risk_score_fallback = true`, không điền giá trị
- [ ] `dbt/models/marts/price_by_ward.sql` - gia theo phuong
- [ ] PostGIS: ST_DWithin, ST_Within, spatial join
- [ ] Dashboard Metabase: gia theo ward, phan bo risk score, so sanh candidate vs gold
- [ ] 5 cau hoi phan bien chinh (mục 15) - trang 1 phan tich

**GATE:** dashboard chạy, 5 cau hoi phan bien tra loi duoc bang du lieu that.

---

## TUẦN 7 - ĐÁNH GIÁ

- [ ] `src/propmatch/evaluation/metrics.py` - pair P/R/F1, B-cubed, Rand index
- [ ] False merge / false split - số tuyệt đối + tỷ lệ
- [ ] F1 phân tầng theo available_weight_sum (>=0.75 / 0.50-0.75 / <0.50)
- [ ] Bootstrap 95% CI
- [ ] Báo cáo RIENG tập S và tập H, không trộn
- [ ] Ablation 3 mức: baseline / +geo / +text (cùng test set, cùng candidate gen)
- [ ] pHash optional - nếu không làm, ghi rõ "baseline ER chưa có image matching"
- [ ] Splink optional - stretch goal
- [ ] Caveat list: sub-block, ward_centroid, hard conflict ngoài candidate set

**GATE:** Evaluation Gate - đủ số liệu + khoảng bất định.

---

## TUẦN 8 - BÁO CÁO & SMOKE TEST

- [ ] Viết báo cáo: vấn đề, phương pháp, kết quả, hạn chế
- [ ] Bảng so sánh Tập S vs Tập H
- [ ] `python -m propmatch.evaluation.report` xuất KPI ra `reports/` (chạy trong container etl)
- [ ] Smoke test trên máy sạch: clone -> docker compose up -d -> seed -> pipeline -> report (chạy bằng python -m trong container etl)
- [ ] Đo thời gian, phải <= 30 phút
- [ ] Kiểm tra tổng chi phí = $0
- [ ] `docs/adr/` - viết nội dung 8 ADR
- [ ] Commit lên nhánh develop, push GitHub
- [ ] Buffer - dành cho việc phát sinh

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
