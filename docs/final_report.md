# BÁO CÁO TỔNG KẾT ĐỒ ÁN DATA ENGINEERING: `propmatch-engine`

**Hệ thống Production Local Lakehouse hợp nhất thực thể đa nguồn (Entity Resolution), chấm điểm rủi ro tin đăng và phân tích giá rao bất động sản theo không gian.**

- **Thời gian thực hiện:** 10 tuần (v5.0 Production Lakehouse Edition)
- **Chi phí hạ tầng:** **\$0** (100% mã nguồn mở chạy trên Docker Compose)
- **Nguồn đặc tả:** [docs/proposal/proposal.md](proposal/proposal.md) · **Nhật ký kỹ thuật:** [docs/lessons_learned.md](lessons_learned.md) · **Quyết định kiến trúc:** [docs/adr/](adr/)

---

## 1. Bài toán & Mục tiêu

Dữ liệu tin đăng bất động sản Việt Nam gặp 3 vấn đề nghiêm trọng khiến thống kê giá trực tiếp bị sai lệch:
1. **Trùng lặp đa nguồn:** Cùng một căn hộ được nhiều môi giới đăng lại với giá khác đơn vị (`"15 triệu/tháng"` vs `"180 triệu/năm"`), địa chỉ viết tắt, tọa độ ghim lệch 10–80 m và ảnh khác URL CDN.
2. **Tin đăng bất thường về giá:** Tin câu tương tác (giá quá thấp) hoặc nhập nhầm kỳ hạn (giá năm ghi thành giá tháng).
3. **Thiếu nền tảng phân tích không gian tin cậy:** Cần tách rời Storage & Compute, chống mất dữ liệu âm thầm (*No Silent Data Loss*), và đảm bảo tính toàn vẹn ACID.

---

## 2. Kiến trúc Production Lakehouse (v5.0)

| Lớp kiến trúc | Công nghệ (\$0 Open-Source) | Vai trò cốt lõi |
| :--- | :--- | :--- |
| **Multi-Stream Ingestion** | **Redpanda** (Kafka-compatible) + `crawler.py` (Chợ Tốt, Mogi) + `seed.py` | Lớp đệm 3 partitions, FIFO theo `source_name`, `acks="all"`, `retries=5`, `max_in_flight=1`, fallback trực tiếp MinIO. |
| **Immutable Raw + DR** | **MinIO (`pgsty/silo`)** + Bucket Versioning + Host Cold Backup `./backups/raw/` | Partition append-only `raw/source=.../dt=.../batch_<uuid>.jsonl` (ngày VN UTC+7), sao lưu SHA-256 tách rời Docker volume. |
| **ACID Table Format** | **Apache Iceberg** (`pyiceberg` + `tabulario/iceberg-rest:1.6.0`) | ACID Snapshot Commit, Optimistic Concurrency Control, Schema Enforcement, Time Travel (lưu hình học WKB). |
| **Transform & Quality** | **Polars + Pydantic + DLQ + `dbt-duckdb`** | Chuẩn hoá giá/địa chỉ/tọa độ, đẩy bản ghi lỗi sang `dead_letter/`, 5 dbt models + 15 data tests (gồm Zero False Merge). |
| **ER & Risk Engine** | **NetworkX + DuckDB Spatial + NumPy/SciPy** | 3-Pass Union Blocking, Dynamic Similarity, Graph Refinement (`review_queue/`), Robust Z-Score/IQR (`fallback < 20` mẫu). |
| **Orchestration** | **Dagster** (Web UI `:3000`) | 5 Software-Defined Assets, 2 Asset Checks, `max_concurrent_runs: 1`, Schedule 02:00 giờ VN. |

---

## 3. Kết quả thực nghiệm & Đối chiếu Tiêu chí Thành công

### 3.1 So sánh Tập Synthetic ($S$) và Tập Human Ground Truth ($H$) *(tách biệt tuyệt đối)*

| Chỉ số đánh giá | Tập Synthetic $S$ (`556` tin, `409` cặp thật) | Tập Human $H$ (`112` cặp Chợ Tốt thật) | Ngưỡng Gate | Kết quả |
| :--- | :---: | :---: | :---: | :---: |
| **Candidate Recall (3-Pass Blocking)** | **`1.0000`** (`409/409`) | — | $\ge 0.85$ | **PASS** |
| **Blocking `dedup_ratio`** | **`32.22%`** | — | $\le 35\%$ | **PASS** |
| **Pair Precision (ngưỡng `0.82`)** | **`0.9950`** (`FP=2`) | **`1.0000`** (`0 FP`) | Cao nhất có thể | **PASS** |
| **Pair Recall (ngưỡng `0.82`)** | **`0.9804`** (`FN=8`) | **`0.6190`** | — | **PASS** |
| **Pair F1-Score (ngưỡng `0.82`)** | **`0.9877`** | **`0.7647`** | $\ge 0.70$ (trên $H$) | **PASS** |
| **Bootstrap 95% CI (1.000 trials)** | **`[0.9800, 0.9949]`** | — | Có khoảng bất định | **PASS** |
| **B-cubed F1 / Adjusted Rand Index** | **`0.9968` / `0.9915`** | — | — | **PASS** |

### 3.2 Ablation Study trên Tập Synthetic $S$ (ngưỡng `0.82`)

| Cấu hình đặc trưng | TP | False Merge (FP) | False Split (FN) | Precision | Recall | **F1-Score** |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| 1. Baseline (Area only) | 409 | 3.096 | 0 | 0.1167 | 1.0000 | `0.2090` |
| 2. + Geo Distance Decay | 318 | 1.598 | 91 | 0.1660 | 0.7775 | `0.2735` |
| 3. + Text Title/Desc | 407 | 1.379 | 2 | 0.2279 | 0.9951 | `0.3708` |
| 4. **Full (+ Image pHash)** | **401** | **2** | **8** | **0.9950** | **0.9804** | **`0.9877`** |

### 3.3 Kiểm định Vận hành, Chất lượng & Hiệu năng

| Hạng mục kiểm định | Kết quả đo được | Bằng chứng lưu trong repo |
| :--- | :--- | :--- |
| **Zero False Merge (Gold)** | `0` hard conflict, `0` cặp intra-cluster `> 500m`, bảo toàn `100%` số dòng | `reports/week5_gold_audit.json`, `dbt/tests/assert_no_intra_cluster_gt_500m.sql` |
| **Kill-test & Idempotency** | 3/3 kill-test pass (Gold cũ nguyên vẹn, 0 rác `_staging_`) | `tests/integration/test_gold_kill_test.py` |
| **DR Backup & Multi-stream Redpanda** | Backup/Restore khớp `100%` SHA-256; 3 producer song song `60/60` tin | `tests/integration/test_raw_backup_and_redpanda.py`, `reports/week6_ingestion_audit.json` |
| **Apache Iceberg ACID & Time Travel** | Time Travel v1/v2 pass; DuckDB Spatial đọc trực tiếp `iceberg_scan` | `tests/integration/test_iceberg_acid_timetravel.py` |
| **Spatial Query & dbt-duckdb** | Spatial self-join 500m: **`101.87 ms`** (`< 1s`); `dbt build`: **20/20 PASS** (`0.80s`) | `reports/week8_spatial_benchmark.json` |
| **Toàn bộ Test Suite** | **66/66 pytest PASSED** (`16.77s`) | `tests/unit/` + `tests/integration/` |
| **Chi phí hạ tầng** | **\$0** (6 container mã nguồn mở trên Docker Compose) | `infra/docker/docker-compose.yml` |

---

## 4. Hạn chế đã ghi nhận (Caveats) & Hướng mở rộng

1. **Tập Human $H$** được gán nhãn trên `112` cặp Chợ Tốt thật (`Precision=1.0`, `F1=0.7647`), cần mở rộng thêm cặp đa nguồn Chợ Tốt ↔ Mogi để nâng cao độ phủ kiểm định.
2. **Sub-block Limiter (`<= 1.000`):** Có thể bỏ sót một phần cặp nếu dữ liệu tập trung quá dày (`> 50k` tin) trong cùng 1 phường.
3. **Tin `geo_confidence='ward_centroid'`:** Không kích hoạt `hard_conflict` theo khoảng cách 500m để tránh loại nhầm.
4. **Lộ trình mở rộng (ADR-008):** Khi dữ liệu Raw vượt `50 GB` hoặc truy vấn không gian vượt `5 phút`, giữ nguyên 100% lớp Storage (**MinIO + Apache Iceberg**) và Orchestration (**Dagster + Redpanda**), chỉ nâng cấp lớp Compute từ DuckDB/NetworkX sang Spark/Trino.
