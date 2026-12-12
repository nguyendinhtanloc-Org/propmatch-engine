# propmatch-engine

Hệ thống **Modern Data Lakehouse** (chạy local, chi phí \$0) giải quyết 3 bài toán cốt lõi của dữ liệu tin đăng bất động sản Việt Nam:

1. **Entity Resolution (ER):** Gom các tin đăng trùng lặp từ nhiều môi giới/sàn về một thực thể chuẩn duy nhất (*canonical listing*), cam kết **zero false merge**.
2. **Risk Scoring:** Chấm điểm tin bất thường về giá theo phân bố không gian – thời gian (robust z-score / IQR).
3. **Spatial Analytics:** Phân tích giá rao theo phường, bán kính và khoảng cách thực tế bằng **GeoParquet + DuckDB Spatial**.

**Kiến trúc (v5.0 — Production Local Lakehouse):** MinIO (`pgsty/silo`, Bucket Versioning + Host Cold Backup `./backups/raw/`) + **Redpanda** (Kafka-compatible) + **Apache Iceberg** (ACID / Time Travel) + DuckDB Spatial + Polars + Pydantic + dbt-duckdb + **Dagster** — chạy hoàn toàn trên Docker (\$0).

---

## Kiến trúc & Luồng dữ liệu mục tiêu (v5.0)

```mermaid
flowchart TD
    subgraph ING["1. Multi-Stream Ingestion (Đa luồng song song)"]
        direction LR
        P1["Chợ Tốt API Crawler"]
        P2["Mogi HTML Crawler"]
        P3["Synthetic Seed (556 tin + 7 nhiễu)"]
        Q["Redpanda (Kafka-compatible): topic listings.raw"]
    end

    subgraph RAW["2. Tầng Raw bất biến + Cold Backup"]
        R[("MinIO: raw/source=.../dt=.../batch_uuid.jsonl (Bucket Versioning)")]
        BK[("Host Cold Backup: ./backups/raw/ (ngoài Docker volume)")]
    end

    subgraph SILVER["3. Tầng Silver (Apache Iceberg + Pydantic)"]
        SN["Polars + Pydantic Contract (giá, địa chỉ, tọa độ)"]
        SP[("Iceberg Table: silver.observations (ACID + WKB Geometry)")]
        DLQ[("MinIO: dead_letter/ (Lỗi + Traceback)")]
    end

    subgraph GOLD["4. Tầng ER & Gold (Apache Iceberg)"]
        ER["3-Pass Blocking -> Similarity -> Graph Refinement"]
        GP[("Iceberg Tables: gold.dim_canonical, fact_observation, dim_ward (ACID + Time Travel)")]
        RQ[("review_queue/flagged_clusters")]
    end

    subgraph ANALYTICS["5. Analytics, Risk & Orchestration"]
        direction LR
        DBT["dbt-duckdb + DuckDB Spatial + Risk Scoring"]
        DAG["Dagster Web UI (Assets, Concurrency Lock, Checks)"]
        REP["reports/ & Jupyter Folium"]
    end

    P1 --> Q
    P2 --> Q
    P3 --> Q
    Q -->|Micro-batch Consumer| R
    R -.->|Scheduled Mirror| BK
    R --> SN
    SN -->|Hợp lệ| SP
    SN -->|Parse / Schema lỗi| DLQ
    SP --> ER
    ER -->|Cụm sạch| GP
    ER -->|Size > 10 / Soft Conflict| RQ
    GP --> DBT
    DBT --> REP
    DAG -.->|Điều phối & Giám sát| Q
    DAG -.-> SP
    DAG -.-> GP
    DAG -.-> DBT
```

---

## Chi tiết luồng Entity Resolution (Silver → Gold)

```mermaid
flowchart TD
    IN["Silver GeoParquet (silver/observations.parquet)"] --> BLK["1. 3-Pass Union Blocking (P1: ward+type+area | P2: street+area | P3: ward+price)"]
    BLK --> CF["2. Conflict Filter (Loại hard_conflict & same_building)"]
    CF --> SIM["3. Dynamic Similarity >= 0.82 (Text + Geo + Area + pHash)"]
    SIM --> REF["4. Graph Refinement (Gỡ cạnh yếu nhất nếu vi phạm bắc cầu)"]
    REF --> GATE{"5. Admission Gate: Size <= 10 & 0 soft_conflict?"}
    GATE -->|Đạt| STG["6. Staging _staging_uuid/ + Validation Gate"]
    GATE -->|Không đạt| RQ["review_queue/flagged_clusters.parquet"]
    STG -->|Pass| PROMOTE["7. Atomic Promotion -> gold/*.parquet + manifest.json"]
    STG -->|Fail / Crash| SAFE["Giữ nguyên Gold cũ + dọn sạch staging"]
```

### Nguyên tắc thiết kế xuyên suốt
- **Tách Compute & Storage:** 100% dữ liệu nằm trên MinIO (định dạng mở Parquet/Apache Iceberg); compute chạy in-process bằng Polars, PyIceberg và DuckDB Spatial.
- **No Silent Data Loss:** Bản ghi parse lỗi ghi vào `dead_letter/` kèm traceback; cụm nghi ngờ ghi vào `review_queue/`; `fact_observation + review_queue == silver`.
- **Resilient & ACID:** Đa luồng đầu vào qua Redpanda, chống mất Raw bằng MinIO Bucket Versioning + Host Cold Backup `./backups/raw/`, nâng cấp ACID + Time Travel qua Apache Iceberg và điều phối bằng Dagster.

---

## Tiến độ hiện tại (Hoàn tất Tuần 5 / 10)

| Tuần | Hạng mục | Trạng thái | Bằng chứng |
| :--- | :--- | :--- | :--- |
| **Tuần 1** | Hạ tầng Docker/MinIO/DuckDB Spatial, `common/`, Synthetic Seed, Feasibility Gate | Hoàn tất | [source_decision.md](docs/feasibility/source_decision.md) |
| **Tuần 2** | Crawler + Checkpoint + State 72h, Silver GeoParquet, DLQ, Pipeline CLI | Hoàn tất | `tests/unit/test_silver_*.py`, `test_ingest_resilience.py` |
| **Tuần 3** | Overlapping Buckets, 3-Pass Union Blocking, Sub-block Limiter | Hoàn tất | [week3_blocking_eval.json](reports/week3_blocking_eval.json) (`recall=1.0`, `dedup=31.04%`) |
| **Tuần 4** | Dynamic Similarity, Conflict Classifier, pHash, Human Labeling ($H$) | Hoàn tất | [week4_pilot_synthetic.json](reports/week4_pilot_synthetic.json) (`F1(H)=0.7647`, `P=100%`) |
| **Tuần 5** | Graph Refinement, Gold MVP (Atomic Promotion), Review Queue & Kill-test | Hoàn tất | [week5_gold_audit.json](reports/week5_gold_audit.json) (`0` hard violation, `52/52` pytest) |
| **Tuần 6** | **Nâng cấp:** Raw Versioning + Host Cold Backup (`./backups/raw/`) & Multi-Stream Redpanda | Tiếp theo | — |
| **Tuần 7** | **Nâng cấp:** Apache Iceberg (ACID + Time Travel) & Dagster Orchestration | Kế hoạch | — |
| **Tuần 8** | Spatial Analytics (DuckDB Spatial + dbt marts trên Iceberg) & Risk Scoring | Kế hoạch | — |
| **Tuần 9** | Đánh giá thực nghiệm (P/R/F1, B-cubed, Bootstrap 95% CI, Ablation) | Kế hoạch | — |
| **Tuần 10** | Báo cáo tổng kết, $\ge 8$ ADRs & Smoke Test trên máy sạch ($\le 20$ phút) | Kế hoạch | — |

---

## Bắt đầu nhanh

### 1. Cấu hình môi trường & khởi động Docker
```bash
cp .env.example .env
cd infra/docker && docker compose up -d
```
- MinIO S3 API: `http://localhost:9000` · MinIO Console: `http://localhost:9001` (mặc định `minioadmin` / `minioadmin`).

### 2. Chạy pipeline (trong thư mục `infra/docker/`)
```bash
# Sinh bộ Synthetic Seed (556 tin + 7 loại nhiễu) và đẩy lên MinIO raw/
docker compose exec etl python -m propmatch.ingest.synthetic.seed

# Chạy từng tầng hoặc tái tạo toàn bộ Silver -> Gold từ Raw
docker compose exec etl python -m propmatch.pipeline --stage silver
docker compose exec etl python -m propmatch.pipeline --stage gold
# Hoặc chạy 1 lệnh:
docker compose exec etl python -m propmatch.pipeline --replay-from-raw
```

### 3. Chạy kiểm thử (52 unit + integration tests)
```bash
docker compose exec etl pytest -v
```

### 4. Xem nhanh dữ liệu Gold bằng DuckDB Spatial
```bash
docker compose exec etl python -c "
from propmatch.common.duck import get_duckdb_connection
get_duckdb_connection().sql(\"SELECT canonical_listing_id, property_type, ward_id, canonical_area_m2, canonical_price_median, listing_count FROM read_parquet('s3://propmatch/gold/dim_canonical_listing.parquet') LIMIT 10\").show()
"
```

---

## Cấu trúc thư mục

```text
propmatch-engine/
├── src/propmatch/
│   ├── common/          # config (pydantic), logging JSON, MinIO S3 client, DuckDB Spatial
│   ├── ingest/          # crawler, checkpoint, state 72h, parsers (chotot/mogi), synthetic seed
│   ├── silver/          # chuẩn hoá giá, địa chỉ, tọa độ, Pydantic contract, DLQ, GeoParquet writer
│   ├── er/              # buckets, 3-pass blocking, similarity, conflicts, clustering, gold_writer
│   ├── risk/            # chấm điểm bất thường giá (Tuần 6)
│   └── pipeline.py      # CLI orchestrator (--stage raw|silver|gold|full, --replay-from-raw)
├── infra/docker/        # docker-compose.yml (MinIO/silo, etl, dbt), Dockerfile.etl, Dockerfile.dbt
├── dbt/                 # dbt-duckdb models (staging -> intermediate -> marts -> audit)
├── tests/
│   ├── unit/            # unit tests cho common, ingest, silver, er
│   └── integration/     # Gold idempotency & kill-tests trên MinIO thật
├── docs/
│   ├── proposal/        # proposal.md (source of truth) & task_plan.md (checklist 8 tuần)
│   ├── feasibility/     # sources.md & source_decision.md (kết quả khảo sát Tuần 1)
│   ├── adr/             # Architecture Decision Records
│   └── lessons_learned.md  # Nhật ký lỗi thực tế & bài học kỹ thuật
├── notebooks/           # exploration & gán nhãn Human Ground Truth (label_pairs.ipynb)
└── reports/             # Bằng chứng thực nghiệm từng tuần (week3/4/5 JSON)
```

---

## Tài liệu quan trọng

- [docs/proposal/proposal.md](docs/proposal/proposal.md) — Đặc tả kỹ thuật duy nhất (Source of Truth).
- [docs/proposal/task_plan.md](docs/proposal/task_plan.md) — Kế hoạch & checklist 8 tuần kèm tiêu chí Gate.
- [docs/lessons_learned.md](docs/lessons_learned.md) — Tổng hợp các lỗi thực tế đã gặp và cách khắc phục.
- [docs/feasibility/source_decision.md](docs/feasibility/source_decision.md) — Quyết định chọn nguồn dữ liệu Tuần 1.

## Yêu cầu
- Docker & Docker Compose (toàn bộ thư viện Python được ghim trong `requirements.txt` và cài sẵn trong image `etl`).
