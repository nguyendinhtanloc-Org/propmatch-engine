# propmatch-engine

[![CI — Lakehouse Tests, Smoke Test & dbt](https://github.com/nguyendinhtanloc-Org/propmatch-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/nguyendinhtanloc-Org/propmatch-engine/actions/workflows/ci.yml)
![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)
![Infra Cost: $0](https://img.shields.io/badge/Infra%20Cost-%240%20Local%20Docker-brightgreen.svg)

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

### Giao diện vận hành thực tế (Dagster Global Asset Lineage)

![Dagster Global Asset Lineage](docs/assets/dagster_lineage.jpg)

### Nguyên tắc thiết kế xuyên suốt
- **Tách Compute & Storage:** 100% dữ liệu nằm trên MinIO (định dạng mở Parquet/Apache Iceberg); compute chạy in-process bằng Polars, PyIceberg và DuckDB Spatial.
- **No Silent Data Loss:** Bản ghi parse lỗi ghi vào `dead_letter/` kèm traceback; cụm nghi ngờ ghi vào `review_queue/`; `fact_observation + review_queue == silver`.
- **Resilient & ACID:** Đa luồng đầu vào qua Redpanda, chống mất Raw bằng MinIO Bucket Versioning + Host Cold Backup `./backups/raw/`, nâng cấp ACID + Time Travel qua Apache Iceberg và điều phối bằng Dagster.

---

## Tiến độ hoàn thành (10 / 10 Tuần — Hoàn tất)

| Tuần | Hạng mục | Trạng thái | Bằng chứng |
| :--- | :--- | :--- | :--- |
| **Tuần 1** | Hạ tầng Docker/MinIO/DuckDB Spatial, `common/`, Synthetic Seed, Feasibility Gate | Hoàn tất | [source_decision.md](docs/feasibility/source_decision.md) |
| **Tuần 2** | Crawler + Checkpoint + State 72h, Silver GeoParquet, DLQ, Pipeline CLI | Hoàn tất | `tests/unit/test_silver_*.py`, `test_ingest_resilience.py` |
| **Tuần 3** | Overlapping Buckets, 3-Pass Union Blocking, Sub-block Limiter | Hoàn tất | [week3_blocking_eval.json](reports/week3_blocking_eval.json) (`recall=1.0`, `dedup=31.04%`) |
| **Tuần 4** | Dynamic Similarity, Conflict Classifier, pHash, Human Labeling ($H$) | Hoàn tất | [week4_pilot_synthetic.json](reports/week4_pilot_synthetic.json) (`F1(H)=0.7647`, `P=100%`) |
| **Tuần 5** | Graph Refinement, Gold MVP (Atomic Promotion), Review Queue & Kill-test | Hoàn tất | [week5_gold_audit.json](reports/week5_gold_audit.json) (`0` hard violation) |
| **Tuần 6** | Raw Versioning + Host Cold Backup (`./backups/raw/`) & Multi-Stream Redpanda | Hoàn tất | [week6_ingestion_audit.json](reports/week6_ingestion_audit.json), `test_raw_backup_and_redpanda.py` |
| **Tuần 7** | Apache Iceberg (ACID + Time Travel) & Dagster Orchestration Web UI (`:3000`) | Hoàn tất | `test_iceberg_acid_timetravel.py`, `test_dagster_defs.py` |
| **Tuần 8** | Risk Scoring (Robust Z-Score/IQR), `dbt-duckdb` Spatial Marts & Folium Notebook | Hoàn tất | [week8_spatial_benchmark.json](reports/week8_spatial_benchmark.json) (`101.87 ms`, `dbt 20/20 PASS`) |
| **Tuần 9** | Đánh giá thực nghiệm (P/R/F1, B-cubed, ARI, Bootstrap 95% CI, Ablation 4 mức) | Hoàn tất | [week9_evaluation_report.json](reports/week9_evaluation_report.json) (`66/66 pytest`) |
| **Tuần 10** | Báo cáo tổng kết, 8 ADRs & Smoke Test End-to-End (`7.58s`, \$0) | Hoàn tất | [final_report.md](docs/final_report.md), [docs/adr/](docs/adr/), [smoke_test_timing.log](reports/smoke_test_timing.log) |

---

## Bắt đầu nhanh

### 1. Cấu hình môi trường & khởi động cụm 6 container (\$0)
```bash
cp .env.example .env
cd infra/docker && docker compose up -d
```
- **Dagster Web UI:** `http://localhost:3000` (Assets → *View global asset lineage* → *Materialize all*)
- **MinIO Console:** `http://localhost:9001` (`minioadmin` / `minioadmin`) · **S3 API:** `http://localhost:9000`
- **Iceberg REST Catalog:** `http://localhost:8181` · **Redpanda External:** `localhost:19092`

### 2. Chạy Smoke Test End-to-End, `dbt build` & Toàn bộ 66 Tests (trong `infra/docker/`)
```bash
# Chạy toàn bộ 66 unit + integration tests
docker compose exec etl pytest -v

# Chạy Smoke Test trọn vòng (Seed -> Redpanda -> Backup -> Silver -> Gold -> Risk -> Eval)
docker compose exec etl python /app/scripts/smoke_test.py

# Build & test dbt-duckdb Spatial Marts (20/20 PASS)
docker compose exec dbt dbt build --project-dir /app/dbt --profiles-dir /app/dbt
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

- [docs/final_report.md](docs/final_report.md) — **Báo cáo tổng kết hoàn chỉnh** (Kiến trúc, Kết quả thực nghiệm, Ablation Study, Caveats).
- [docs/adr/](docs/adr/) — **8 Architecture Decision Records (ADR-001 → ADR-008)**.
- [docs/proposal/proposal.md](docs/proposal/proposal.md) — Đặc tả kỹ thuật duy nhất (Source of Truth v5.0).
- [docs/proposal/task_plan.md](docs/proposal/task_plan.md) — Kế hoạch & checklist 10 tuần kèm tiêu chí Gate.
- [docs/lessons_learned.md](docs/lessons_learned.md) — Tổng hợp các lỗi thực tế đã gặp và cách khắc phục.
- [docs/feasibility/source_decision.md](docs/feasibility/source_decision.md) — Quyết định chọn nguồn dữ liệu Tuần 1.

## Yêu cầu
- Docker & Docker Compose (toàn bộ thư viện Python được ghim trong `requirements.txt` và cài sẵn trong image `etl`).
