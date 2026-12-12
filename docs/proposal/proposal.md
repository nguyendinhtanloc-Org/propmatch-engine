# PROPOSAL: Real Estate Listing Intelligence Platform
## (Production Local Lakehouse Edition — v5.0)

**Đặc tả kỹ thuật mức Production-Ready (\$0 Cloud Cost, 10 tuần): MinIO (Versioning + Backup) + Redpanda + Apache Iceberg + DuckDB Spatial + Polars + dbt-duckdb + Dagster**

Tên đề tài: **Hệ thống Lakehouse hợp nhất thực thể đa nguồn, chấm điểm rủi ro tin đăng và phân tích giá rao bất động sản theo không gian.**

---

## 1. MỤC ĐÍCH & PHẠM VI

Tài liệu này định nghĩa kiến trúc **Modern Data Lakehouse** hoàn chỉnh, chạy cục bộ (local single-node cluster) với chi phí **$0**, giải quyết ba bài toán cốt lõi của ngành dữ liệu Bất động sản (PropTech):
1. **Entity Resolution (ER):** Khử trùng lặp tin đăng đa nguồn (nhiều môi giới/chủ nhà cùng đăng một bất động sản trên các sàn khác nhau với mô tả, giá và tọa độ lệch nhau).
2. **Risk Scoring:** Phát hiện tin đăng bất thường về giá và kỳ hạn thanh toán (dựa trên phân phối thống kê theo cụm không gian - thời gian).
3. **Spatial Analytics:** Phân tích giá rao theo không gian địa lý (phường/xã, bán kính, khoảng cách thực tế) sử dụng định dạng chuẩn mở **GeoParquet** và engine **DuckDB Spatial**.

Hệ thống được thiết kế theo tư duy **Production-Grade Engineering**:
- **Tách rời tuyệt đối giữa Compute và Storage:** Storage nằm 100% trên Object Storage MinIO dưới định dạng mở; Compute in-process siêu nhẹ qua Polars và DuckDB Spatial (embedded trong container ETL).
- **Nguyên tắc "No Silent Data Loss" (Không mất dữ liệu âm thầm):** Mọi lỗi schema hay HTTP đều được lưu vết vào Dead-Letter Storage kèm error traceback.
- **Bằng chứng thực nghiệm (Evidence-based):** Mọi tuyên bố về chất lượng (F1-score, candidate recall, logical idempotency) đều phải đi kèm script đo đạc và file log định lượng trong `reports/`.

### 1.1 Ngoài phạm vi (Non-goals)
- Dịch vụ đám mây có trả phí (AWS, GCP, Azure).
- Cụm tính toán phân tán nặng (Spark cluster, Kubernetes) — không cần thiết cho quy mô dưới 1 triệu tin đăng.
- HMAC contact hashing và quy trình bảo vệ dữ liệu cá nhân theo pháp luật chuyên ngành.
- Giao diện web BI bên thứ ba (Metabase không hỗ trợ native driver DuckDB; toàn bộ kết quả phân tích, bản đồ nhiệt và biểu đồ được trực quan hoá trực tiếp qua **Jupyter Analytics Notebook** với `folium/matplotlib` và báo cáo KPI tự động).
- Thư viện Probabilistic linkage hộp đen của bên thứ ba (như Splink).

### 1.2 Sản phẩm bàn giao chính (Deliverables)
- **Hạ tầng \$0 (Docker Compose):** MinIO (`pgsty/silo`, bật Bucket Versioning + Cold Backup `./backups/raw/`), **Redpanda** (Kafka-compatible event buffer cho đa luồng đầu vào), **Apache Iceberg REST Catalog**, **Dagster** (Asset-centric Orchestrator + Web UI), Container ETL (Python 3.12, Polars, PyIceberg, DuckDB Spatial, GeoPandas), Container `dbt-duckdb`.
- **Multi-Stream Ingestion & Fallback Engine:** Nhiều crawler (Chợ Tốt API, Mogi HTML) và **Synthetic Seed Generator** đẩy song song vào Redpanda topic `listings.raw` → micro-batch consumer ghi append-only theo partition vào MinIO Raw, đảm bảo không mất dữ liệu và chống nghẽn.
- **ACID Data Lakehouse Storage:** Phân tầng Medallion trên MinIO (`raw/` → `silver` → `gold`), nâng cấp tầng Silver/Gold sang **Apache Iceberg** (ACID transactions, Optimistic Concurrency Control, Schema Enforcement, Time Travel) với cột hình học chuẩn GeoParquet/WKB cho DuckDB Spatial.
- **Entity Resolution Engine:** Multi-pass Blocking (Union), Overlapping Buckets, Dynamic Denominator Scoring, Conflict-Driven Graph Refinement (cam kết **Zero False Merge** trong Gold).
- **Orchestration & Observability:** Dagster quản lý toàn bộ chuỗi Asset (`raw` → `silver` → `gold` → `dbt_marts`), Concurrency Lock, Schedule/Sensor, Data Lineage và Asset Checks (DLQ, Zero False Merge, Row Conservation).
- **Bộ dữ liệu kiểm định & Báo cáo thực nghiệm:** Tập Synthetic ($S \approx 556$ bản ghi) và Tập Human Ground Truth ($H \approx 120$ cặp) kèm test runner tự động xuất file log/metrics trong `reports/`.
- **Khả năng Replay, Backup & Smoke test:** Tái lập 100% kết quả từ Raw Data (hoặc khôi phục từ `./backups/raw/`) trong vòng 15–20 phút trên máy sạch.

---

## 2. KIẾN TRÚC DATA LAKEHOUSE & MA TRẬN SOURCE OF TRUTH (SoT)

### 2.1 Sơ đồ luồng dữ liệu (Architecture Diagram — v5.0)

```mermaid
flowchart TD
    subgraph ING["1. Multi-Stream Ingestion (Đa luồng song song)"]
        direction LR
        P1["Chợ Tốt Crawler"]
        P2["Mogi Crawler"]
        P3["Synthetic Seed"]
        Q["Redpanda (Kafka-compatible)\nTopic: listings.raw"]
    end

    subgraph RAW["2. Immutable Raw + Cold Backup"]
        R[("MinIO: raw/source=.../dt=.../batch_uuid.jsonl\n(Append-only + Bucket Versioning)")]
        BK[("Host Cold Backup (./backups/raw/)\nTách rời Docker volume minio_data")]
    end

    subgraph SILVER["3. Silver Lakehouse (Apache Iceberg + Pydantic)"]
        SN["Polars + Pydantic Contract\nChuẩn hoá giá, địa chỉ, tọa độ"]
        SP[("Iceberg Table: silver.observations\n(ACID + Schema Enforcement + WKB Geometry)")]
        DLQ[("MinIO: dead_letter/*.jsonl\n(Lỗi + Traceback)")]
    end

    subgraph GOLD["4. ER Engine & Gold Lakehouse (Apache Iceberg)"]
        ER["3-Pass Blocking -> Similarity\n-> Conflict-Driven Graph Refinement"]
        GP[("Iceberg Tables: gold.*\ndim_canonical_listing, fact_observation, dim_ward\n(ACID Snapshot + OCC + Time Travel)")]
        RQ[("Iceberg / Parquet: review_queue.flagged_clusters")]
    end

    subgraph ANALYTICS["5. Analytics, Risk & Orchestration"]
        direction LR
        DBT["dbt-duckdb + DuckDB Spatial\nMarts + Risk Scoring (Z-score / IQR)"]
        DAG["Dagster Control Plane\nAssets, Schedules, Concurrency Lock, Checks"]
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

### 2.2 Ma trận phân định Source of Truth (SoT Matrix)

| Tầng lưu trữ | Định dạng / Engine | Đường dẫn / Bảng | Vai trò & Thẩm quyền (SoT) | Tính biến đổi (Mutability) |
| :--- | :--- | :--- | :--- | :--- |
| **Ingestion Buffer** | Redpanda (Kafka API) | Topic `listings.raw` | Lớp đệm chống nghẽn cho nhiều luồng producer đẩy song song; hỗ trợ retry & replay theo offset. | Retention có hạn (7 ngày) |
| **Raw (Bronze)** | JSONL (MinIO Versioning) | `s3://propmatch/raw/source={src}/dt={date}/batch_{uuid}.jsonl` | **Primary Immutable SoT**. Cội nguồn duy nhất của dữ liệu gốc, dùng để Replay toàn hệ thống. | Tuyệt đối không sửa (Append-only) |
| **Cold Backup** | JSONL (Host Disk) | `./backups/raw/` (ngoài Docker volume) | **Disaster Recovery Copy**. Chống mất dữ liệu crawl thật khi volume `minio_data` bị xoá/hỏng. | Sync định kỳ (mirror) |
| **Dead-Letter (DLQ)** | JSONL | `s3://propmatch/dead_letter/{source}/{ts}.jsonl` | Lưu bản ghi hỏng format, sai schema kèm traceback để audit và sửa parser. | Append-only |
| **Silver** | **Apache Iceberg** (Parquet + WKB Geometry) | `iceberg.silver.observations` (trên MinIO) | **Curated SoT**. Quan sát đã chuẩn hoá giá, địa chỉ, toạ độ; có ACID, Schema Enforcement & Time Travel. | ACID Snapshot Append/Merge |
| **Gold - Dim/Fact** | **Apache Iceberg** (Parquet + WKB Geometry) | `iceberg.gold.dim_canonical_listing`, `fact_observation`, `dim_ward` | **Business SoT**. Thực thể chuẩn duy nhất (Canonical Entities) & lịch sử quan sát; chống concurrent write bằng OCC. | ACID Snapshot Commit (Time Travel) |
| **Review Queue** | Iceberg / Parquet | `s3://propmatch/review_queue/` | **Quarantine SoT**. Cụm tin xung đột (`size > 10` hoặc `soft_conflict`), tuyệt đối không vào Gold. | Snapshot per run |
| **DuckDB / dbt** | In-Process / Ephemeral | DuckDB Spatial + `dbt-duckdb` | **Derived / Compute Engine**. Đọc trực tiếp bảng Iceberg trên MinIO, không lưu state lâu dài. | Tạm thời (Transient) |

---

## 3. INGESTION, CRAWLER & TÍNH BỀN VỮNG (RESILIENCE)

### 3.1 Quy tắc thu thập (Crawling Protocol)
- **Tôn trọng hạ tầng sàn:** Rate limit tối đa 1 request / 2 giây. Luân phiên User-Agent từ `config/user_agents.txt`.
- **Cơ chế Retry có trật tự:** Tối đa 3 lần với Exponential Backoff kèm Jitter ngẫu nhiên ($2^n + \text{rand}(0, 1)$ giây).
- **Bắt và ghi nhận Soft-delete:**
  - HTTP 200 kèm banner "Tin đã hết hạn" $\rightarrow$ gắn cờ `suspected_removed`.
  - HTTP 200 kèm banner "Đã giao dịch/Đã cho thuê" $\rightarrow$ gắn cờ `removed`.
  - HTTP 301/302 Redirect $\rightarrow$ theo dõi redirect; nếu về trang chủ $\rightarrow$ `suspected_removed`.
  - HTTP 404/410 $\rightarrow$ `removed`.
- **Cơ chế ân hạn (Grace Period 72h):** Tin ở trạng thái `suspected_removed` nếu xuất hiện lại trong vòng 72 giờ sẽ được hoàn nguyên về `active`. Chỉ chuyển hẳn sang `removed` sau khi vắng mặt qua 3 chu kỳ crawl liên tiếp và vượt quá 72 giờ.

### 3.2 Chiến lược bảo hiểm dự án (Fallback Strategy)
- **Nhánh A (Real-world Crawl):** Thu thập dữ liệu thực tế từ 1–2 sàn BĐS Việt Nam (như Chot.vn, BDS.com.vn) trong giới hạn cho phép.
- **Nhánh B (Synthetic Seed Dataset):** Bộ sinh dữ liệu mẫu gồm $\approx 500$ tin gốc từ thực tế và nhân bản có kiểm soát với **7 loại nhiễu thực tế**:
  1. *Diện tích sai lệch:* $\pm 3\%$ đến $\pm 7\%$ (do làm tròn hoặc trừ tường/ban công).
  2. *Giá và chu kỳ thanh toán:* Cùng mức giá nhưng sàn A ghi "15 triệu/tháng", sàn B ghi "180 triệu/năm", sàn C ghi "15 tr".
  3. *Địa chỉ nhiễu:* Viết tắt, đảo thứ tự ("Đường D2, P.25, Bình Thạnh" vs "Nguyễn Gia Trí, Phường 25, Q.BT").
  4. *Tọa độ lệch bán kính:* Lệch ngẫu nhiên trong bán kính $10\text{m} - 80\text{m}$ (đặc thù định vị nhà hẻm).
  5. *Lệch loại hình:* "Căn hộ mini" vs "Chung cư mini" vs "Phòng trọ cao cấp".
  6. *Mô tả cắt ngắn / thêm từ khóa môi giới:* Thêm "chính chủ miễn trung gian", "hoa hồng môi giới".
  7. *Trùng lặp ảnh (pHash):* Giả lập ảnh bị nén lại, đổi metadata EXIF.
- **Quy tắc vàng:** Cả Nhánh A và Nhánh B **dùng chung 100% pipeline** (Raw $\rightarrow$ Silver $\rightarrow$ ER $\rightarrow$ Gold). Không có bất kỳ dòng code riêng nào cho dữ liệu synthetic.

### 3.3 Đảm bảo "No Silent Data Loss" (DLQ & Checkpoint)
- Khi quá trình parse dữ liệu gặp lỗi (HTML bị sàn đổi cấu trúc, JSON thiếu trường bắt buộc): Payload gốc được ghi ngay vào `s3://propmatch/dead_letter/{source}/{timestamp}.jsonl` kèm chi tiết lỗi và traceback.
- **Atomic Checkpoint:** Crawler ghi checkpoint mỗi 200 trang hoặc 60 giây vào MinIO dưới dạng file tạm `checkpoint.json.tmp-<uuid>` rồi copy đè lên `checkpoint.json`. Nếu tiến trình bị kill, crawler resume an toàn từ checkpoint hợp lệ gần nhất.

### 3.4 Multi-Stream Ingestion (Redpanda) & Raw Cold Backup (Nâng cấp v5.0 — Tuần 6)
- **Xử lý đa luồng đầu vào (Redpanda):** Thay vì để nhiều crawler ghi trực tiếp đụng nhau trên cùng đường dẫn, mọi producer (Chợ Tốt, Mogi, Synthetic, hoặc nguồn mở rộng) đẩy bản ghi JSON kèm `source_name` và `event_id` vào topic `listings.raw` trên **Redpanda** (tương thích 100% Kafka API, 1 container nhẹ). Một micro-batch consumer đọc từ topic và ghi **append-only** ra MinIO theo đường dẫn phân vùng `raw/source={src}/dt={YYYY-MM-DD}/batch_{uuid}.jsonl` → 100% không xung đột khi nhiều luồng ghi đồng thời.
- **Chống mất dữ liệu Raw (Versioning + Host Cold Backup):**
  - Bật **MinIO Bucket Versioning** cho bucket `propmatch` để ngăn ghi đè/xoá nhầm.
  - Thiết lập cơ chế backup định kỳ (chạy tự động qua Dagster hoặc CLI) đồng bộ toàn bộ `s3://propmatch/raw/` ra thư mục host độc lập `./backups/raw/` (nằm ngoài Docker volume `minio_data`). Nếu volume bị xoá (như `docker compose down -v`), có thể khôi phục nguyên vẹn 100% dữ liệu crawl thật chỉ bằng 1 lệnh restore.

---

## 4. ENTITY RESOLUTION (ER) ENGINE

### 4.1 Multi-pass Blocking (Union / OR Strategy)

| Pass | Blocking Key | Mục đích kỹ thuật |
| :---: | :--- | :--- |
| **Pass 1** | `ward_id` + `property_type` | Gom cụm diện rộng với chi phí thấp nhất |
| **Pass 2** | `street_norm` + `area_bucket` | Cứu các tin thiếu `ward_id` hoặc phân loại sai `property_type` |
| **Pass 3** | `ward_id` + `price_bucket` | Cứu các tin ghi địa chỉ mập mờ, mất tên đường |

*Nguyên tắc:* Cả 3 pass được kết hợp bằng phép **Union (OR)**. Tuyệt đối không dùng phép Giao (AND) vì sẽ loại bỏ oan các tin bị khuyết trường, làm tụt tỷ lệ `candidate_recall`.

### 4.2 Overlapping Buckets (Giải quyết lỗi biên)
- **Bucket diện tích (m²):** Gồm 5 mức ($0-20$, $20-30$, $30-50$, $50-80$, $>80$). Mỗi tin được xếp vào bucket của nó và **trượt 1 bucket liền kề bên phải** (ví dụ: $29\text{ m}^2$ và $30.5\text{ m}^2$ cùng nằm chung bucket mở rộng $20-50$).
- **Bucket giá:** Chuẩn hoá về triệu VND/tháng, áp dụng cơ chế 5 mức và trượt gối 1 bucket tương tự.

### 4.3 Giới hạn Sub-block & Khử trùng cặp trùng lặp
- Cặp candidate được chuẩn hoá thứ tự ID: $(\min(id_A, id_B), \max(id_A, id_B))$ và loại bỏ self-pair ($id_A = id_B$).
- **Sub-block Limiting:** Nếu một khối blocking vượt quá $1.000$ bản ghi, hệ thống đệ quy chia nhỏ khối theo: `price_bucket` $\rightarrow$ `area_bucket` $\rightarrow$ `street_norm` cho tới khi mỗi sub-block $\le 1.000$ tin.
- **Log định lượng:** Mỗi lần chạy đều ghi nhận vào báo cáo: `n_raw_pairs`, `n_unique_pairs`, `dedup_ratio`, `n_blocks_subdivided`, `n_pairs_dropped_by_subblock`.

### 4.4 Similarity Scoring với Mẫu số động (Dynamic Denominator)
Cho cặp tin $A$ và $B$, gọi $F(A, B)$ là tập hợp các đặc trưng (features) khả dụng đồng thời trên cả $A$ và $B$. Điểm tương đồng $S(A, B)$ được tính theo công thức:

$$S(A, B) = \frac{\sum_{i \in F(A, B)} w_i \cdot s_i(A, B)}{\sum_{i \in F(A, B)} w_i}$$

- **Hệ số trọng số:** Text title/desc: $w = 0.30$; Diện tích: $w = 0.20$; Vị trí không gian: $w = 0.25$; Hash ảnh: $w = 0.15$.
- **Lợi ích mẫu số động:** Nếu một cặp thiếu ảnh, mẫu số chia sẽ là $0.30 + 0.20 + 0.25 = 0.75$ (thay vì cố định $1.0$). Điều này giúp ngưỡng tương đồng (ví dụ $0.82$) giữ nguyên tính nhất quán, không phạt oan các tin đăng thiếu thông tin không bắt buộc.
- **Ngưỡng bằng chứng tối thiểu (Minimum Evidence):** Cặp tin chỉ được tính điểm nếu tổng trọng số $\sum w_i \ge 0.50$ và có ít nhất 2 đặc trưng khả dụng. Nếu không, gán nhãn `insufficient_evidence` và từ chối match tự động.

### 4.5 Phân loại xung đột & Tinh chỉnh cụm (Conflict-Driven Refinement)

| Loại xung đột | Điều kiện không gian / dữ liệu | Hành động xử lý |
| :--- | :--- | :--- |
| **Hard Conflict** | 2 tin có tọa độ `high_confidence` và khoảng cách $> 500\text{ m}$, hoặc loại hình mâu thuẫn hoàn toàn (Đất nền vs Căn hộ) | Xóa bỏ liên kết cạnh, **tuyệt đối không gom cụm** |
| **Soft Conflict** | Khoảng cách từ $100\text{ m} - 500\text{ m}$, hoặc diện tích chênh lệch từ $10\% - 20\%$ | Hạ trọng số đóng góp vào cụm, đưa vào danh sách nghi ngờ |
| **Same Building** | Khoảng cách $\le 100\text{ m}$ nhưng diện tích/giá khác biệt | Nhận diện cùng tòa nhà, không merge thành cùng một căn hộ |

**Thuật toán Cluster Admission & Refinement (Đảm bảo Zero False Merge):**
1. Dựng đồ thị tin đăng với các cạnh có trọng số $S(A, B) \ge 0.82$.
2. Tìm các thành phần liên thông (Connected Components).
3. Với mỗi component: Duyệt toàn bộ các cặp bên trong. Nếu phát hiện bất kỳ cặp nào có **Hard Conflict**, hệ thống kích hoạt cơ chế gỡ cạnh yếu nhất (lowest similarity edge), tính toán lại component cho đến khi triệt tiêu hoàn toàn vi phạm.
4. Nếu sau tinh chỉnh, kích thước cụm $> 10$ tin đăng hoặc vẫn còn Soft Conflict chưa giải quyết: Chuyển toàn bộ cụm sang **`s3://propmatch/review_queue/`** để kiểm toán thủ công.
5. Chỉ các cụm sạch, thỏa mãn $100\%$ ràng buộc mới được ghi nhận vào `dim_canonical_listing` trong Gold.

---

## 5. TẦNG BẢN LƯU VÀ PHÂN TÍCH KHÔNG GIAN (DUCKDB SPATIAL)

### 5.1 Cấu trúc lược đồ dữ liệu Parquet (Schema Definitions)

Toàn bộ dữ liệu tại tầng Silver và Gold được tổ chức dưới định dạng **GeoParquet** chuẩn OGC quốc tế. Cột hình học không gian bắt buộc là kiểu `geometry` (chứa WKB kèm metadata CRS EPSG:4326), được xuất thông qua thư viện `geopandas.to_parquet()`.

#### Lược đồ Tầng Silver: `s3://propmatch/silver/observations.parquet`
```sql
observation_id          UUID,                -- Khóa chính quan sát
source_name             VARCHAR,             -- Tên sàn (chotot, batdongsan, mogi)
source_listing_id       VARCHAR,             -- Mã tin đăng từ sàn nguồn
observed_at             TIMESTAMP_TZ,        -- Thời điểm quan sát
last_crawled_at         TIMESTAMP_TZ,        -- Lần cào thành công gần nhất
title                   VARCHAR,             -- Tiêu đề tin đăng
url                     VARCHAR,             -- Đường dẫn bài đăng gốc
price_vnd_per_month     DECIMAL(15, 2),      -- Giá chuẩn hoá về VNĐ/tháng
price_period_raw        VARCHAR,             -- Chuỗi giá gốc ("15 triệu/tháng", "1.8 tỷ/năm")
price_normalization_ok  BOOLEAN,             -- Cờ chuẩn hoá giá thành công
price_period_suspect    BOOLEAN,             -- Cờ nghi ngờ nhầm kỳ hạn giá
area_m2                 DECIMAL(8, 2),       -- Diện tích chuẩn hoá (m2)
property_type           VARCHAR,             -- Loại hình BĐS
ward_id                 INTEGER,             -- Mã định danh phường/xã
ward_name               VARCHAR,             -- Tên phường/xã
street_norm             VARCHAR,             -- Tên đường đã chuẩn hoá (bỏ số nhà/viết tắt)
address_text            VARCHAR,             -- Địa chỉ thô ban đầu
geometry                GEOMETRY,            -- Cột GeoParquet Point (WGS 84, EPSG:4326)
geo_confidence          VARCHAR,             -- 'high_confidence', 'ward_centroid', 'unknown'
image_urls              VARCHAR[],           -- Danh sách link ảnh
image_hashes            VARCHAR[],           -- Danh sách pHash ảnh
status                  VARCHAR,             -- 'active', 'suspected_removed', 'removed'
raw_payload_hash        VARCHAR,             -- SHA-256 đối chiếu raw response
algorithm_version       VARCHAR              -- Phiên bản thuật toán xử lý
```

#### Lược đồ Tầng Gold: `s3://propmatch/gold/dim_canonical_listing.parquet`
```sql
canonical_listing_id    UUID,                -- Khóa chính thực thể đại diện duy nhất
property_type           VARCHAR,             -- Loại hình chuẩn
ward_id                 INTEGER,             -- Mã phường/xã
canonical_address       VARCHAR,             -- Địa chỉ chuẩn thống nhất
canonical_area_m2       DECIMAL(8, 2),       -- Diện tích đại diện (trung vị)
canonical_price_mean    DECIMAL(15, 2),      -- Giá trung bình các tin trùng lặp
canonical_price_median  DECIMAL(15, 2),      -- Giá trung vị
listing_count           INTEGER,             -- Số lượng tin đăng gom vào căn này
geometry                GEOMETRY,            -- Tọa độ đại diện (GeoParquet Point)
effective_from          TIMESTAMP_TZ,        -- Hiệu lực từ
effective_to            TIMESTAMP_TZ,        -- Hiệu lực đến
algorithm_version       VARCHAR              -- Phiên bản ER Engine
```

#### Lược đồ Tầng Gold: `s3://propmatch/gold/fact_observation.parquet`
```sql
observation_id          UUID,                -- Khóa ngoại trỏ về silver.observations
canonical_listing_id    UUID,                -- Khóa ngoại trỏ về dim_canonical_listing
observed_at             TIMESTAMP_TZ,        -- Thời điểm quan sát
algorithm_version       VARCHAR              -- Phiên bản thuật toán
```

### 5.2 Truy vấn không gian & Cấu hình DuckDB S3

DuckDB nhúng (embedded trong container ETL) nạp extension `httpfs` và `spatial` để xử lý không gian trực tiếp trên tệp GeoParquet lưu ở MinIO:

```sql
-- Cài đặt và tải các extension bắt buộc
INSTALL httpfs;
LOAD httpfs;
INSTALL spatial;
LOAD spatial;

-- Khởi tạo thông tin xác thực MinIO S3 (chạy local qua HTTP)
CREATE SECRET s3_minio (
    TYPE S3,
    KEY_ID 'minioadmin',
    SECRET 'minioadmin',
    ENDPOINT 'minio:9000',
    USE_SSL false,
    URL_STYLE 'path'
);

-- Truy vấn không gian: Tìm các cặp tin đăng trong bán kính 200 mét
-- Sử dụng trực tiếp cột geometry của GeoParquet và tính khoảng cách mặt cầu geodesic (trả về mét)
SELECT 
    a.observation_id AS id_a,
    b.observation_id AS id_b,
    ST_Distance_Spheroid(a.geometry, b.geometry) AS distance_meters
FROM read_parquet('s3://propmatch/silver/observations.parquet') a
JOIN read_parquet('s3://propmatch/silver/observations.parquet') b
  ON a.observation_id < b.observation_id
WHERE a.geo_confidence = 'high_confidence' 
  AND b.geo_confidence = 'high_confidence'
  -- Lọc cặp tin có khoảng cách trong vòng 200 mét trên mặt cầu WGS84
  AND ST_Distance_Spheroid(a.geometry, b.geometry) <= 200.0;
```

### 5.3 Risk Scoring (Phát hiện bất thường)
- Tính toán chỉ số `listing_risk_score` bằng phương pháp thống kê **Robust Z-Score** và **Interquartile Range (IQR)**:
  $$\text{IQR} = Q_3 - Q_1, \quad \text{Lower Bound} = Q_1 - 1.5 \cdot \text{IQR}, \quad \text{Upper Bound} = Q_3 + 1.5 \cdot \text{IQR}$$
- Gom nhóm thống kê theo: `property_type` $\times$ `ward_id` $\times$ `area_bucket` $\times$ tháng quan sát.
- **Quy tắc an toàn mẫu:** Mỗi nhóm phải có tối thiểu 20 tin đăng. Nếu dưới 20 tin, bật cờ `risk_score_fallback = true` và không tự suy diễn điểm số.

---

## 6. ACID TABLE FORMAT (ICEBERG), ORCHESTRATION (DAGSTER) & REPLAYABILITY

### 6.1 Tiến hoá từ Atomic Staging (Tuần 5) sang Apache Iceberg ACID (Tuần 7)
- **Giai đoạn MVP (Tuần 1–5 — đã hoàn tất & kiểm chứng):** Ghi tầng Gold bằng cơ chế `_staging_{uuid}/` → Validation Gate → `put_atomic` kèm `manifest.json` + kill-test chứng minh dữ liệu cũ nguyên vẹn khi tiến trình bị ngắt giữa chừng.
- **Giai đoạn Production (Tuần 7 — nâng cấp v5.0):** Thay plain Parquet ở Silver và Gold bằng **Apache Iceberg** (PyIceberg + REST Catalog nhẹ chạy Docker trên MinIO, đọc trực tiếp bằng DuckDB `iceberg` extension):
  1. **ACID Snapshot Commit:** Reader chỉ nhìn thấy snapshot hoàn chỉnh; lỗi ghi giữa chừng không bao giờ làm hỏng bảng đang phục vụ.
  2. **Optimistic Concurrency Control (OCC):** Chống xung đột khi nhiều pipeline/job ghi đồng thời vào cùng bảng.
  3. **Time Travel & Rollback:** Cho phép truy vấn dữ liệu ở bất kỳ snapshot lịch sử nào và rollback về phiên bản trước đó trong 1 lệnh nếu phát hiện lỗi logic.
  4. **Maintenance định kỳ:** Chạy `expire_snapshots` để dọn file mồ côi tránh phình metadata.

### 6.2 Asset-Centric Orchestration & Observability với Dagster (Tuần 7)
Thay thế việc chạy thủ công từng lệnh CLI `pipeline.py` bằng **Dagster** (tích hợp `dagster-dbt`):
- **Software-Defined Assets:** Biểu diễn toàn bộ chuỗi `raw_ingest` → `raw_backup` → `silver_observations` → `gold_canonical` → `dbt_marts` dưới dạng đồ thị Asset Lineage trên Web UI.
- **Concurrency Lock & Schedules:** Khóa không cho 2 job build Silver/Gold chạy đè lên nhau; hỗ trợ đặt lịch tự động, retry từng asset lỗi và backfill theo partition ngày.
- **Asset Checks (Circuit Breakers):** Tự động kiểm tra `n_dlq`, `row_conservation`, `zero_false_merge` (khoảng cách intra-cluster ≤ 500m) sau mỗi lần chạy; chặn downstream nếu vi phạm.

### 6.3 Khả năng Replay (Replayability) & Plan B dự phòng
- Dữ liệu thô trong `s3://propmatch/raw/` (kèm bản sao lưu `./backups/raw/`) được bảo tồn nguyên vẹn (Immutable).
- Có thể tái tạo toàn bộ tầng Silver/Gold từ Raw khi cập nhật thuật toán mà không cần crawl lại mạng.
- **Kế hoạch dự phòng (Plan B):** Toàn bộ core transform và ER engine vẫn giữ dạng module Python độc lập (`propmatch.silver`, `propmatch.er`), có thể chạy trực tiếp qua CLI `python -m propmatch.pipeline` khi debug nhanh hoặc khi không bật Dagster/dbt.

---

## 7. BỘ DỮ LIỆU ĐÁNH GIÁ & TIÊU CHUẨN THỰC NGHIỆM

### 7.1 Phân chia tập dữ liệu kiểm chứng

| Tập dữ liệu | Quy mô | Cách tạo | Mục tiêu đo lường |
| :--- | :--- | :--- | :--- |
| **Synthetic ($S$)** | $\approx 500$ cặp | Sinh tự động có chủ đích từ tin thật kèm 7 loại nhiễu | - Đo `candidate_recall` (mục tiêu $\ge 85\%$).<br>- Kiểm tra biên Overlapping Buckets ($29\text{ m}^2$ vs $30.5\text{ m}^2$). |
| **Human Ground Truth ($H$)** | $120 - 150$ cặp | Tác giả gán nhãn thủ công qua Jupyter Lab bằng `ipywidgets` (3 nút: Match, Non-match, Uncertain) | - Đo F1-score thực tế.<br>- Đếm số lượng False Merge và False Split.<br>- B-cubed và Rand index cho chất lượng gom cụm. |

### 7.2 Tiêu chí thành công định lượng (Success Criteria)

Để đồ án đạt mức đánh giá **Pass / Xuất sắc**, toàn bộ các chỉ số sau phải được thỏa mãn:

1. **Candidate Recall $\ge 85\%$** trên tập Synthetic $S$ (chứng minh bộ 3-pass Union Blocking không làm rớt tin).
2. **F1-score $\ge 0.70$** trên tập Human $H$ ở cấp độ cặp tin đăng (kèm khoảng bất định Bootstrap $95\%$ Confidence Interval).
3. **Zero False Merge** trong tầng Gold (`gold/dim_canonical_listing.parquet`). Toàn bộ các ca nghi ngờ hoặc vi phạm khoảng cách $> 500\text{ m}$ phải được đẩy $100\%$ vào `review_queue`.
4. **Định lượng Sub-block:** Tỷ lệ nén cặp `dedup_ratio` $\le 35\%$, không có block nào vượt quá $1.000$ tin mà không được chia nhỏ.
5. **Logical Idempotency:** Replay 2 lần liên tiếp trên cùng snapshot dữ liệu thô cho ra các tệp Gold Parquet có **cùng số dòng và cùng LOGICAL CHECKSUM** (sau khi sort theo primary key và băm nội dung dòng, loại trừ metadata nhị phân của Parquet).
6. **Smoke Test hoàn tất trong 15–20 phút:** Thực thi trên máy cá nhân sạch (16GB RAM) bằng bộ dữ liệu **Synthetic Seed (Nhánh B)** mà không cần kết nối mạng cào sàn thật.
7. **Chi phí hạ tầng = $0$:** Toàn bộ công cụ mã nguồn mở chạy local dưới Docker.

---

## 8. KẾ HOẠCH THỰC HIỆN 10 TUẦN (WEEKLY MILESTONES & GATES)

| Tuần | Trọng tâm công việc | Bàn giao kỹ thuật | Tiêu chí vượt Gate |
| :---: | :--- | :--- | :--- |
| **Tuần 1** *(Xong)* | **Hạ tầng Lakehouse & Feasibility Gate** | MinIO (`pgsty/silo`), ETL container, `common/`, Synthetic Seed, Chợ Tốt parser, `source_decision.md`. | Đạt 8/8 chỉ tiêu Feasibility Gate; DuckDB Spatial đọc được S3. |
| **Tuần 2** *(Xong)* | **Ingestion & Tầng Silver GeoParquet** | `crawler.py`, `checkpoint.py`, `state.py`, `silver/` normalizers + Pydantic + DLQ + `pipeline.py`. | Replay từ Raw OK; Pydantic contract pass 100%; DLQ ghi đúng lỗi. |
| **Tuần 3** *(Xong)* | **Multi-pass Blocking & Overlapping Buckets** | `er/buckets.py`, `er/blocking.py`, Sub-block limiter, `reports/week3_blocking_eval.json`. | Candidate Recall trên $S = 100\% \ge 85\%$; `dedup_ratio = 31.04% <= 35%`. |
| **Tuần 4** *(Xong)* | **Similarity Scoring & Ground Truth ($H$)** | `er/similarity.py`, `er/conflicts.py`, `label_pairs.ipynb`, `reports/week4_pilot_synthetic.json`. | Tập $H$ đạt `F1 = 0.7647`, `Precision = 100%` (0 FP). |
| **Tuần 5** *(Xong)* | **Clustering Refinement & Gold MVP** | `er/clustering.py`, `er/gold_writer.py`, `test_gold_kill_test.py`, `reports/week5_gold_audit.json`. | Zero False Merge (`0` hard violation, `0` dist > 500m), `52/52` pytest pass. |
| **Tuần 6** *(Nâng cấp)* | **Raw Hardening (Versioning + Backup) & Multi-Stream Redpanda**<br>- Bật MinIO Bucket Versioning + partition `raw/source=.../dt=.../batch_<uuid>.jsonl`.<br>- Cơ chế backup & restore `./backups/raw/` ngoài Docker volume.<br>- Thêm **Redpanda** + producer/consumer cho đa luồng đầu vào. | `docker-compose.yml` có Redpanda; module producer/consumer + script backup/restore `raw/`; test đa luồng đồng thời. | 2+ producer đẩy song song vào Redpanda không mất tin, không ghi đè; test xoá MinIO & restore từ `./backups/raw/` khôi phục 100% checksum. |
| **Tuần 7** *(Nâng cấp)* | **Apache Iceberg ACID & Dagster Orchestration**<br>- Dựng Iceberg REST Catalog nhẹ trên MinIO.<br>- Migrate Silver & Gold sang **Apache Iceberg** (ACID + OCC + Time Travel).<br>- Dựng **Dagster** Assets (`raw` → `silver` → `gold` → `dbt`) + Concurrency Lock + Asset Checks. | Bảng Iceberg `silver.observations`, `gold.*` đọc được bằng DuckDB; Dagster Web UI chạy trọn DAG kèm Asset Checks. | Test Time Travel rollback về snapshot cũ thành công; test concurrent write không hỏng bảng; Dagster chạy full pipeline + Asset Checks xanh. |
| **Tuần 8** | **Spatial Analytics & Risk Scoring**<br>- `risk/scoring.py` (Robust Z-Score / IQR theo `type × ward × area × month`, fallback < 20 mẫu).<br>- `dbt/models/marts/` spatial joins + Jupyter Folium heatmap. | `risk/scoring.py`, dbt marts chạy trong Dagster (`dagster-dbt`), notebook bản đồ nhiệt & phân bố risk score. | Truy vấn không gian DuckDB Spatial trên Iceberg Gold < 1 giây; dbt tests xanh 100%. |
| **Tuần 9** | **Đánh giá toàn diện & Metrics**<br>- `evaluation/metrics.py` (P/R/F1, B-cubed, Rand index, Bootstrap 95% CI).<br>- Báo cáo tách riêng $S$ và $H$, phân tầng `available_weight_sum`, Ablation 3 mức. | `reports/f1_human_report.json` và bộ test matrix đầy đủ. | Báo cáo định lượng có 95% CI, không trộn $S$ và $H$, kiểm định anomaly pass. |
| **Tuần 10** | **Báo cáo, ADRs & Smoke Test trên máy sạch**<br>- Viết báo cáo tổng kết + $\ge 8$ ADR (gồm ADR Redpanda, Iceberg vs Parquet, Raw Backup, Dagster).<br>- Smoke test trên máy sạch $\le 20$ phút (chi phí \$0). | Repo GitHub hoàn chỉnh sẵn sàng đưa vào CV & bảo vệ đồ án. | Smoke test chạy mượt từ `docker compose up -d` đến báo cáo cuối cùng trong $\le 20$ phút. |

---

## 9. BẢN CÂU HỎI BẢO VỆ ĐỒ ÁN (DEFENSE Q&A)

- **Hỏi: "Tại sao không dùng PostgreSQL/PostGIS mà lại chọn DuckDB Spatial + GeoParquet?"**  
  *Trả lời:* Vận hành một database server có state (cần backup, WAL, schema migrations, quản lý process nền) là vượt mức cần thiết cho bài toán này. Lựa chọn **GeoParquet trên MinIO kết hợp DuckDB Spatial nhúng (embedded)** giúp phân tách hoàn toàn Compute & Storage theo chuẩn mở Lakehouse. Điều này vừa giúp xử lý vector hoá (vectorized execution) cực nhanh trên RAM, vừa cho phép replay toàn bộ hệ thống từ dữ liệu thô (Raw) bất cứ lúc nào mà không cần khôi phục hay duy trì trạng thái database server.

- **Hỏi: "Làm thế nào để bảo đảm không xảy ra mất dữ liệu âm thầm (Silent Data Loss) khi cào web?"**  
  *Trả lời:* Toàn bộ các gói tin bị lỗi mạng hoặc lỗi parse schema đều được định tuyến vào thư mục `dead_letter/` trên MinIO dưới dạng file JSONL có gắn timestamp và chi tiết lỗi. Hệ thống tuyệt đối không dùng `try...except: pass`. Mọi đợt chạy đều xuất log tổng kết tỷ lệ lỗi rõ ràng.

- **Hỏi: "Tại sao không dùng Metabase để dựng Dashboard mà dùng Jupyter Notebook?"**  
  *Trả lời:* Metabase hiện không có driver native chính thức cho DuckDB và không hỗ trợ xử lý trực tiếp các kiểu hình học không gian phức tạp của DuckDB Spatial. Thay vì cố gắng dựng các plugin không chính thức thiếu ổn định, việc sử dụng **Jupyter Analytics Notebook kết hợp thư viện không gian Folium** cho phép trực quan hóa bản đồ nhiệt BĐS động, vẽ ranh giới phường xã chính xác và dễ dàng tái lập báo cáo (Reproducible Analysis) mà không phát sinh thêm hạ tầng nặng nề.

- **Hỏi: "Làm thế nào để chứng minh tính Idempotency khi file Parquet không cùng byte-level checksum?"**  
  *Trả lời:* File Parquet luôn đóng gói timestamp và metadata nhị phân riêng ở mỗi lần ghi. Do đó, hệ thống chứng minh tính Idempotency thông qua **Logical Checksum**: đọc dữ liệu ra DataFrame, sắp xếp theo khóa chính (Primary Key), và thực hiện băm SHA-256 trên toàn bộ nội dung dữ liệu. Hai lần chạy khác nhau cho ra cùng số dòng và cùng Logical Checksum khẳng định kết quả xử lý dữ liệu nhất quán $100\%$.

- **Hỏi: "Tại sao nâng cấp lên Redpanda + Apache Iceberg + Dagster thay vì giữ nguyên script Python ghi Plain Parquet?"**  
  *Trả lời:* Plain Parquet không có ACID transaction hay Optimistic Concurrency Control — khi nhiều luồng đầu vào hoặc 2 job chạy đồng thời sẽ gây race condition hoặc hỏng file; việc tự viết `_staging_` copy/delete cũng mong manh trên Object Storage. Nâng cấp lên **Redpanda** (đệm đa luồng Kafka-compatible) + **Apache Iceberg** (ACID snapshot, OCC, Time Travel, Schema Enforcement) + **Dagster** (Asset Lineage, Concurrency Lock, Asset Checks) biến hệ thống từ bản MVP chạy tay thành một Production Lakehouse thực thụ mà vẫn giữ chi phí \$0 trên Docker.

- **Hỏi: "Làm sao đảm bảo không mất dữ liệu Raw đã crawl thật nếu Docker volume bị xoá hoặc lỗi ổ cứng?"**  
  *Trả lời:* Hệ thống áp dụng 2 lớp bảo vệ: (1) bật **MinIO Bucket Versioning** trên bucket `propmatch` để chống ghi đè/xoá nhầm, và (2) chạy job **Cold Backup** định kỳ đồng bộ toàn bộ `s3://propmatch/raw/` ra thư mục host `./backups/raw/` nằm hoàn toàn độc lập với Docker volume `minio_data`, kèm test restore định kỳ.

---

*Hết tài liệu đề xuất v5.0. Đây là kim chỉ nam kỹ thuật chính thức và duy nhất của đồ án `propmatch-engine`.*

