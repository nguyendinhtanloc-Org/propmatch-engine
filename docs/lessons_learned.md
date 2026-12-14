# Engineering Troubleshooting & Lessons Learned (`propmatch-engine`)

Tài liệu tổng hợp **các lỗi và cạm bẫy thực tế đã gặp** trong quá trình xây dựng hệ thống (Tuần 1 → Tuần 6), kèm nguyên nhân gốc, tác động và cách khắc phục để tránh lặp lại và làm tư liệu bảo vệ đồ án.

---

## 1. Hạ tầng & Môi trường chạy (Docker / WSL)

### 1.1 `pull access denied for minio/mc` & `minio/minio`
- **Giai đoạn**: Tuần 1 (Infra).
- **Nguyên nhân**: MinIO gỡ bỏ các image chính thức `minio/minio` và `minio/mc` khỏi Docker Hub.
- **Tác động**: `docker compose up` thất bại ngay từ bước pull image; `docker login` không giải quyết được.
- **Khắc phục**: Đổi `minio` sang `pgsty/silo:latest` (fork MinIO tương thích 100% API, Web Console, ports `9000/9001`), xóa hẳn service `minio-init` và để `s3.ensure_bucket_exists()` tự tạo bucket qua `boto3`.
- **Nguyên tắc tránh lặp**: Không dùng container phụ chỉ để chạy 1 lệnh init nếu SDK Python đã làm được trong 5 dòng.

### 1.2 `Failed to resolve 'minio'` khi chạy script/pytest ngoài Docker & `venv` WSL không hiện trong IDE Windows
- **Giai đoạn**: Tuần 2 & Tuần 4 (DevEnv).
- **Nguyên nhân**: Hostname `minio` chỉ phân giải được bên trong mạng nội bộ Docker; ngoài WSL phải gọi `localhost:9000`. Tương tự, `venv/` tạo trong WSL là binary Linux nên IDE mở ở Windows (`D:\...`) không chạy trực tiếp được.
- **Tác động**: `EndpointConnectionError` khi chạy test S3 trên WSL; không chọn được kernel `venv` trong notebook trên IDE Windows.
- **Khắc phục**: Truyền `S3_ENDPOINT=http://localhost:9000` khi chạy từ WSL (hoặc chạy bên trong `docker compose exec etl`); đăng ký `ipykernel` trong WSL và chạy `jupyter lab --no-browser --port=8888` từ terminal WSL.

### 1.3 `docker compose down -v` xóa trắng dữ liệu MinIO
- **Giai đoạn**: Tuần 1.
- **Nguyên nhân**: Cờ `-v` xóa luôn named volume `minio_data`.
- **Tác động**: Mất toàn bộ file đã đẩy lên MinIO (`raw/`, `silver/`) phải đẩy lại từ đầu.
- **Khắc phục**: Khi tắt cụm thường ngày chỉ dùng `docker compose down` (không thêm `-v`) hoặc `docker compose stop` / `start`.

### 1.4 Lệch credentials MinIO giữa `minio` và `etl` gây `403 Forbidden`
- **Giai đoạn**: Tuần 5 (Infra / Integration Test).
- **Biểu hiện**: `botocore.exceptions.ClientError: An error occurred (403) when calling the HeadBucket operation: Forbidden` tại `s3.ensure_bucket_exists()`.
- **Nguyên nhân**: Trong `infra/docker/docker-compose.yml`, service `minio` dùng biến nội suy `${S3_ACCESS_KEY:-minioadmin}` (Docker Compose chỉ đọc `.env` cùng thư mục `infra/docker/`, không có nên fallback về `minioadmin/minioadmin`), trong khi service `etl` dùng `env_file: ../../.env` (đọc `admin/admin` từ `.env` gốc — ngoài ra MinIO cũng yêu cầu password tối thiểu 8 ký tự).
- **Tác động**: Mọi lệnh S3/integration test trong `etl` đều fail `403 Forbidden` dù MinIO vẫn healthy.
- **Khắc phục**: Đồng bộ `S3_ACCESS_KEY=minioadmin`, `S3_SECRET_KEY=minioadmin` trong `.env` khớp với `minio` rồi chạy `docker compose up -d etl` để nạp lại env.
- **Nguyên tắc tránh lặp**: Giữ thống nhất một nguồn credentials giữa server (`minio`) và client (`etl`), không trộn `${VAR:-default}` với `env_file` trỏ sang file khác nếu không truyền `--env-file`.

---

## 2. Dữ liệu, Chuẩn hóa & Tầng Silver

### 2.1 `logging.py` lặp message thay vì traceback & `s3.py` nuốt lỗi bằng `except Exception: pass`
- **Giai đoạn**: Tuần 1 (`common/`).
- **Nguyên nhân**: `JsonFormatter` ghi `record.getMessage()` vào trường `"exc"`; `ensure_bucket_exists()` dùng `except Exception: pass`.
- **Tác động**: Vi phạm nguyên tắc *No Silent Data Loss* — mất stack trace khi debug và che giấu lỗi sai credentials/mất kết nối MinIO.
- **Khắc phục**: Dùng `self.formatException(record.exc_info)` trong `logging.py`; trong `s3.py` chỉ bỏ qua đúng `ClientError` có `HTTPStatusCode == 404` rồi tạo bucket, mọi lỗi khác `raise` thẳng.

### 2.2 Python `str.splitlines()` cắt nát dòng JSONL chứa ký tự Unicode `\u2028` / `\u2029`
- **Giai đoạn**: Tuần 2 (`silver/writer.py` — phát hiện trực tiếp nhờ DLQ).
- **Biểu hiện**: `n_dlq = 4` trên dữ liệu thật Chợ Tốt (`Unterminated string` + 3 lỗi `Expecting value`).
- **Nguyên nhân**: Tin đăng thật copy từ iOS/Facebook có ký tự xuống dòng Unicode `\u2028`/`\u2029` bên trong chuỗi JSON; `str.splitlines()` tách cả các ký tự này nên cắt 1 dòng JSON hợp lệ thành 4 mảnh vỡ.
- **Tác động**: Mất oan bản ghi hợp lệ sang DLQ nếu không audit.
- **Khắc phục**: Dùng `.split("\n")` thay vì `.splitlines()` khi đọc JSONL (`n_dlq` giảm ngay từ `4` về `0`, `n_valid` lên đúng `778`).
- **Nguyên tắc tránh lặp**: Luôn dùng `.split("\n")` cho JSONL và kiểm tra ngay nội dung `dead_letter/` mỗi khi `n_dlq > 0`.

### 2.3 `uuid.uuid4()` phá vỡ tính tái lập (Reproducibility) & Logical Idempotency
- **Giai đoạn**: Tuần 1–2 (`seed.py` & `silver/schema.py`).
- **Nguyên nhân**: `uuid.uuid4()` lấy entropy hệ thống, không chịu ảnh hưởng của `random.seed(42)`.
- **Tác động**: Chạy lại 2 lần trên cùng dữ liệu sinh ra ID khác nhau, không chứng minh được Logical Idempotency.
- **Khắc phục**: Dùng `uuid.UUID(int=random.getrandbits(128))` trong `seed.py` và `uuid.uuid5(OBS_NAMESPACE, f"{source}:{id}:{raw_hash}")` cho `observation_id` ở tầng Silver.

### 2.4 Chuỗi giá ghép Mogi (`"3 triệu 300 nghìn"`) & Ngưỡng tiền cố định (magic number)
- **Giai đoạn**: Tuần 2–3 (`silver/price.py`).
- **Nguyên nhân**:
  1. Regex chỉ bắt số đầu tiên nên `"3 triệu 300 nghìn"` bị cắt thành `3_000_000` (mất `300 nghìn`).
  2. Đặt ngưỡng cứng `500tr/tháng` để gắn `price_period_suspect` mang tính cảm tính, không có cơ sở theo loại hình/khu vực và giẫm chân lên tầng Risk Scoring.
- **Khắc phục**:
  1. Đổi sang `_TERM_RE.findall(text)` cộng dồn mọi cặp `(số, đơn vị)` → `"3 triệu 300 nghìn"` ra đúng `3_300_000`.
  2. Tách 2 lớp theo nghiên cứu (Clark & Lomax 2018, Huang & Wang 2024): tầng Silver chỉ kiểm tra **Hard Validation + kỳ hạn rõ ràng**, còn phát hiện outlier thống kê (IQR / MAD trên `log(price)` theo nhóm `property_type × ward × area × tháng`) giao trọn cho tầng Risk Scoring (Tuần 6).

### 2.5 Thứ tự tọa độ `(lat, lon)` vs `(lon, lat)` giữa DuckDB Spatial và GeoParquet
- **Giai đoạn**: Tuần 1–2 (`common/duck.py`, `silver/writer.py`).
- **Nguyên nhân**: Chuẩn OGC GeoParquet (`EPSG:4326` / GeoPandas) lưu `Point(lon, lat)`, nhưng `ST_Distance_Spheroid` trong DuckDB `1.2.0` yêu cầu thứ tự `(lat, lon)`.
- **Tác động**: Nếu truyền thẳng cột `geometry` GeoParquet vào `ST_Distance_Spheroid`, khoảng cách sẽ bị tính sai hoàn toàn (ảnh hưởng trực tiếp ngưỡng `100m` / `500m` của ER).
- **Khắc phục**: Giữ đúng chuẩn `Point(lon, lat)` khi xuất GeoParquet và **luôn bọc `ST_FlipCoordinates(geometry)`** khi gọi `ST_Distance_Spheroid` trong DuckDB.

---

## 3. Entity Resolution (Blocking & Scoring)

### 3.1 Overlapping Buckets trượt toàn phần / 2 chiều đẩy `dedup_ratio` vượt Gate `35%`
- **Giai đoạn**: Tuần 3 (`er/buckets.py`).
- **Biểu hiện**: `dedup_ratio` ban đầu lên `44.96%` (toàn phần) → `36.48%` (trượt 2 chiều `±15%`), đều vượt Gate `<= 35%`.
- **Nguyên nhân**: Mọi tin (kể cả tin nằm giữa bucket) hoặc cả 2 phía sát biên đều bị nhân đôi vào 2 bucket liên tiếp, làm 2 tin cùng nhóm bị ghép cặp 2 lần ngay trong nội bộ Pass 2 và Pass 3.
- **Khắc phục**: Chỉ trượt **1 chiều sang phải (`idx + 1`) khi nằm trong vùng biên `±15%`** quanh mốc chia (`20, 30, 50, 80 m²` và `5, 10, 20, 50 tr`). Kết quả: `dedup_ratio` giảm còn **`31.04%`** (PASS `<= 35%`), `pair_reduction_ratio` tăng lên **`92.94%`**, `candidate_recall` vẫn giữ **`1.0` (452/452)**.

### 3.2 Dùng `image_urls` làm fallback khi chưa có pHash kéo F1 Tập Human $H$ tụt từ `0.7647` xuống `0.6000`
- **Giai đoạn**: Tuần 4 (`er/similarity.py` — phát hiện khi đánh giá trên 112 cặp gán nhãn thật).
- **Nguyên nhân**: Trên sàn thật (Chợ Tốt), 2 môi giới đăng cùng 1 căn nhưng tự upload ảnh nên CDN sinh 2 URL khác nhau → so chuỗi `image_urls` luôn trả `0.0`, khiến mẫu số động bị phình lên `0.90` thay vì `0.75` và phạt oan `-16.7%` điểm của các cặp Match thật (tụt từ `~0.94` xuống `~0.78`, rơi dưới ngưỡng `0.82`).
- **Tác động**: F1 trên Tập $H$ ở ngưỡng `0.82` giảm từ `0.7647` xuống `0.6000` (FAIL Gate `>= 0.70`).
- **Khắc phục**: Trong `_image_similarity`, **chỉ tính điểm ảnh khi có `image_hashes` (pHash thật)**; chưa có pHash thì trả `None` để mẫu số động tự co về `0.75` đúng thiết kế. Kết quả trên Tập $H$ ở ngưỡng `0.82`: **Precision = `100%` (0 FP), Recall = `61.9%`, F1 = `0.7647`** (PASS Gate `>= 0.70`).
- **Nguyên tắc tránh lặp**: Không bao giờ dùng định danh phụ thuộc hạ tầng (CDN URL) thay cho đặc trưng nội dung (pHash); nếu thiếu đặc trưng thật, để `None` cho mẫu số động xử lý.

### 3.3 `seed.py` chưa sinh `image_hashes` & `writer.py` chưa truyền `image_hashes` làm Tập $S$ tụt F1 xuống `0.4232`
- **Giai đoạn**: Tuần 4 (`ingest/synthetic/seed.py`, `silver/writer.py`, `tests/unit/test_er_scoring.py`).
- **Biểu hiện**: Ngay sau khi sửa mục 3.2 (bỏ fallback `image_urls`), chạy lại `eval_similarity_pilot.py` trên Tập Synthetic $S$ thì `FP` vọt lên `1.221` và F1 tụt từ `0.9888` xuống `0.4232`.
- **Nguyên nhân**: Trong `seed.py`, các căn khác nhau trên cùng đường dùng chung mẫu tiêu đề và tọa độ gần tâm phường; đặc trưng ảnh giả lập (Nhiễu 7) lại chỉ gắn vào `image_urls` mà không sinh `image_hashes`, đồng thời `writer.py` chưa truyền `image_hashes` từ raw vào `SilverObservation`.
- **Khắc phục**: Sinh `image_hashes` (pHash giả lập) trong `seed.py`, truyền `image_hashes=raw.get("image_hashes") or []` trong `writer.py`, và cập nhật test `test_er_scoring.py` dùng `image_hashes`.
- **Kết quả sau kiểm chứng**:
  - **8/8** unit test `test_er_scoring.py` PASS (`0.17s`).
  - Tập Synthetic $S$ (ngưỡng `0.82`): **Precision = `99.50%`, Recall = `98.04%`, F1 = `0.9877`** (`TP=401, FP=2, FN=8`).
  - Tập Human $H$ (ngưỡng `0.82`): **Precision = `100%` (0 FP), Recall = `61.90%`, F1 = `0.7647`**.
- **Nguyên tắc tránh lặp**: Khi sửa logic ở 1 tầng (`similarity.py`), luôn chạy kiểm chứng lại trên **cả tập thật ($H$) lẫn tập synthetic ($S$)** để phát hiện ngay trường thiếu mapping giữa các tầng.

### 3.4 Cột dạng danh sách (`list[str]`) đọc từ Parquet thành `numpy.ndarray` gây `ValueError: truth value is ambiguous`
- **Giai đoạn**: Tuần 5 (`er/gold_writer.py` ↔ `er/similarity.py`).
- **Biểu hiện**: `ValueError: The truth value of an array with more than one element is ambiguous` tại `set(rec_a.get("image_hashes") or [])` khi `gold_writer.py` đọc Silver từ `geopandas.read_parquet()`.
- **Nguyên nhân**: PyArrow/Pandas chuyển cột list của Parquet (`image_hashes`, `image_urls`) thành `numpy.ndarray`; toán tử `or []` gọi `bool(ndarray)` nên bị ném lỗi khi mảng có `>= 2` phần tử.
- **Khắc phục**: Khi chuyển `GeoDataFrame.to_dict(orient="records")` sang dict thuần Python trong `gold_writer.py`, ép mọi giá trị có `.tolist()` về Python `list` trước khi đưa vào tầng ER.
- **Kết quả sau kiểm chứng**: `gold_writer.py` chạy ~2 giây trên `1.529` bản ghi Silver → `1.170` thực thể chuẩn (`1.445` quan sát Gold + `28` cụm / `84` quan sát trong `review_queue`, tổng khớp `1.529`), 2 lần chạy trùng khớp 100% `logical_checksums`.

### 3.5 Thiếu `"gold"` trong `argparse` `choices` của `pipeline.py` (CLI mismatch)
- **Giai đoạn**: Tuần 5 (`pipeline.py`).
- **Biểu hiện**: Chạy `python -m propmatch.pipeline --stage gold` bị `argparse` báo lỗi `invalid choice: 'gold'`, mặc dù bên dưới đã có nhánh `elif args.stage == "gold":`.
- **Nguyên nhân**: Khi nối `build_gold_from_silver()` vào `pipeline.py`, đã thêm nhánh `elif` nhưng quên cập nhật danh sách `choices=["raw", "silver", "full"]`.
- **Khắc phục**: Bổ sung `"gold"` vào `choices=["raw", "silver", "gold", "full"]`, kiểm chứng bằng `--help` và chạy thực tế `--stage gold` cùng kill-test (`tests/integration/test_gold_kill_test.py`) + audit (`reports/week5_gold_audit.json`, `gate_passed: true`).
- **Nguyên tắc tránh lặp**: Mỗi khi thêm stage hoặc flag mới vào CLI, luôn kiểm chứng trực tiếp qua lệnh CLI (`--help` + chạy thật) thay vì chỉ test hàm nội bộ.

---

## 4. Multi-Stream Ingestion (Redpanda / Kafka) & Backup

### 4.1 `NotLeaderForPartitionError` + `retries=0` gây mất 40/60 tin âm thầm khi 3 producer chạy song song
- **Giai đoạn**: Tuần 6 (`ingest/queue.py` — phát hiện trực tiếp nhờ integration test đa luồng `test_raw_backup_and_redpanda.py`).
- **Biểu hiện**: 3 thread đẩy song song 60 tin vào topic vừa tạo (`3 partitions`), nhưng `consume_to_raw()` chỉ nhận được `20/60` tin; log hiện `[Error 6] NotLeaderForPartitionError`.
- **Nguyên nhân**:
  1. `admin.create_topics()` trong Kafka/Redpanda là bất đồng bộ — trả `OK` ngay nhưng cần ~20–100ms chạy ngầm Raft để kích hoạt Leader cho từng partition.
  2. `KafkaProducer` trong `kafka-python-ng` có mặc định `retries=0`, gặp lỗi tạm thời là bỏ gói tin luôn.
  3. `producer.flush()` **không ném exception** khi message gửi thất bại, gây **Silent Data Loss**.
- **Khắc phục (3 lớp phòng vệ)**:
  1. Cấu hình `acks="all"`, `retries=5`, `retry_backoff_ms=200`, `max_in_flight_requests_per_connection=1` (giữ thứ tự FIFO tuyệt đối kể cả khi retry) và bắt buộc gọi `fut.get(timeout=10)` trên từng `Future` cho **cả producer chính lẫn `dlq_producer`**.
  2. Thêm cơ chế fallback trong `crawler.py`: nếu Redpanda sập hẳn sau khi retry hết, tự động ghi thẳng sang MinIO (`make_raw_batch_key`) kèm cảnh báo `WARNING` để không mất dữ liệu đã cào.
  3. Kết hợp MinIO Bucket Versioning + Host Cold Backup `./backups/raw/` (`common/backup.py`) tách rời Docker volume `minio_data`.
- **Nguyên tắc tránh lặp**: Không bao giờ để `KafkaProducer` ở cấu hình mặc định `retries=0` và không bao giờ tin tưởng `producer.flush()` mà không gọi `future.get()`.

### 4.2 Lệch ngày partition `dt=YYYY-MM-DD` và giờ log container khi chạy mặc định UTC
- **Giai đoạn**: Tuần 6 (`common/s3.py`, `silver/dead_letter.py`, `infra/docker/docker-compose.yml`).
- **Biểu hiện**: Log và `backup_manifest.json` hiển thị 06:41 UTC thay vì 13:41 giờ VN; nếu chạy crawl lúc `00:00–06:59` giờ VN, partition ngày theo UTC sẽ bị ghi lùi về ngày hôm qua.
- **Khắc phục (chuẩn DE quốc tế — *Store UTC, Partition & Display Local*)**: Giữ toàn bộ event timestamp trong dữ liệu ở UTC (`+00:00`), thêm `TZ: Asia/Ho_Chi_Minh` cho container `etl`/`dbt`/`dagster` trong `docker-compose.yml`, và dùng `VN_TZ = timezone(timedelta(hours=7))` cho tên partition ngày (`make_raw_batch_key`, `dead_letter`).

---

## 5. Apache Iceberg & Dagster Orchestration

### 5.1 `tabulario/iceberg-rest:1.6.0` trả `400 Bad Request` cho `catalog.table_exists()` (`HEAD`)
- **Giai đoạn**: Tuần 7 (`common/iceberg.py`).
- **Nguyên nhân**: `pyiceberg==0.9.0` gọi HTTP `HEAD` trong `table_exists()`, nhưng bản REST server `1.6.0` không hỗ trợ `HEAD` ở endpoint này.
- **Khắc phục**: Dùng `try: catalog.load_table(id)` (`GET`) / `except NoSuchTableError: catalog.create_table(...)`.

### 5.2 Pandas tự ép cột `int` chứa `None` thành `float64`, bị Apache Iceberg Schema Enforcement chặn
- **Giai đoạn**: Tuần 7 (`er/gold_writer.py` ↔ `common/iceberg.py` — phát hiện ngay trên Dagster Web UI).
- **Biểu hiện**: `ValueError: Mismatch in fields: Table field ward_id: optional long vs Dataframe field ward_id: optional double`.
- **Nguyên nhân**: Lần tạo bảng đầu trên mẫu test không có `None` nên Iceberg tạo `ward_id: long`; lần chạy dữ liệu thật có `ward_id=None`, Pandas tự đổi cả cột sang `float64`.
- **Khắc phục**: Ép `ward_id` sang Pandas nullable integer `Int64` trong `gold_writer.py` và bổ sung `_align_to_table_schema()` trong `iceberg.py` để căn chỉnh kiểu cột về đúng schema Iceberg hiện có trước khi `overwrite()`.

### 5.3 Apache Iceberg v2 từ chối `timestamp[ns]` & `list<null>` từ Pandas/PyArrow
- **Giai đoạn**: Tuần 7 (`common/iceberg.py`).
- **Nguyên nhân**: Pandas/PyArrow mặc định tạo cột thời gian độ chính xác nanosecond (`timestamp[ns]`) và cột list rỗng thành `list<null>`, trong khi chuẩn Iceberg v2 chỉ hỗ trợ tối đa microsecond (`timestamp[us]`) và yêu cầu kiểu phần tử rõ ràng.
- **Khắc phục**: Viết hàm `_normalize_arrow_for_iceberg()` tự động ép `timestamp[ns] → timestamp[us]`, `null → string`, và `list<null> → list<string>` trước khi tạo/ghi bảng.

### 5.4 `service_started` trong Docker Compose không đồng nghĩa service đã sẵn sàng nhận kết nối
- **Giai đoạn**: Tuần 7 (`iceberg-rest`).
- **Biểu hiện**: Gọi `GET http://iceberg-rest:8181/v1/config` ngay sau khi container báo `Started` gặp `httpcore.ConnectError: [Errno 111] Connection refused`.
- **Nguyên nhân**: Server Java bên trong `tabulario/iceberg-rest` cần ~3–5 giây sau khi container start mới mở xong cổng `8181`.
- **Nguyên tắc tránh lặp**: Với các service cần thời gian khởi động (DB, Broker, REST Catalog), luôn dùng `healthcheck` (`condition: service_healthy`) hoặc retry phía client thay vì chỉ dựa vào `service_started`.

### 5.5 DuckDB v2.0 (trong `dbt-duckdb`) bắt buộc set `geometry_always_xy = true` cho `ST_Distance_Spheroid`
- **Giai đoạn**: Tuần 8 (`dbt/profiles.yml`, `dbt/models/marts/mart_spatial_nearby.sql`).
- **Biểu hiện**: `dbt build` báo lỗi runtime ở `ST_Distance_Spheroid` yêu cầu khai báo tường minh `geometry_always_xy`.
- **Khắc phục**: Thêm `geometry_always_xy: true` vào `settings` trong `dbt/profiles.yml` để DuckDB Spatial hiểu trực tiếp chuẩn GeoParquet `(lon, lat)` mà không cần gọi `ST_FlipCoordinates`. Kết quả: **20/20 models & tests PASS trong 0.80s**.

---

## 6. Kiểm toán tổng thể trước Release (Pre-Push Audit — Tuần 10)

### 6.1 Rò rỉ dữ liệu test vào `raw/` thật & `datetime.now()` trong `seed.py` làm phình cụm vượt `max_cluster_size`
- **Biểu hiện**: Chạy lặp lại integration test và `smoke_test.py` khiến `silver_valid` phình từ `556` lên `3.441`, `n_dlq` vọt lên `461`, và `gold_canonical` tụt từ `221` xuống `150`.
- **Nguyên nhân**: (1) Test Redpanda ghi bản ghi giả thẳng vào `raw/` thật; (2) `generate_seed_dataset()` gắn `crawled_at = datetime.now()` mới mỗi lần chạy làm đổi `raw_payload_hash` → sinh `observation_id` mới cho cùng 1 tin, khiến cụm phình `> 10` và bị đẩy sang `review_queue`.
- **Khắc phục**: Thêm tham số `raw_prefix` cho `consume_to_raw()` (test ghi riêng vào `_test_raw/`), và ghim timestamp cố định trong `generate_seed_dataset()` để replay/smoke test đạt Idempotent 100%.

### 6.2 Sót file `review_queue` cũ, bẫy chuỗi con `"nhà đất"` và cộng thừa số kỳ hạn trong `normalize_price`
- **Khắc phục**:
  1. Trong `gold_writer.py`, chủ động xoá `review_queue/flagged_clusters.parquet` cũ khi đợt chạy mới có `review_rows == []` để `check_row_conservation` không đọc nhầm file cũ.
  2. Trong `conflicts.py`, đổi từ khóa đơn `"đất"` thành `"đất nền"`, `"đất thổ cư"`, `"đất trống"` để `"Nhà đất"` không tự xung đột với chính nó.
  3. Trong `silver/price.py`, khi chuỗi giá đã có cụm kèm đơn vị tiền (`"5 triệu / 1 tháng"`), bỏ qua các số đứng trơ không kèm đơn vị tiền để không cộng nhầm thành `5_000_001`.

---

*Cập nhật lần cuối: `2026-12-14` (Hoàn tất 10/10 Tuần & Pre-Release Audit).*

