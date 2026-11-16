# propmatch-engine

Hệ thống Modern Data Lakehouse hợp nhất thực thể đa nguồn, chấm điểm rủi ro tin đăng và phân tích giá rao bất động sản theo không gian (PropTech Lakehouse).

Dự án solo, 8 tuần, chi phí hạ tầng $0. Toàn bộ pipeline chạy local dưới Docker với kiến trúc tách rời Compute & Storage:
- **Storage:** MinIO Object Storage (S3-compatible) lưu trữ dữ liệu các tầng Raw (JSON/HTML), Silver và Gold (GeoParquet / Parquet).
- **Compute:** Polars (chuẩn hoá dữ liệu) + DuckDB Spatial (phân tích không gian vector hoá) + dbt-duckdb (data transformation & testing).

## Bắt đầu nhanh

    # Khởi động cụm dịch vụ MinIO, ETL và Metabase
    cd infra/docker && docker compose up -d

    # Chạy pipeline kiểm thử (trong container etl):
    docker compose exec etl python -m propmatch.pipeline --stage full

Không dùng Makefile — chạy lệnh Python trực tiếp, Dockerfile ở `infra/docker/`.

## Cấu trúc thư mục

    docs/proposal/   đề xuất đề tài (proposal_v4.1.md: đặc tả kỹ thuật Lakehouse chuẩn)
    docs/adr/        architecture decision records, mỗi file cho một quyết định
    src/propmatch/   mã nguồn pipeline, mỗi package một tầng
      common/        cấu hình MinIO/S3, logging có cấu trúc, hashing
      ingest/        crawler, parser, bộ sinh synthetic seed có kiểm soát nhiễu
      silver/        chuẩn hoá: giá (vnd_per_month), địa chỉ, xuất GeoParquet
      er/            multi-pass blocking, similarity scoring, graph clustering refinement
      risk/          chấm điểm rủi ro / bất thường theo Z-score và IQR
    dbt/models/      staging -> intermediate -> marts -> audit (dbt-duckdb)
    tests/           unit test, integration test và script đánh giá F1 / Candidate Recall
    notebooks/       exploration và gán nhãn ground truth thủ công (ipywidgets)
    data/            artifact local, đã git-ignore
    reports/         báo cáo thực nghiệm, test matrix và log số liệu
    infra/docker/    docker compose cho toàn bộ dịch vụ

## Tài liệu cần đọc trước

`docs/proposal/proposal_v4.1.md` là nguồn sự thật duy nhất cho phạm vi, ma trận Source of Truth, hợp đồng giữa các tầng, thuật toán entity resolution và tiêu chí thành công.

## Yêu cầu

Docker và Docker Compose. Dependency Python ghim trong `src/requirements.txt` (đã cài sẵn trong image `etl`).
