# Khảo sát nguồn dữ liệu BĐS (Feasibility — Tuần 1)

Ngày khảo sát: `2026-12-02` · Khu vực probe: TP.HCM (cho thuê nhà đất / phòng trọ / căn hộ).

## 1. Kết quả Probe & Anti-bot (`scripts/probe_sources.py`)

| Sàn | `robots.txt` | Anti-bot / HTTP | Cấu trúc dữ liệu | Đánh giá |
| :--- | :--- | :--- | :--- | :--- |
| **Chợ Tốt / Nhà Tốt** (`nhatot.com`) | HTTP 200, `Allow: /` (chặn `/user/`, `/chatroom`, param search) | HTTP 200 (`blocked=NO`) | Public JSON API (`gateway.chotot.com/v1/public/ad-listing`), phân trang `limit=20&o=0,20,...` | **Đạt — Nguồn chính** |
| **Mogi** (`mogi.vn`) | HTTP 200, `Allow: /` (chặn `/trang-ca-nhan/`, `/api/`, `/Property/`) | HTTP 200 (`blocked=NO`, `85.7 KB`) | HTML tĩnh, 30 listing card/trang (`ul.props > li` / `div.prop-info`) | **Đạt probe — Nguồn phụ** |
| **Batdongsan.com.vn** | HTTP 403 (Cloudflare) | HTTP 403 (`cloudflare`, `just a moment`) | Không truy cập được | **Loại** (không vượt anti-bot) |

---

## 2. Bảng Feasibility Gate (đo thực tế)

Mẫu Chợ Tốt: `n = 194` tin độc nhất kéo từ 10 trang (`data/raw/_probe/chotot_200.jsonl`, đã đẩy lên `s3://propmatch/raw/chotot/probe_200.jsonl`).

| Metric | Ngưỡng | Chợ Tốt / Nhà Tốt (`n=194`) | Mogi | Batdongsan.com.vn |
| :--- | :---: | :---: | :---: | :---: |
| `price coverage` | >= 70% | **194/194 (100.0%)** | Chưa đo (Tuần 2) | Bị chặn (403) |
| `area coverage` | >= 70% | **194/194 (100.0%)** | Chưa đo (Tuần 2) | Bị chặn (403) |
| `property type` | >= 85% | **194/194 (100.0%)** | Chưa đo (Tuần 2) | Bị chặn (403) |
| `address coverage` | >= 60% | **194/194 (100.0%)** | Chưa đo (Tuần 2) | Bị chặn (403) |
| `usable geolocation` | >= 40% | **194/194 (100.0%)** | Chưa đo (Tuần 2) | Bị chặn (403) |
| `image availability` | >= 40% | **193/194 (99.5%)** | Chưa đo (Tuần 2) | Bị chặn (403) |
| `joint coverage` | >= 40% | **194/194 (100.0%)** | Chưa đo (Tuần 2) | Bị chặn (403) |
| `street_norm` rỗng | <= 30% | **0/194 (0.0%)** | Chưa đo (Tuần 2) | Bị chặn (403) |

- **Cross-source overlap**: Chưa đo ở Tuần 1 (sẽ đo sau khi hoàn thiện parser Mogi ở Tuần 2).
- **ID stability**: Chợ Tốt cung cấp `list_id` và `ad_id` định danh số nguyên ổn định; 6/200 bản ghi trùng giữa các trang do tin sticky/dịch trang khi phân trang và đã được khử trùng bằng `list_id`.

---

## 3. Kết luận

**PASS Feasibility Gate Tuần 1.** Chi tiết quyết định nguồn dữ liệu xem tại [source_decision.md](source_decision.md).
