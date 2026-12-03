# Quyết định nguồn dữ liệu (Source Decision — Tuần 1)

Ngày chốt: `2026-12-02` · Tham chiếu: [sources.md](sources.md), [proposal.md](../proposal/proposal.md).

## 1. Quyết định chốt nguồn

1. **Nguồn chính (Nhánh A — Real-world): Chợ Tốt / Nhà Tốt (`chotot`)**
   - Lý do: Public JSON API ổn định, không bị chặn anti-bot, đạt **8/8** chỉ tiêu Feasibility Gate (`price`, `area`, `property_type`, `address`, `geolocation`, `joint` = 100%, `images` = 99.5%, `street_norm` rỗng = 0%).
   - Snapshot Tuần 1: `s3://propmatch/raw/chotot/probe_200.jsonl` (`194` tin độc nhất).
2. **Nguồn phụ (Cross-source ER — triển khai parser ở Tuần 2): Mogi (`mogi`)**
   - Lý do: HTTP 200 sạch, `robots.txt` cho phép trang danh sách, 30 listing/trang. Sẽ bổ sung parser HTML tối thiểu ở Tuần 2 để lấy cặp tin thật đa nguồn phục vụ tập Human Ground Truth $H$.
3. **Nguồn loại bỏ: `batdongsan.com.vn`**
   - Lý do: Chặn Cloudflare HTTP 403 trên cả `robots.txt` và trang listing. Không vượt anti-bot theo đúng quy tắc dự án.
4. **Nguồn bảo hiểm & kiểm định (Nhánh B — Synthetic Seed): `synthetic`**
   - Snapshot Tuần 1: `s3://propmatch/raw/synthetic/seed.jsonl` (`584` tin = `250` thực thể gốc + `334` bản trùng có 7 loại nhiễu).
   - Vai trò: Dùng chung 100% pipeline Raw → Silver → ER → Gold, làm tập $S$ đo `candidate_recall` và chạy smoke test offline 15–20 phút.

## 2. Caveats ghi nhận

- Mẫu Chợ Tốt Tuần 1 có `194` tin độc nhất (từ 10 trang × 20 tin, trừ 6 tin trùng trang).
- Chưa đo coverage 200 tin và tỷ lệ cross-source overlap với Mogi — sẽ hoàn thiện trong Tuần 2 trước khi sang ER Blocking (Tuần 3).

