# Khảo sát nguồn dữ liệu BĐS (Feasibility - tuần 1)

Danh sách ứng viên + checklist đánh giá. Mỗi sàn một mục; điền kết quả sau khi probe.

Ứng viên:
1. chot.vn (C2C + agent)
2. batdongsan.com.vn (C2C, thể tích lớn)
3. bdsphunu.vn (phân khúc căn hộ/condo)
4. c21.vn (thể tích nhỏ, cấu trúc đơn giản - nguồn phụ tốt để kiểm cross-source overlap)
5. phattriennha.vn / chuyen nhà (thử thêm nếu 4 nguồn trên chưa đủ coverage)

## Checklist mỗi sàn

- ToS / robots.txt: có cấm crawl không? ghi link + ngày xem: ____
- Rate limit / anti-bot: Cloudflare, DataDome, hay chỉ rate limit đơn giản: ____
- Cấu trúc HTML: listing card có selector ổn định không (class tĩnh vs hash động): ____
- Số trang listing khả thi (ước lượng): ____
- Có pagination không, pattern URL: ____

## Feasibility gate (đo trên 200 tin / sàn, điền số thật)

| Metric | Ngưỡng | Chot | BDS.com.vn | Bdsphunu | C21 |
|--------|--------|------|-----------|----------|-----|
| price coverage | >= 70% |  |  |  |  |
| area coverage | >= 70% |  |  |  |  |
| property type | >= 85% |  |  |  |  |
| address coverage | >= 60% |  |  |  |  |
| usable geolocation | >= 40% |  |  |  |  |
| image availability | >= 40% |  |  |  |  |
| joint coverage | >= 40% |  |  |  |  |
| street_norm rỗng | <= 30% |  |  |  |  |

- Cross-source: >= 30 candidate pairs, >= 10 confirmed match, >= 3 khu vực: ____
- ID stability: crawl 2 lần, phân biệt ID tái sử dụng vs đăng lại: ____

## Kết luận

Ghi 1-2 sàn chính được chọn + lý do vào `source_decision.md`.
Nếu FAIL gate -> chuyển 80% sức lực sang nhánh synthetic + seed (task plan tuần 1).
