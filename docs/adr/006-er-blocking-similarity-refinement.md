# ADR-006: Thiết kế ER Engine — 3-Pass Union Blocking, Mẫu số động & Graph Refinement

- **Trạng thái:** Đã áp dụng (Tuần 3–5, kiểm định Tuần 9)
- **Bối cảnh:** Tin đăng BĐS Việt Nam có nhiều nhiễu (viết tắt đường, lệch giá/kỳ hạn, lệch tọa độ 10–80m, thiếu ảnh hoặc khác URL CDN). Yêu cầu cốt lõi là **Zero False Merge** trong tầng Gold nhưng vẫn giữ recall cao.
- **Quyết định:**
  1. **3-Pass Union (OR) Blocking** kết hợp **1-way Right Overlapping Buckets** (trượt 1 chiều `±15%` quanh mốc chia) + Sub-block Limiter (`<= 1.000`).
  2. **Dynamic-Denominator Similarity** (Text 0.30, Geo 0.25, Area 0.20, pHash 0.15; ngưỡng khớp `0.82`, `sum(w) >= 0.50`, `|F| >= 2`); tuyệt đối không dùng CDN `image_urls` thay cho pHash.
  3. **Conflict-Driven Graph Refinement:** gỡ cạnh yếu nhất trên đường đi của cặp vi phạm `hard_conflict` bắc cầu; cụm `> 10` hoặc còn `soft_conflict` đẩy sang `review_queue/`.
- **Bằng chứng:** `reports/week9_evaluation_report.json` — Tập $S$: `candidate_recall = 1.0`, `dedup_ratio = 32.22%`, Pair F1 = `0.9877` (95% CI `[0.9800, 0.9949]`), B-cubed F1 = `0.9968`, ARI = `0.9915`; Tập $H$: `Precision = 1.0000` (0 FP), `F1 = 0.7647`; `reports/week5_gold_audit.json`: `0` hard violation, `0` cặp `> 500m`.
