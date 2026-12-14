from collections import defaultdict
import random

from sklearn.metrics import adjusted_rand_score, rand_score


def pair_metrics(true_pairs: set[tuple[str, str]], pred_pairs: set[tuple[str, str]]) -> dict:
    """Tính Precision, Recall, F1 và đếm False Merge (FP) / False Split (FN) ở mức cặp."""
    tp = len(true_pairs & pred_pairs)
    fp = len(pred_pairs - true_pairs)
    fn = len(true_pairs - pred_pairs)
    p = tp / (tp + fp) if (tp + fp) else 0.0
    r = tp / (tp + fn) if (tp + fn) else 0.0
    f1 = 2 * p * r / (p + r) if (p + r) else 0.0
    return {
        "tp": tp,
        "fp_false_merge": fp,
        "fn_false_split": fn,
        "precision": round(p, 4),
        "recall": round(r, 4),
        "f1": round(f1, 4),
    }


def bcubed_metrics(true_labels: dict[str, str], pred_labels: dict[str, str]) -> dict:
    """Tính B-cubed Precision, Recall, F1 cho chất lượng gom cụm thực thể (Entity Resolution)."""
    common_ids = sorted(set(true_labels) & set(pred_labels))
    if not common_ids:
        return {"bcubed_precision": 0.0, "bcubed_recall": 0.0, "bcubed_f1": 0.0}

    true_clusters: dict[str, set[str]] = defaultdict(set)
    pred_clusters: dict[str, set[str]] = defaultdict(set)
    for oid in common_ids:
        true_clusters[true_labels[oid]].add(oid)
        pred_clusters[pred_labels[oid]].add(oid)

    prec_sum = 0.0
    rec_sum = 0.0
    for oid in common_ids:
        t_set = true_clusters[true_labels[oid]]
        p_set = pred_clusters[pred_labels[oid]]
        inter = len(t_set & p_set)
        prec_sum += inter / len(p_set)
        rec_sum += inter / len(t_set)

    bp = prec_sum / len(common_ids)
    br = rec_sum / len(common_ids)
    bf1 = 2 * bp * br / (bp + br) if (bp + br) else 0.0
    return {
        "bcubed_precision": round(bp, 4),
        "bcubed_recall": round(br, 4),
        "bcubed_f1": round(bf1, 4),
    }


def clustering_rand_metrics(true_labels: dict[str, str], pred_labels: dict[str, str]) -> dict:
    """Tính Rand Index và Adjusted Rand Index (ARI) trên tập các observation giao nhau."""
    common_ids = sorted(set(true_labels) & set(pred_labels))
    if len(common_ids) < 2:
        return {"rand_index": 0.0, "adjusted_rand_index": 0.0}

    y_true = [true_labels[oid] for oid in common_ids]
    y_pred = [pred_labels[oid] for oid in common_ids]
    return {
        "rand_index": round(float(rand_score(y_true, y_pred)), 4),
        "adjusted_rand_index": round(float(adjusted_rand_score(y_true, y_pred)), 4),
    }


def bootstrap_f1_ci(
    y_true: list[int],
    y_pred: list[int],
    n_bootstrap: int = 1000,
    ci: float = 0.95,
    seed: int = 42,
) -> dict:
    """Tính khoảng tin cậy Bootstrap 95% CI cho F1-score."""
    n = len(y_true)
    if n == 0 or n != len(y_pred):
        return {"f1": 0.0, "ci_low": 0.0, "ci_high": 0.0, "n_bootstrap": n_bootstrap}

    def _f1(yt: list[int], yp: list[int]) -> float:
        tp = sum(1 for a, b in zip(yt, yp) if a == 1 and b == 1)
        fp = sum(1 for a, b in zip(yt, yp) if a == 0 and b == 1)
        fn = sum(1 for a, b in zip(yt, yp) if a == 1 and b == 0)
        denom = 2 * tp + fp + fn
        return (2 * tp / denom) if denom else 0.0

    rng = random.Random(seed)
    scores: list[float] = []
    for _ in range(n_bootstrap):
        idxs = [rng.randrange(n) for _ in range(n)]
        scores.append(_f1([y_true[i] for i in idxs], [y_pred[i] for i in idxs]))

    scores.sort()
    alpha = (1.0 - ci) / 2.0
    low_idx = max(0, int(alpha * n_bootstrap))
    high_idx = min(n_bootstrap - 1, int((1.0 - alpha) * n_bootstrap))

    return {
        "f1": round(_f1(y_true, y_pred), 4),
        "ci_low": round(scores[low_idx], 4),
        "ci_high": round(scores[high_idx], 4),
        "n_bootstrap": n_bootstrap,
    }


def stratified_f1_by_weight(rows: list[dict]) -> dict:
    """Phân tầng F1 theo available_weight_sum: >=0.75, 0.50-0.75, <0.50."""
    strata: dict[str, list[dict]] = {">=0.75": [], "0.50-0.75": [], "<0.50": []}
    for r in rows:
        w = float(r.get("available_weight_sum") or 0.0)
        if w >= 0.75:
            strata[">=0.75"].append(r)
        elif w >= 0.50:
            strata["0.50-0.75"].append(r)
        else:
            strata["<0.50"].append(r)

    out: dict[str, dict] = {}
    for band, items in strata.items():
        tp = sum(1 for x in items if x["y_true"] == 1 and x["y_pred"] == 1)
        fp = sum(1 for x in items if x["y_true"] == 0 and x["y_pred"] == 1)
        fn = sum(1 for x in items if x["y_true"] == 1 and x["y_pred"] == 0)
        p = tp / (tp + fp) if (tp + fp) else 0.0
        r = tp / (tp + fn) if (tp + fn) else 0.0
        f1 = 2 * p * r / (p + r) if (p + r) else 0.0
        out[band] = {
            "n_pairs": len(items),
            "tp": tp,
            "fp": fp,
            "fn": fn,
            "precision": round(p, 4),
            "recall": round(r, 4),
            "f1": round(f1, 4),
        }
    return out
