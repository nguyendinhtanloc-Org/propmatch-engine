from propmatch.evaluation.metrics import (
    bcubed_metrics,
    bootstrap_f1_ci,
    clustering_rand_metrics,
    pair_metrics,
    stratified_f1_by_weight,
)


def test_pair_metrics_counts_false_merge_and_false_split():
    true_pairs = {("a", "b"), ("c", "d")}
    pred_pairs = {("a", "b"), ("e", "f")}  # 1 TP, 1 FP (false merge), 1 FN (false split)
    m = pair_metrics(true_pairs, pred_pairs)
    assert m["tp"] == 1
    assert m["fp_false_merge"] == 1
    assert m["fn_false_split"] == 1
    assert m["precision"] == 0.5
    assert m["recall"] == 0.5
    assert m["f1"] == 0.5


def test_bcubed_and_rand_perfect_vs_overmerge():
    truth = {"1": "c1", "2": "c1", "3": "c2", "4": "c2"}
    perfect = {"1": "p1", "2": "p1", "3": "p2", "4": "p2"}
    overmerged = {"1": "p1", "2": "p1", "3": "p1", "4": "p1"}

    b_perf = bcubed_metrics(truth, perfect)
    assert b_perf["bcubed_f1"] == 1.0

    b_over = bcubed_metrics(truth, overmerged)
    assert b_over["bcubed_recall"] == 1.0
    assert b_over["bcubed_precision"] == 0.5

    r_perf = clustering_rand_metrics(truth, perfect)
    assert r_perf["rand_index"] == 1.0
    assert r_perf["adjusted_rand_index"] == 1.0


def test_bootstrap_f1_ci_bounds():
    y_true = [1] * 20 + [0] * 20
    y_pred = [1] * 18 + [0] * 2 + [0] * 19 + [1] * 1
    ci = bootstrap_f1_ci(y_true, y_pred, n_bootstrap=500, seed=42)
    assert 0.0 <= ci["ci_low"] <= ci["f1"] <= ci["ci_high"] <= 1.0


def test_stratified_f1_by_weight_buckets():
    rows = [
        {"y_true": 1, "y_pred": 1, "available_weight_sum": 0.90},
        {"y_true": 1, "y_pred": 0, "available_weight_sum": 0.65},
        {"y_true": 0, "y_pred": 0, "available_weight_sum": 0.30},
    ]
    out = stratified_f1_by_weight(rows)
    assert out[">=0.75"]["f1"] == 1.0
    assert out["0.50-0.75"]["fn"] == 1
    assert out["<0.50"]["n_pairs"] == 1
