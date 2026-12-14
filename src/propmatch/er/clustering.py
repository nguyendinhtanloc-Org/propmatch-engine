from itertools import combinations
import networkx as nx

from propmatch.er.blocking import generate_candidate_pairs
from propmatch.er.conflicts import classify_conflict
from propmatch.er.similarity import score_pair


def _find_hard_violation(nodes: list[str], records_by_id: dict[str, dict]) -> tuple[str, str, str] | None:
    """Tìm cặp vi phạm hard_conflict / same_building bên trong 1 component (kể cả bắc cầu)."""
    for u, v in combinations(sorted(nodes), 2):
        ctype, reason = classify_conflict(records_by_id[u], records_by_id[v])
        if ctype in ("hard_conflict", "same_building"):
            return u, v, f"{ctype}: {reason}"
    return None


def _find_soft_conflicts(nodes: list[str], records_by_id: dict[str, dict]) -> list[str]:
    reasons: list[str] = []
    for u, v in combinations(sorted(nodes), 2):
        ctype, reason = classify_conflict(records_by_id[u], records_by_id[v])
        if ctype == "soft_conflict":
            reasons.append(f"{u}<->{v}: {reason}")
    return reasons


def refine_and_cluster(
    records: list[dict],
    match_threshold: float = 0.82,
    min_weight_sum: float = 0.50,
    max_cluster_size: int = 10,
    subblock_limit: int = 1000,
) -> dict:
    """Chạy Blocking -> Scoring -> Graph Refinement -> tách gold_clusters và review_queue."""
    records_by_id = {r["observation_id"]: r for r in records}
    candidate_pairs, block_stats = generate_candidate_pairs(records, subblock_limit=subblock_limit)

    graph = nx.Graph()
    for oid in records_by_id:
        graph.add_node(oid)

    for id_a, id_b in sorted(candidate_pairs):
        ra, rb = records_by_id[id_a], records_by_id[id_b]
        ctype, _ = classify_conflict(ra, rb)
        if ctype in ("hard_conflict", "same_building"):
            continue
        res = score_pair(ra, rb, min_weight_sum=min_weight_sum)
        if res["status"] == "scored" and res["score"] >= match_threshold:
            graph.add_edge(id_a, id_b, score=res["score"])

    # Conflict-Driven Refinement: lặp gỡ cạnh yếu nhất trên đường đi của cặp vi phạm bắc cầu
    edges_removed = 0
    queue = [sorted(comp) for comp in nx.connected_components(graph)]
    clean_components: list[list[str]] = []

    while queue:
        comp = queue.pop(0)
        if len(comp) == 1:
            clean_components.append(comp)
            continue

        violation = _find_hard_violation(comp, records_by_id)
        if violation is None:
            clean_components.append(comp)
            continue

        u, v, _ = violation
        sub = graph.subgraph(comp)
        path = nx.shortest_path(sub, u, v)
        path_edges = [(path[i], path[i + 1], graph[path[i]][path[i + 1]]["score"]) for i in range(len(path) - 1)]
        weakest_u, weakest_v, _ = min(path_edges, key=lambda e: (e[2], min(e[0], e[1]), max(e[0], e[1])))
        graph.remove_edge(weakest_u, weakest_v)
        edges_removed += 1

        for split_comp in nx.connected_components(graph.subgraph(comp)):
            queue.append(sorted(split_comp))

    # Admission Gate: cụm > max_cluster_size hoặc còn soft_conflict -> review_queue
    gold_clusters: list[list[str]] = []
    review_queue: list[dict] = []

    for comp in sorted(clean_components, key=lambda c: c[0]):
        soft_reasons = _find_soft_conflicts(comp, records_by_id) if len(comp) > 1 else []
        if len(comp) > max_cluster_size:
            review_queue.append({"member_ids": comp, "size": len(comp), "reason": f"cluster_size_gt_{max_cluster_size}"})
        elif soft_reasons:
            review_queue.append({"member_ids": comp, "size": len(comp), "reason": f"unresolved_soft_conflict ({len(soft_reasons)})"})
        else:
            gold_clusters.append(comp)

    return {
        "gold_clusters": gold_clusters,
        "review_queue": review_queue,
        "stats": {
            "n_records": len(records),
            "n_gold_clusters": len(gold_clusters),
            "n_gold_observations": sum(len(c) for c in gold_clusters),
            "n_review_clusters": len(review_queue),
            "n_review_observations": sum(c["size"] for c in review_queue),
            "n_edges_removed_by_refinement": edges_removed,
            **block_stats,
        },
    }