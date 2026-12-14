from propmatch.orchestration.definitions import defs


def test_dagster_definitions_load_all_assets_and_checks():
    asset_graph = defs.get_asset_graph()
    asset_keys = {k.to_user_string() for k in asset_graph.get_all_asset_keys()}
    assert {
        "raw_ingest",
        "raw_cold_backup",
        "silver_observations",
        "gold_canonical_listings",
        "gold_risk_scores",
    }.issubset(asset_keys)

    check_names = {c.name for c in asset_graph.asset_check_keys}
    assert {"check_row_conservation", "check_zero_false_merge"}.issubset(check_names)
