SELECT
    observation_id,
    canonical_listing_id,
    observed_at,
    algorithm_version
FROM read_parquet('s3://propmatch/gold/fact_observation.parquet')
