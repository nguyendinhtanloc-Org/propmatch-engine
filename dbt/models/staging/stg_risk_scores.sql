SELECT
    canonical_listing_id,
    property_type,
    ward_id,
    area_bucket,
    obs_month,
    canonical_price_median,
    group_sample_size,
    risk_score_fallback,
    robust_z_score,
    iqr_lower_bound,
    iqr_upper_bound,
    iqr_outlier,
    risk_flag
FROM read_parquet('s3://propmatch/gold/listing_risk_scores.parquet')
