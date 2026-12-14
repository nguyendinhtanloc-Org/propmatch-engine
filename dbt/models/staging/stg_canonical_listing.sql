SELECT
    canonical_listing_id,
    property_type,
    ward_id,
    canonical_address,
    canonical_area_m2,
    canonical_price_mean,
    canonical_price_median,
    listing_count,
    geometry,
    effective_from,
    algorithm_version
FROM read_parquet('s3://propmatch/gold/dim_canonical_listing.parquet')
