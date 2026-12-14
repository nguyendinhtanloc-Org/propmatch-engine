-- DuckDB Spatial (geometry_always_xy = true): dùng trực tiếp geometry GeoParquet (lon, lat)
WITH geo_listings AS (
    SELECT
        canonical_listing_id,
        ward_id,
        property_type,
        canonical_price_median,
        geometry
    FROM {{ ref('stg_canonical_listing') }}
    WHERE geometry IS NOT NULL
)
SELECT
    a.canonical_listing_id,
    a.ward_id,
    a.property_type,
    a.canonical_price_median,
    COUNT(b.canonical_listing_id) AS nearby_500m_count,
    ROUND(MEDIAN(b.canonical_price_median), 2) AS nearby_500m_median_price_vnd
FROM geo_listings a
LEFT JOIN geo_listings b
  ON a.canonical_listing_id <> b.canonical_listing_id
 AND ST_Distance_Spheroid(a.geometry, b.geometry) <= 500.0
GROUP BY
    a.canonical_listing_id,
    a.ward_id,
    a.property_type,
    a.canonical_price_median
