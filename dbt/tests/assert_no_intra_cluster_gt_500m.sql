-- Custom dbt test (geometry_always_xy = true): xác nhận Zero False Merge (0 cặp high_confidence cùng cụm Gold cách nhau > 500m)
WITH cluster_obs AS (
    SELECT
        f.canonical_listing_id,
        s.observation_id,
        s.geometry
    FROM {{ ref('stg_fact_observation') }} f
    JOIN read_parquet('s3://propmatch/silver/observations.parquet') s
      ON f.observation_id = s.observation_id
    WHERE s.geo_confidence = 'high_confidence'
      AND s.geometry IS NOT NULL
)
SELECT
    a.canonical_listing_id,
    a.observation_id AS obs_a,
    b.observation_id AS obs_b,
    ST_Distance_Spheroid(a.geometry, b.geometry) AS dist_m
FROM cluster_obs a
JOIN cluster_obs b
  ON a.canonical_listing_id = b.canonical_listing_id
 AND a.observation_id < b.observation_id
WHERE ST_Distance_Spheroid(a.geometry, b.geometry) > 500.0
