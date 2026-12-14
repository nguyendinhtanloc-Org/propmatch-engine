WITH joined AS (
    SELECT
        c.canonical_listing_id,
        c.ward_id,
        c.property_type,
        c.canonical_price_median,
        c.canonical_area_m2,
        r.risk_flag,
        r.risk_score_fallback
    FROM {{ ref('stg_canonical_listing') }} c
    LEFT JOIN {{ ref('stg_risk_scores') }} r
      ON c.canonical_listing_id = r.canonical_listing_id
    WHERE c.ward_id IS NOT NULL
      AND c.canonical_price_median IS NOT NULL
)
SELECT
    ward_id,
    property_type,
    COUNT(*) AS listing_count,
    ROUND(MEDIAN(canonical_price_median), 2) AS median_price_vnd,
    ROUND(AVG(canonical_price_median), 2) AS avg_price_vnd,
    ROUND(QUANTILE_CONT(canonical_price_median, 0.25), 2) AS p25_price_vnd,
    ROUND(QUANTILE_CONT(canonical_price_median, 0.75), 2) AS p75_price_vnd,
    ROUND(MEDIAN(canonical_area_m2), 2) AS median_area_m2,
    SUM(CASE WHEN risk_flag IN ('underpriced_anomaly', 'overpriced_anomaly') THEN 1 ELSE 0 END) AS anomaly_count,
    ROUND(
        1.0 * SUM(CASE WHEN risk_flag IN ('underpriced_anomaly', 'overpriced_anomaly') THEN 1 ELSE 0 END) / COUNT(*),
        4
    ) AS anomaly_rate
FROM joined
GROUP BY ward_id, property_type
ORDER BY ward_id, listing_count DESC
