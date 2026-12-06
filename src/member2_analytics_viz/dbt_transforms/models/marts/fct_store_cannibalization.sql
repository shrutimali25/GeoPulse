WITH pairs AS (
    SELECT * FROM {{ ref('stg_cannibalization_pairs') }}
),
stores AS (
    SELECT * FROM {{ ref('stg_retail_stores') }}
)
SELECT
    p.store_a,
    sa.store_name AS store_a_name,
    sa.store_category AS store_a_category,
    p.store_b,
    sb.store_name AS store_b_name,
    sb.store_category AS store_b_category,
    p.unique_visitors_a,
    p.unique_visitors_b,
    p.shared_visitors,
    p.visitor_overlap_percentage,
    p.jaccard_similarity,
    p.catchment_intersection_area_sqm,
    p.catchment_overlap_percentage,
    p.cannibalization_risk_category
FROM pairs p
LEFT JOIN stores sa
    ON p.store_a = sa.store_id
LEFT JOIN stores sb
    ON p.store_b = sb.store_id
ORDER BY p.shared_visitors DESC, p.catchment_overlap_percentage DESC, p.store_a ASC, p.store_b ASC
