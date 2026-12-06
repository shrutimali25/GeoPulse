WITH enriched AS (
    SELECT * FROM {{ ref('int_store_visit_enriched') }}
)
SELECT
    store_id,
    MAX(store_name) AS store_name,
    MAX(store_category) AS store_category,
    MAX(store_latitude) AS store_latitude,
    MAX(store_longitude) AS store_longitude,
    MAX(catchment_area_sq_meters) AS catchment_area_sq_meters,
    COUNT(*) AS total_detected_visits,
    SUM(confirmed_visit_flag) AS confirmed_visits,
    SUM(catchment_presence_flag) AS catchment_presence_events,
    COUNT(DISTINCT device_id) AS unique_devices,
    ROUND(
        SUM(confirmed_visit_flag) * 100.0 / NULLIF(COUNT(*), 0),
        2
    ) AS visit_confirmation_rate_pct,
    ROUND(SUM(dwell_duration_minutes), 2) AS total_dwell_minutes,
    ROUND(AVG(dwell_duration_minutes), 2) AS avg_dwell_minutes,
    ROUND(MIN(dwell_duration_minutes), 2) AS min_dwell_minutes,
    ROUND(MAX(dwell_duration_minutes), 2) AS max_dwell_minutes
FROM enriched
GROUP BY store_id
ORDER BY total_detected_visits DESC, store_id ASC
